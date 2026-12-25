package course.shardkv;

import course.labrpc.ClientEnd;
import course.labgob.LabGob;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;
import course.raft.StartResult;
import course.shardctrler.Config;
import course.util.Tasks;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static course.shardkv.ShardKvCommon.*;

/**
 * 分片 KV 服务端（S7）。
 *
 * <h2>三块要补的逻辑</h2>
 * <pre>
 *   §A 客户端路径：matchGroup 判断 -> rf.start -> 等 notifyChans
 *   §B apply 循环：4 种 RaftCommand 分派（客户端操作 / 配置变更 / 迁移 / GC）
 *   §C 三个后台协议：拉配置(100ms) / 拉分片(50ms) / 清分片(50ms)
 * </pre>
 */
public class ShardKV {

    public static final int N_SHARDS = Config.N_SHARDS;

    public static class SnapshotState implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        public Map<Integer, MemoryKVStateMachine> shards;
        public Map<Long, LastOperationInfo> duplicateTable;
        public Config currentConfig;
        public Config prevConfig;
    }

    // ==================================================================
    // §1 状态与构造
    // ==================================================================

    final int me;
    final int gid;
    final Raft rf;
    final int maxraftstate;
    final Function<String, ClientEnd> makeEnd;
    final BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();
    final Object mu = new Object();

    int lastApplied = 0;
    Map<Integer, MemoryKVStateMachine> shards = new HashMap<>();
    Map<Integer, BlockingQueue<OpReply>> notifyChans = new HashMap<>();
    Map<Long, LastOperationInfo> duplicateTable = new HashMap<>();
    Config currentConfig = Config.defaultConfig();
    Config prevConfig = Config.defaultConfig();
    final course.shardctrler.Clerk mck;

    public ShardKV(ClientEnd[] servers, int me, Persister persister, int maxraftstate,
                   int gid, ClientEnd[] ctrlers, Function<String, ClientEnd> makeEnd) {
        this.me = me;
        this.gid = gid;
        this.maxraftstate = maxraftstate;
        this.makeEnd = makeEnd;
        this.mck = new course.shardctrler.Clerk(ctrlers);
        this.rf = new Raft(servers, me, persister, applyCh);

        for (int i = 0; i < N_SHARDS; i++) {
            shards.put(i, new MemoryKVStateMachine());
        }
        restoreFromSnapshot(persister.readSnapshot());
        Tasks.spawnLoop("kv-" + gid + "-" + me + "-apply", this::applyTask);
        Tasks.spawnLoop("kv-" + gid + "-" + me + "-config", this::fetchConfigTask);
        Tasks.spawnLoop("kv-" + gid + "-" + me + "-migrate", this::shardMigrationTask);
        Tasks.spawnLoop("kv-" + gid + "-" + me + "-gc", this::shardGCTask);
    }

    public Raft getRaft() {
        return rf;
    }

    public int gid() {
        return gid;
    }

    public void kill() {
        rf.kill();
    }

    public static int key2shard(String key) {
        int shard = 0;
        if (!key.isEmpty()) {
            shard = (int) key.charAt(0);
        }
        return shard % N_SHARDS;
    }

    // ==================================================================
    // §A 客户端 RPC
    // ==================================================================

    public void Get(GetArgs args, GetReply reply) {
        Op op = new Op();
        op.key = args.key;
        op.type = OpType.GET;
        op.clientId = -1;
        op.seqId = -1;
        synchronized (mu) {
            if (!matchGroupLocked(op.key)) {
                reply.err = ERR_WRONG_GROUP;
                return;
            }
        }
        StartResult sr = rf.start(new RaftCommand(RaftCommandType.CLIENT_OPERATION, op));
        if (!sr.isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        OpReply r = await(sr.index);
        reply.err = r.err;
        reply.value = r.value;
    }

    public void PutAppend(PutAppendArgs args, PutAppendReply reply) {
        OpType type = "Put".equals(args.op) ? OpType.PUT : OpType.APPEND;
        Op op = new Op();
        op.key = args.key;
        op.value = args.value;
        op.type = type;
        op.clientId = args.clientId;
        op.seqId = args.seqId;
        synchronized (mu) {
            if (!matchGroupLocked(op.key)) {
                reply.err = ERR_WRONG_GROUP;
                return;
            }
            if (requestDuplicatedLocked(args.clientId, args.seqId)) {
                reply.err = OK;
                return;
            }
        }
        StartResult sr = rf.start(new RaftCommand(RaftCommandType.CLIENT_OPERATION, op));
        if (!sr.isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        OpReply r = await(sr.index);
        reply.err = r.err;
    }

    /** key 的 shard 是否归本组且可服务（NORMAL 或 GC）。调用者持有 mu。 */
    private boolean matchGroupLocked(String key) {
        int shard = key2shard(key);
        MemoryKVStateMachine sm = shards.get(shard);
        if (sm == null) {
            return false;
        }
        return currentConfig.shards[shard] == gid
                && (sm.status == ShardStatus.NORMAL || sm.status == ShardStatus.GC);
    }

    private boolean requestDuplicatedLocked(long clientId, long seqId) {
        LastOperationInfo info = duplicateTable.get(clientId);
        return info != null && seqId <= info.seqId;
    }

    private OpReply await(int index) {
        BlockingQueue<OpReply> q = new LinkedBlockingQueue<>();
        synchronized (mu) {
            notifyChans.put(index, q);
        }
        OpReply r;
        try {
            r = q.poll(CLIENT_REQUEST_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            OpReply t = new OpReply();
            t.err = ERR_TIMEOUT;
            return t;
        } finally {
            synchronized (mu) {
                notifyChans.remove(index);
            }
        }
        if (r == null) {
            OpReply t = new OpReply();
            t.err = ERR_TIMEOUT;
            return t;
        }
        return r;
    }

    // ==================================================================
    // §B apply 循环
    // ==================================================================

    private void applyTask() {
        while (!rf.killed()) {
            ApplyMsg msg;
            try {
                msg = applyCh.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (msg.snapshotValid) {
                synchronized (mu) {
                    restoreFromSnapshot(msg.snapshot);
                    lastApplied = msg.snapshotIndex;
                }
                continue;
            }
            if (!msg.commandValid) {
                continue;
            }
            RaftCommand cmd = (RaftCommand) msg.command;
            OpReply r;
            synchronized (mu) {
                if (msg.commandIndex <= lastApplied) {
                    continue;
                }
                r = dispatchLocked(cmd);
                lastApplied = msg.commandIndex;
                if (rf.getState().isLeader) {
                    BlockingQueue<OpReply> q = notifyChans.get(msg.commandIndex);
                    if (q != null) {
                        q.offer(r);
                    }
                }
            }
            if (maxraftstate > 0 && rf.getRaftStateSize() > maxraftstate) {
                makeSnapshotLocked(msg.commandIndex);
            }
        }
    }

    private OpReply dispatchLocked(RaftCommand cmd) {
        switch (cmd.type) {
            case CLIENT_OPERATION:
                return applyClientOperationLocked((Op) cmd.data);
            case CONFIG_CHANGE:
                return applyNewConfigLocked((Config) cmd.data);
            case SHARD_MIGRATION:
                return applyShardMigrationLocked((ShardOperationReply) cmd.data);
            case SHARD_GC:
                return applyShardGCLocked((ShardOperationArgs) cmd.data);
            default:
                OpReply r = new OpReply();
                r.err = ERR_WRONG_CONFIG;
                return r;
        }
    }

    private OpReply applyClientOperationLocked(Op op) {
        OpReply r = new OpReply();
        int shard = key2shard(op.key);
        MemoryKVStateMachine sm = shards.get(shard);
        if (sm == null || currentConfig.shards[shard] != gid
                || (sm.status != ShardStatus.NORMAL && sm.status != ShardStatus.GC)) {
            r.err = ERR_WRONG_GROUP;
            return r;
        }
        if (op.type == OpType.GET) {
            String v = sm.get(op.key);
            if (v == null) {
                r.err = ERR_NO_KEY;
                r.value = "";
            } else {
                r.err = OK;
                r.value = v;
            }
            return r;
        }
        LastOperationInfo info = duplicateTable.get(op.clientId);
        if (info != null && op.seqId <= info.seqId) {
            return info.reply;
        }
        if (op.type == OpType.PUT) {
            sm.put(op.key, op.value);
        } else {
            sm.append(op.key, op.value);
        }
        r.err = OK;
        r.value = "";
        LastOperationInfo entry = new LastOperationInfo();
        entry.seqId = op.seqId;
        entry.reply = r;
        duplicateTable.put(op.clientId, entry);
        return r;
    }

    private OpReply applyNewConfigLocked(Config newConfig) {
        OpReply r = new OpReply();
        if (newConfig == null || currentConfig.num + 1 != newConfig.num) {
            r.err = ERR_WRONG_CONFIG;
            return r;
        }
        for (int i = 0; i < N_SHARDS; i++) {
            boolean oldMine = currentConfig.shards[i] == gid;
            boolean newMine = newConfig.shards[i] == gid;
            MemoryKVStateMachine sm = shards.get(i);
            if (sm == null) {
                sm = new MemoryKVStateMachine();
                shards.put(i, sm);
            }
            if (!oldMine && newMine) {
                int oldOwner = currentConfig.shards[i];
                sm.status = (oldOwner != 0) ? ShardStatus.MOVE_IN : ShardStatus.NORMAL;
            } else if (oldMine && !newMine) {
                int newOwner = newConfig.shards[i];
                sm.status = (newOwner != 0) ? ShardStatus.MOVE_OUT : ShardStatus.NORMAL;
            }
        }
        prevConfig = currentConfig.copy();
        currentConfig = newConfig.copy();
        r.err = OK;
        return r;
    }

    private OpReply applyShardMigrationLocked(ShardOperationReply data) {
        OpReply r = new OpReply();
        if (data == null || data.configNum != currentConfig.num) {
            r.err = ERR_WRONG_CONFIG;
            return r;
        }
        if (data.shardData != null) {
            for (Map.Entry<Integer, Map<String, String>> e : data.shardData.entrySet()) {
                int shard = e.getKey();
                MemoryKVStateMachine sm = shards.get(shard);
                if (sm != null && sm.status == ShardStatus.MOVE_IN) {
                    sm.kv.putAll(e.getValue());
                    sm.status = ShardStatus.GC;
                }
            }
        }
        if (data.duplicateTable != null) {
            for (Map.Entry<Long, LastOperationInfo> e : data.duplicateTable.entrySet()) {
                LastOperationInfo existing = duplicateTable.get(e.getKey());
                if (existing == null || e.getValue().seqId > existing.seqId) {
                    duplicateTable.put(e.getKey(), e.getValue().copy());
                }
            }
        }
        r.err = OK;
        return r;
    }

    private OpReply applyShardGCLocked(ShardOperationArgs args) {
        OpReply r = new OpReply();
        if (args == null || args.configNum != currentConfig.num) {
            r.err = ERR_WRONG_CONFIG;
            return r;
        }
        if (args.shardIds != null) {
            for (int shard : args.shardIds) {
                MemoryKVStateMachine sm = shards.get(shard);
                if (sm == null) {
                    continue;
                }
                if (sm.status == ShardStatus.GC) {
                    sm.status = ShardStatus.NORMAL;
                } else if (sm.status == ShardStatus.MOVE_OUT) {
                    shards.put(shard, new MemoryKVStateMachine());
                }
            }
        }
        r.err = OK;
        return r;
    }

    /** 内部命令（配置变更/迁移/GC）也走 Raft 日志；结果基本忽略。 */
    private void configCommand(RaftCommand cmd) {
        StartResult sr = rf.start(cmd);
        if (!sr.isLeader) {
            return;
        }
        BlockingQueue<OpReply> q = new LinkedBlockingQueue<>();
        synchronized (mu) {
            notifyChans.put(sr.index, q);
        }
        try {
            q.poll(CLIENT_REQUEST_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            synchronized (mu) {
                notifyChans.remove(sr.index);
            }
        }
    }

    // ==================================================================
    // §C 三个后台协议
    // ==================================================================

    private void fetchConfigTask() {
        while (!rf.killed()) {
            try {
                Tasks.sleep(FETCH_CONFIG_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (!rf.getState().isLeader) {
                continue;
            }
            boolean allNormal;
            synchronized (mu) {
                allNormal = allShardNormalLocked();
            }
            if (!allNormal) {
                continue;
            }
            Config next = mck.query(currentConfig.num + 1);
            if (next != null && next.num == currentConfig.num + 1) {
                configCommand(new RaftCommand(RaftCommandType.CONFIG_CHANGE, next));
            }
        }
    }

    private boolean allShardNormalLocked() {
        for (int i = 0; i < N_SHARDS; i++) {
            MemoryKVStateMachine sm = shards.get(i);
            if (sm == null || sm.status != ShardStatus.NORMAL) {
                return false;
            }
        }
        return true;
    }

    private void shardMigrationTask() {
        while (!rf.killed()) {
            try {
                Tasks.sleep(SHARD_MIGRATION_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (!rf.getState().isLeader) {
                continue;
            }
            Map<Integer, List<Integer>> bySource;
            int configNum;
            synchronized (mu) {
                bySource = getShardByStatusLocked(ShardStatus.MOVE_IN);
                configNum = currentConfig.num;
            }
            for (Map.Entry<Integer, List<Integer>> e : bySource.entrySet()) {
                int sourceGid = e.getKey();
                List<Integer> shardIds = e.getValue();
                ShardOperationArgs args = new ShardOperationArgs();
                args.configNum = configNum;
                args.shardIds = shardIds;
                ShardOperationReply reply = callGroup(sourceGid, "GetShardsData", args);
                if (reply != null && OK.equals(reply.err)
                        && reply.configNum == configNum) {
                    configCommand(new RaftCommand(RaftCommandType.SHARD_MIGRATION, reply));
                }
            }
        }
    }

    private void shardGCTask() {
        while (!rf.killed()) {
            try {
                Tasks.sleep(SHARD_GC_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (!rf.getState().isLeader) {
                continue;
            }
            Map<Integer, List<Integer>> byOld;
            int configNum;
            synchronized (mu) {
                byOld = getShardByStatusLocked(ShardStatus.GC);
                configNum = currentConfig.num;
            }
            for (Map.Entry<Integer, List<Integer>> e : byOld.entrySet()) {
                int oldGid = e.getKey();
                List<Integer> shardIds = e.getValue();
                ShardOperationArgs args = new ShardOperationArgs();
                args.configNum = configNum;
                args.shardIds = shardIds;
                ShardOperationReply reply = callGroup(oldGid, "DeleteShardsData", args);
                if (reply != null && OK.equals(reply.err)) {
                    configCommand(new RaftCommand(RaftCommandType.SHARD_GC, args));
                }
            }
        }
    }

    /** 向某组的若干副本轮询发一次组间 RPC；全部失败返回 null。 */
    private ShardOperationReply callGroup(int targetGid, String method, ShardOperationArgs args) {
        List<String> servers;
        synchronized (mu) {
            // 源/旧组可能已在最新配置的 groups 中被删除，先查 prevConfig，再回退 currentConfig
            servers = prevConfig.groups.get(targetGid);
            if (servers == null || servers.isEmpty()) {
                servers = currentConfig.groups.get(targetGid);
            }
        }
        if (servers == null) {
            return null;
        }
        for (String name : servers) {
            ClientEnd end = makeEnd.apply(name);
            if (end == null) {
                continue;
            }
            ShardOperationReply reply = new ShardOperationReply();
            boolean ok = end.call("ShardKV." + method, args, reply);
            if (ok && !ERR_WRONG_LEADER.equals(reply.err) && !ERR_NOT_READY.equals(reply.err)) {
                return reply;
            }
        }
        return null;
    }

    /** 源组：把分片数据 + 去重表交给新 owner。 */
    public void GetShardsData(ShardOperationArgs args, ShardOperationReply reply) {
        if (!rf.getState().isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        synchronized (mu) {
            if (currentConfig.num < args.configNum) {
                reply.err = ERR_NOT_READY;
                return;
            }
            reply.shardData = new HashMap<>();
            if (args.shardIds != null) {
                for (int shard : args.shardIds) {
                    MemoryKVStateMachine sm = shards.get(shard);
                    if (sm != null) {
                        reply.shardData.put(shard, sm.copyData());
                    }
                }
            }
            reply.duplicateTable = new HashMap<>();
            for (Map.Entry<Long, LastOperationInfo> e : duplicateTable.entrySet()) {
                reply.duplicateTable.put(e.getKey(), e.getValue().copy());
            }
            reply.configNum = args.configNum;
            reply.err = OK;
        }
    }

    /** 旧组：删掉已迁走的分片数据。 */
    public void DeleteShardsData(ShardOperationArgs args, ShardOperationReply reply) {
        if (!rf.getState().isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        boolean already;
        synchronized (mu) {
            already = currentConfig.num > args.configNum;
        }
        if (!already) {
            // 不能在持锁期间等 applyTask 提交（applyTask 也要抢 mu），否则死锁
            configCommand(new RaftCommand(RaftCommandType.SHARD_GC, args));
        }
        reply.err = OK;
    }

    // ==================================================================
    // 快照
    // ==================================================================

    private void makeSnapshotLocked(int index) {
        SnapshotState st = new SnapshotState();
        st.shards = new HashMap<>();
        for (Map.Entry<Integer, MemoryKVStateMachine> e : shards.entrySet()) {
            MemoryKVStateMachine src = e.getValue();
            MemoryKVStateMachine copy = new MemoryKVStateMachine();
            copy.kv = new HashMap<>(src.kv);
            copy.status = src.status;
            st.shards.put(e.getKey(), copy);
        }
        st.duplicateTable = new HashMap<>();
        for (Map.Entry<Long, LastOperationInfo> e : duplicateTable.entrySet()) {
            st.duplicateTable.put(e.getKey(), e.getValue().copy());
        }
        st.currentConfig = currentConfig.copy();
        st.prevConfig = prevConfig.copy();
        rf.snapshot(index, LabGob.encode(st));
    }

    private void restoreFromSnapshot(byte[] snapshot) {
        if (snapshot == null || snapshot.length == 0) {
            return;
        }
        SnapshotState st = LabGob.decode(snapshot);
        if (st.shards != null) {
            shards = st.shards;
        }
        for (int i = 0; i < N_SHARDS; i++) {
            shards.computeIfAbsent(i, k -> new MemoryKVStateMachine());
        }
        duplicateTable.clear();
        if (st.duplicateTable != null) {
            duplicateTable.putAll(st.duplicateTable);
        }
        if (st.currentConfig != null) {
            currentConfig = st.currentConfig;
        }
        if (st.prevConfig != null) {
            prevConfig = st.prevConfig;
        }
    }

    /** 按状态找分片，并按 prevConfig 里的归属组分组。调用者持有 mu。 */
    private Map<Integer, List<Integer>> getShardByStatusLocked(ShardStatus status) {
        Map<Integer, List<Integer>> m = new HashMap<>();
        for (int shard = 0; shard < N_SHARDS; shard++) {
            MemoryKVStateMachine sm = shards.get(shard);
            if (sm != null && sm.status == status) {
                int owner = prevConfig.shards[shard];
                if (owner != 0) {
                    m.computeIfAbsent(owner, k -> new ArrayList<>()).add(shard);
                }
            }
        }
        return m;
    }
}
