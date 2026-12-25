package course.shardkv;

import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;
import course.shardctrler.Config;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Function;

import static course.shardkv.ShardKvCommon.*;

/**
 * ★ 学生骨架 ★ —— 分片 KV 服务端（S7）。
 *
 * <h2>三块要你补的逻辑</h2>
 * <pre>
 *   §A 客户端路径：matchGroup 判断 -> rf.start -> 等 notifyChans
 *   §B apply 循环：4 种 RaftCommand 分派（客户端操作 / 配置变更 / 迁移 / GC）
 *   §C 三个后台协议：拉配置(100ms) / 拉分片(50ms) / 清分片(50ms)
 * </pre>
 *
 * <h2>四条必须守住的不变量</h2>
 * <ol>
 *   <li>同一个 shard 在任一时刻最多只有一个组在服务（靠"配置变更也走 Raft"）；</li>
 *   <li>配置序号必须连续（只拉 currentNum+1），且上一次迁移没结束前不拉下一版；</li>
 *   <li>GC 只能由新 owner 在拿到数据（状态变 GC）之后发起；</li>
 *   <li>去重表必须随分片一起迁移，否则跨组重试会重复执行 Append。</li>
 * </ol>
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

        // 10 个分片必须先建出来，否则 matchGroup 会 NPE
        for (int i = 0; i < N_SHARDS; i++) {
            shards.put(i, new MemoryKVStateMachine());
        }
        // TODO(S7): 从 persister.readSnapshot() 恢复
        // TODO(S7): 启动 applyTask / fetchConfigTask / shardMigrationTask / shardGCTask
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
        // TODO(S7): ① matchGroup ② rf.start(RaftCommand(CLIENT_OPERATION, op)) ③ 等结果
        reply.err = ERR_WRONG_GROUP;
    }

    public void PutAppend(PutAppendArgs args, PutAppendReply reply) {
        // TODO(S7)
        reply.err = ERR_WRONG_GROUP;
    }

    /** key 的 shard 是否归本组且可服务（NORMAL 或 GC）。 */
    private boolean matchGroupLocked(String key) {
        // TODO(S7)
        return false;
    }

    private boolean requestDuplicatedLocked(long clientId, long seqId) {
        LastOperationInfo info = duplicateTable.get(clientId);
        return info != null && seqId <= info.seqId;
    }

    private OpReply await(int index) {
        // TODO(S7): 从 notifyChans 取结果，超时返回 ERR_TIMEOUT
        return new OpReply();
    }

    // ==================================================================
    // §B apply 循环
    // ==================================================================

    private void applyTask() {
        // TODO(S7): 按 RaftCommand.type 分派；写回 notifyChans；必要时做快照
    }

    private OpReply applyClientOperationLocked(Op op) {
        // TODO(S7): 再判一次 matchGroup + 幂等，然后按 GET/PUT/APPEND 应用到 shards[key2shard]
        OpReply r = new OpReply();
        r.err = ERR_WRONG_GROUP;
        return r;
    }

    private OpReply applyNewConfigLocked(Config newConfig) {
        // TODO(S7): 序号必须是 currentNum+1；
        //           迁入的 shard 置 MOVE_IN（源为 0 则保持 NORMAL），迁出的置 MOVE_OUT；
        //           更新 prevConfig/currentConfig
        OpReply r = new OpReply();
        r.err = ERR_WRONG_CONFIG;
        return r;
    }

    private OpReply applyShardMigrationLocked(ShardOperationReply data) {
        // TODO(S7): ConfigNum 必须等于 currentConfig.num；
        //           只接收 MOVE_IN 的分片，合并数据后置 GC；合并去重表
        OpReply r = new OpReply();
        r.err = ERR_WRONG_CONFIG;
        return r;
    }

    private OpReply applyShardGCLocked(ShardOperationArgs args) {
        // TODO(S7): 新 owner 侧 GC -> NORMAL；旧 owner 侧 MOVE_OUT -> 清空
        return new OpReply();
    }

    private void configCommand(RaftCommand cmd) {
        // TODO(S7): rf.start + 等 notifyChans（内部命令，结果基本可忽略）
    }

    // ==================================================================
    // §C 三个后台协议
    // ==================================================================

    private void fetchConfigTask() {
        // TODO(S7): 只有 leader 拉；有 shard 不是 NORMAL 就跳过（闸门）；
        //           只拉 currentConfig.num + 1
    }

    private void shardMigrationTask() {
        // TODO(S7): 对 MOVE_IN 的分片，按 prevConfig 找到源组，调 GetShardsData，
        //           拿到后 configCommand(SHARD_MIGRATION, reply)
    }

    private void shardGCTask() {
        // TODO(S7): 对 GC 状态的分片，按 prevConfig 找到旧组，调 DeleteShardsData，
        //           成功后 configCommand(SHARD_GC, args)
    }

    /** 按状态找分片，并按 prevConfig 里的归属组分组。 */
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

    /** 源组：把分片数据 + 去重表交给新 owner。 */
    public void GetShardsData(ShardOperationArgs args, ShardOperationReply reply) {
        // TODO(S7): 只有 leader 能提供；currentConfig.num < args.configNum → ERR_NOT_READY
        reply.err = ERR_WRONG_LEADER;
    }

    /** 旧组：删掉已迁走的分片数据。 */
    public void DeleteShardsData(ShardOperationArgs args, ShardOperationReply reply) {
        // TODO(S7)
        reply.err = ERR_WRONG_LEADER;
    }

    // ==================================================================
    // 快照
    // ==================================================================

    private void makeSnapshotLocked(int index) {
        // TODO(S7): 编码 {shards, duplicateTable, currentConfig, prevConfig}
    }

    private void restoreFromSnapshot(byte[] snapshot) {
        // TODO(S7): 空快照也要给 10 个分片建好对象
    }
}
