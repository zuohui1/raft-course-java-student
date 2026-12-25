package course.kvraft;

import course.labrpc.ClientEnd;
import course.labgob.LabGob;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;
import course.raft.StartResult;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static course.kvraft.KvCommon.*;

/**
 * kvraft 服务端（S5）。
 *
 * <h2>请求三段式（Get/PutAppend 都要用）</h2>
 * <pre>
 *   ① 前置检查：Put/Append 先查 duplicateTable（重复就直接返回上次结果）
 *   ② rf.start(cmd)：!isLeader → ERR_WRONG_LEADER
 *   ③ 等 notifyChans[index]（超时 500ms → ERR_TIMEOUT），然后删掉这个 channel
 * </pre>
 *
 * <h2>applyTask 要做四件事</h2>
 * <pre>
 *   1. msg.commandIndex <= lastApplied → 丢弃（重复投递）
 *   2. 写操作再做一次幂等检查（同一条命令可能被不同 leader 重复写进日志）
 *   3. 应用到 stateMachine；把结果 offer 给 notifyChans[index]
 *   4. maxraftstate 超限则做快照（快照里必须有 duplicateTable）
 * </pre>
 */
public class KVServer {

    /** 快照内容：状态机 + 去重表。 */
    public static class SnapshotState implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        public Map<String, String> kv;
        public Map<Long, LastOperationInfo> duplicateTable;
    }

    final int me;
    final Raft rf;
    final BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();
    final int maxraftstate;

    final Object mu = new Object();
    int lastApplied = 0;
    MemoryKVStateMachine stateMachine = new MemoryKVStateMachine();
    final Map<Integer, BlockingQueue<OpReply>> notifyChans = new HashMap<>();
    final Map<Long, LastOperationInfo> duplicateTable = new HashMap<>();

    public KVServer(ClientEnd[] servers, int me, Persister persister, int maxraftstate) {
        this.me = me;
        this.maxraftstate = maxraftstate;
        this.rf = new Raft(servers, me, persister, applyCh);

        restoreFromSnapshot(persister.readSnapshot());
        course.util.Tasks.spawnLoop("kv-" + me + "-apply", this::applyTask);
    }

    public Raft getRaft() {
        return rf;
    }

    public void Get(GetArgs args, GetReply reply) {
        Op op = new Op(args.key, "", OpType.GET, -1, -1);
        StartResult sr = rf.start(op);
        if (!sr.isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        BlockingQueue<OpReply> q = new LinkedBlockingQueue<>();
        synchronized (mu) {
            notifyChans.put(sr.index, q);
        }
        OpReply r;
        try {
            r = q.poll(KvCommon.CLIENT_REQUEST_TIMEOUT_MS, java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            reply.err = ERR_TIMEOUT;
            return;
        } finally {
            synchronized (mu) {
                notifyChans.remove(sr.index);
            }
        }
        if (r == null) {
            reply.err = ERR_TIMEOUT;
            return;
        }
        reply.err = r.err;
        reply.value = r.value;
    }

    public void PutAppend(PutAppendArgs args, PutAppendReply reply) {
        // ① 前置幂等检查：这条请求之前已经应用过，直接返回上次结果
        synchronized (mu) {
            LastOperationInfo info = duplicateTable.get(args.clientId);
            if (info != null && args.seqId <= info.seqId) {
                reply.err = info.reply.err;
                return;
            }
        }
        OpType type = "Put".equals(args.op) ? OpType.PUT : OpType.APPEND;
        Op op = new Op(args.key, args.value, type, args.clientId, args.seqId);
        StartResult sr = rf.start(op);
        if (!sr.isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        BlockingQueue<OpReply> q = new LinkedBlockingQueue<>();
        synchronized (mu) {
            notifyChans.put(sr.index, q);
        }
        OpReply r;
        try {
            r = q.poll(KvCommon.CLIENT_REQUEST_TIMEOUT_MS, java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            reply.err = ERR_TIMEOUT;
            return;
        } finally {
            synchronized (mu) {
                notifyChans.remove(sr.index);
            }
        }
        if (r == null) {
            reply.err = ERR_TIMEOUT;
            return;
        }
        reply.err = r.err;
    }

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
            Op op = (Op) msg.command;
            OpReply r;
            synchronized (mu) {
                if (msg.commandIndex <= lastApplied) {
                    continue;
                }
                r = applyLocked(op);
                lastApplied = msg.commandIndex;
                if (rf.getState().isLeader) {
                    BlockingQueue<OpReply> q = notifyChans.get(msg.commandIndex);
                    if (q != null) {
                        q.offer(r);
                    }
                }
            }
            // ④ 超过 raft state 阈值则做快照（含 duplicateTable）
            if (maxraftstate > 0 && rf.getRaftStateSize() > maxraftstate) {
                makeSnapshot(msg.commandIndex);
            }
        }
    }

    /** 调用者必须持有 mu。 */
    private OpReply applyLocked(Op op) {
        OpReply r = new OpReply();
        if (op.type == OpType.GET) {
            String v = stateMachine.get(op.key);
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
            stateMachine.put(op.key, op.value);
        } else {
            stateMachine.append(op.key, op.value);
        }
        r.err = OK;
        r.value = "";
        LastOperationInfo infoEntry = new LastOperationInfo();
        infoEntry.seqId = op.seqId;
        infoEntry.reply = r;
        duplicateTable.put(op.clientId, infoEntry);
        return r;
    }

    private void makeSnapshot(int index) {
        synchronized (mu) {
            SnapshotState st = new SnapshotState();
            st.kv = new HashMap<>(stateMachine.kv);
            st.duplicateTable = new HashMap<>(duplicateTable);
            rf.snapshot(index, LabGob.encode(st));
        }
    }

    private void restoreFromSnapshot(byte[] snapshot) {
        if (snapshot == null || snapshot.length == 0) {
            return;
        }
        SnapshotState st = LabGob.decode(snapshot);
        stateMachine.kv = st.kv == null ? new HashMap<>() : st.kv;
        duplicateTable.clear();
        if (st.duplicateTable != null) {
            duplicateTable.putAll(st.duplicateTable);
        }
    }

    public void kill() {
        rf.kill();
    }
}
