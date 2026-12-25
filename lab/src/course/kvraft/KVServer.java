package course.kvraft;

import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static course.kvraft.KvCommon.*;

/**
 * ★ 学生骨架 ★ —— kvraft 服务端（S5）。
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
 *   3. 应用到 stateMachine；把结果 offer 给 notifyChans[index]（仅当自己还是 leader）
 *   4. maxraftstate 超限 → 做快照（快照里必须有 duplicateTable！）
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

        // TODO(S5): 从 persister.readSnapshot() 恢复（见 restoreFromSnapshot）
        // TODO(S5): 启动 applyTask 线程
    }

    public Raft getRaft() {
        return rf;
    }

    public void Get(GetArgs args, GetReply reply) {
        // TODO(S5): 读也要走 Raft（线性一致读）
        reply.err = ERR_WRONG_LEADER;
    }

    public void PutAppend(PutAppendArgs args, PutAppendReply reply) {
        // TODO(S5)
        reply.err = ERR_WRONG_LEADER;
    }

    private void applyTask() {
        // TODO(S5)
    }

    private void makeSnapshot(int index) {
        // TODO(S5): 编码 {kv, duplicateTable} 交给 rf.snapshot(index, bytes)
    }

    private void restoreFromSnapshot(byte[] snapshot) {
        // TODO(S5)
    }

    public void kill() {
        rf.kill();
    }
}
