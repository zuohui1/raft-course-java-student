package course.shardctrler;

import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static course.shardctrler.CtrlerCommon.*;

/**
 * ★ 学生骨架 ★ —— 配置中心服务端（S6）。
 *
 * <p>和 kvraft 完全同构：三段式 + 幂等表 + notifyChans + applyTask。
 * 唯一区别：**不需要快照**（配置数据很小）。
 */
public class ShardCtrler {

    final int me;
    final Raft rf;
    final BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();
    final Object mu = new Object();

    int lastApplied = 0;
    final CtrlerStateMachine stateMachine = new CtrlerStateMachine();
    final Map<Integer, BlockingQueue<OpReply>> notifyChans = new HashMap<>();
    final Map<Long, LastOperationInfo> duplicateTable = new HashMap<>();

    public ShardCtrler(ClientEnd[] servers, int me, Persister persister) {
        this.me = me;
        this.rf = new Raft(servers, me, persister, applyCh);
        // TODO(S6): 启动 applyTask 线程
    }

    public Raft getRaft() {
        return rf;
    }

    public void Join(JoinArgs args, JoinReply reply) {
        // TODO(S6)
        reply.err = ERR_WRONG_LEADER;
    }

    public void Leave(LeaveArgs args, LeaveReply reply) {
        // TODO(S6)
        reply.err = ERR_WRONG_LEADER;
    }

    public void Move(MoveArgs args, MoveReply reply) {
        // TODO(S6)
        reply.err = ERR_WRONG_LEADER;
    }

    public void Query(QueryArgs args, QueryReply reply) {
        // TODO(S6)
        reply.err = ERR_WRONG_LEADER;
    }

    private void applyTask() {
        // TODO(S6)
    }

    public void kill() {
        rf.kill();
    }
}
