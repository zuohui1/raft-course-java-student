package course.shardctrler;

import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;
import course.raft.StartResult;
import course.util.Tasks;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static course.shardctrler.CtrlerCommon.*;

/**
 * 配置中心服务端（S6）。
 *
 * <p>和 kvraft 完全同构：三段式 + 幂等表 + notifyChans + applyTask；
 * 区别：不需要快照，命令为 Join/Leave/Move/Query 四类。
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
        Tasks.spawnLoop("ctrler-" + me + "-apply", this::applyTask);
    }

    public Raft getRaft() {
        return rf;
    }

    public void Join(JoinArgs args, JoinReply reply) {
        Op op = new Op();
        op.type = OpType.JOIN;
        op.servers = args.servers;
        op.clientId = args.clientId;
        op.seqId = args.seqId;
        OpReply r = command(op);
        reply.err = r.err;
    }

    public void Leave(LeaveArgs args, LeaveReply reply) {
        Op op = new Op();
        op.type = OpType.LEAVE;
        op.gids = args.gids;
        op.clientId = args.clientId;
        op.seqId = args.seqId;
        OpReply r = command(op);
        reply.err = r.err;
    }

    public void Move(MoveArgs args, MoveReply reply) {
        Op op = new Op();
        op.type = OpType.MOVE;
        op.shard = args.shard;
        op.gid = args.gid;
        op.clientId = args.clientId;
        op.seqId = args.seqId;
        OpReply r = command(op);
        reply.err = r.err;
    }

    public void Query(QueryArgs args, QueryReply reply) {
        Op op = new Op();
        op.type = OpType.QUERY;
        op.num = args.num;
        OpReply r = command(op);
        reply.err = r.err;
        reply.config = r.config;
    }

    /** 三段式：前置幂等 → 提交 Raft → 等结果。 */
    private OpReply command(Op op) {
        if (op.type != OpType.QUERY) {
            synchronized (mu) {
                LastOperationInfo info = duplicateTable.get(op.clientId);
                if (info != null && op.seqId <= info.seqId) {
                    return info.reply;
                }
            }
        }
        StartResult res = rf.start(op);
        if (!res.isLeader) {
            OpReply r = new OpReply();
            r.err = ERR_WRONG_LEADER;
            return r;
        }
        BlockingQueue<OpReply> q = new LinkedBlockingQueue<>();
        synchronized (mu) {
            notifyChans.put(res.index, q);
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
                notifyChans.remove(res.index);
            }
        }
        if (r == null) {
            OpReply t = new OpReply();
            t.err = ERR_TIMEOUT;
            return t;
        }
        return r;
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
        }
    }

    /** 调用者必须持有 mu。 */
    private OpReply applyLocked(Op op) {
        OpReply r = new OpReply();
        if (op.type == OpType.QUERY) {
            r.config = stateMachine.query(op.num);
            r.err = OK;
            return r;
        }
        LastOperationInfo info = duplicateTable.get(op.clientId);
        if (info != null && op.seqId <= info.seqId) {
            return info.reply;
        }
        switch (op.type) {
            case JOIN:
                stateMachine.join(op.servers);
                break;
            case LEAVE:
                stateMachine.leave(op.gids);
                break;
            case MOVE:
                stateMachine.move(op.shard, op.gid);
                break;
            default:
                break;
        }
        r.err = OK;
        LastOperationInfo infoEntry = new LastOperationInfo();
        infoEntry.seqId = op.seqId;
        infoEntry.reply = r;
        duplicateTable.put(op.clientId, infoEntry);
        return r;
    }

    public void kill() {
        rf.kill();
    }
}
