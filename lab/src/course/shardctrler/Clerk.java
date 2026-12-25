package course.shardctrler;

import course.labrpc.ClientEnd;

import java.util.List;
import java.util.Map;

import static course.shardctrler.CtrlerCommon.*;

/**
 * 配置中心客户端（S6）。
 *
 * <p>四个方法共享同一个 clientId + seqId；失败就换 leader 重试，
 * 成功后才 seqId++（这样重试能被服务端识别为重复）。
 */
public class Clerk {

    private final ClientEnd[] servers;
    private int leaderId = 0;
    private final long clientId = new java.security.SecureRandom().nextLong() & Long.MAX_VALUE;
    private long seqId = 0;

    public Clerk(ClientEnd[] servers) {
        this.servers = servers;
    }

    private int rotate() {
        leaderId = (leaderId + 1) % servers.length;
        return leaderId;
    }

    public Config query(int num) {
        QueryArgs args = new QueryArgs();
        args.num = num;
        while (true) {
            QueryReply reply = new QueryReply();
            boolean ok = servers[leaderId].call("ShardCtrler.Query", args, reply);
            if (ok && OK.equals(reply.err)) {
                return reply.config;
            }
            rotate();
            sleep(20);
        }
    }

    public void join(Map<Integer, List<String>> groups) {
        JoinArgs args = new JoinArgs();
        args.servers = groups;
        args.clientId = clientId;
        args.seqId = seqId;
        while (true) {
            JoinReply reply = new JoinReply();
            boolean ok = servers[leaderId].call("ShardCtrler.Join", args, reply);
            if (ok && OK.equals(reply.err)) {
                seqId++;
                return;
            }
            rotate();
            sleep(20);
        }
    }

    public void leave(List<Integer> gids) {
        LeaveArgs args = new LeaveArgs();
        args.gids = gids;
        args.clientId = clientId;
        args.seqId = seqId;
        while (true) {
            LeaveReply reply = new LeaveReply();
            boolean ok = servers[leaderId].call("ShardCtrler.Leave", args, reply);
            if (ok && OK.equals(reply.err)) {
                seqId++;
                return;
            }
            rotate();
            sleep(20);
        }
    }

    public void move(int shard, int gid) {
        MoveArgs args = new MoveArgs();
        args.shard = shard;
        args.gid = gid;
        args.clientId = clientId;
        args.seqId = seqId;
        while (true) {
            MoveReply reply = new MoveReply();
            boolean ok = servers[leaderId].call("ShardCtrler.Move", args, reply);
            if (ok && OK.equals(reply.err)) {
                seqId++;
                return;
            }
            rotate();
            sleep(20);
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
