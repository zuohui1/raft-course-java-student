package course.kvraft;

import course.labrpc.ClientEnd;

import java.util.concurrent.ThreadLocalRandom;

import static course.kvraft.KvCommon.*;

/**
 * kvraft 客户端（S5）。
 *
 * <ul>
 *   <li>记住 {@code leaderId}，别每次都从 0 开始试（TestSpeed3A 会检查 RPC 次数）；</li>
 *   <li>{@code clientId} 随机、{@code seqId} 单调，<b>成功后才自增</b>；</li>
 *   <li>遇到 {@code !ok / ErrWrongLeader / ErrTimeout} 就换下一个节点重试。</li>
 * </ul>
 */
public class Clerk {

    private final ClientEnd[] servers;
    private int leaderId = 0;
    private final long clientId = ThreadLocalRandom.current().nextLong() & Long.MAX_VALUE;
    private long seqId = 0;

    public Clerk(ClientEnd[] servers) {
        this.servers = servers;
    }

    private int rotate() {
        leaderId = (leaderId + 1) % servers.length;
        return leaderId;
    }

    public String get(String key) {
        GetArgs args = new GetArgs();
        args.key = key;
        while (true) {
            GetReply reply = new GetReply();
            boolean ok = servers[leaderId].call("KVServer.Get", args, reply);
            if (ok && !ERR_WRONG_LEADER.equals(reply.err) && !ERR_TIMEOUT.equals(reply.err)) {
                return ERR_NO_KEY.equals(reply.err) ? "" : reply.value;
            }
            rotate();
            sleep(20);
        }
    }

    public void put(String key, String value) {
        putAppend(key, value, "Put");
    }

    public void append(String key, String value) {
        putAppend(key, value, "Append");
    }

    private void putAppend(String key, String value, String op) {
        PutAppendArgs args = new PutAppendArgs();
        args.key = key;
        args.value = value;
        args.op = op;
        args.clientId = clientId;
        args.seqId = seqId;
        while (true) {
            PutAppendReply reply = new PutAppendReply();
            boolean ok = servers[leaderId].call("KVServer.PutAppend", args, reply);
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
