package course.shardkv;

import course.labrpc.ClientEnd;
import course.shardctrler.Config;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static course.shardkv.ShardKvCommon.*;

/**
 * 分片 KV 客户端（S7）。
 *
 * <p>路由：{@code key -> shard -> gid -> servers -> leader}。
 *
 * <ul>
 *   <li>{@code ErrWrongLeader/ErrTimeout/RPC 失败}：组内换下一个节点；</li>
 *   <li>{@code ErrWrongGroup}：换 leader 没用，直接重查配置；</li>
 *   <li>组内转了一圈都不行：sleep 一下再重查配置。</li>
 * </ul>
 */
public class Clerk {

    private final course.shardctrler.Clerk sm;
    private Config config = Config.defaultConfig();
    private final Function<String, ClientEnd> makeEnd;
    private final Map<Integer, Integer> leaderIds = new HashMap<>();
    private final long clientId = new java.security.SecureRandom().nextLong() & Long.MAX_VALUE;
    private long seqId = 0;

    public Clerk(ClientEnd[] ctrlers, Function<String, ClientEnd> makeEnd) {
        this.sm = new course.shardctrler.Clerk(ctrlers);
        this.makeEnd = makeEnd;
    }

    public String get(String key) {
        int shard = ShardKV.key2shard(key);
        while (true) {
            int gid = config.shards[shard];
            if (gid == 0) {
                refreshConfig();
                sleep(20);
                continue;
            }
            List<String> servers = config.groups.get(gid);
            if (servers == null || servers.isEmpty()) {
                refreshConfig();
                sleep(20);
                continue;
            }
            int start = leaderIds.getOrDefault(gid, 0);
            boolean wrongGroup = false;
            for (int k = 0; k < servers.size(); k++) {
                int idx = (start + k) % servers.size();
                ClientEnd end = makeEnd.apply(servers.get(idx));
                if (end == null) {
                    continue;
                }
                GetArgs args = new GetArgs();
                args.key = key;
                GetReply reply = new GetReply();
                boolean ok = end.call("ShardKV.Get", args, reply);
                if (ok && !ERR_WRONG_LEADER.equals(reply.err) && !ERR_TIMEOUT.equals(reply.err)) {
                    leaderIds.put(gid, idx);
                    if (ERR_WRONG_GROUP.equals(reply.err)) {
                        wrongGroup = true;
                        break;
                    }
                    return ERR_NO_KEY.equals(reply.err) ? "" : reply.value;
                }
            }
            if (wrongGroup) {
                refreshConfig();
            } else {
                sleep(20);
                refreshConfig();
            }
        }
    }

    public void put(String key, String value) {
        putAppend(key, value, "Put");
    }

    public void append(String key, String value) {
        putAppend(key, value, "Append");
    }

    private void putAppend(String key, String value, String op) {
        int shard = ShardKV.key2shard(key);
        while (true) {
            int gid = config.shards[shard];
            if (gid == 0) {
                refreshConfig();
                sleep(20);
                continue;
            }
            List<String> servers = config.groups.get(gid);
            if (servers == null || servers.isEmpty()) {
                refreshConfig();
                sleep(20);
                continue;
            }
            int start = leaderIds.getOrDefault(gid, 0);
            boolean wrongGroup = false;
            for (int k = 0; k < servers.size(); k++) {
                int idx = (start + k) % servers.size();
                ClientEnd end = makeEnd.apply(servers.get(idx));
                if (end == null) {
                    continue;
                }
                PutAppendArgs args = new PutAppendArgs();
                args.key = key;
                args.value = value;
                args.op = op;
                args.clientId = clientId;
                args.seqId = seqId;
                PutAppendReply reply = new PutAppendReply();
                boolean ok = end.call("ShardKV.PutAppend", args, reply);
                if (ok && OK.equals(reply.err)) {
                    leaderIds.put(gid, idx);
                    seqId++;
                    return;
                }
                if (ok && ERR_WRONG_GROUP.equals(reply.err)) {
                    wrongGroup = true;
                    break;
                }
            }
            if (wrongGroup) {
                refreshConfig();
            } else {
                sleep(20);
                refreshConfig();
            }
        }
    }

    private void refreshConfig() {
        Config c = sm.query(-1);
        if (c != null) {
            config = c;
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
