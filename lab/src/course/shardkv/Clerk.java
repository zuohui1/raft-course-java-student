package course.shardkv;

import course.labrpc.ClientEnd;
import course.shardctrler.Config;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static course.shardkv.ShardKvCommon.*;

/**
 * ★ 学生骨架 ★ —— 分片 KV 客户端（S7）。
 *
 * <p>路由：{@code key -> shard -> gid -> servers -> leader}。
 *
 * <p>三类失败的处理方式不同：
 * <ul>
 *   <li>{@code ErrWrongLeader/ErrTimeout/RPC 失败}：组内换下一个节点；</li>
 *   <li>{@code ErrWrongGroup}：**换 leader 没用**，直接重查配置；</li>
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
        // TODO(S7)
        return "";
    }

    public void put(String key, String value) {
        putAppend(key, value, "Put");
    }

    public void append(String key, String value) {
        putAppend(key, value, "Append");
    }

    private void putAppend(String key, String value, String op) {
        // TODO(S7)
    }
}
