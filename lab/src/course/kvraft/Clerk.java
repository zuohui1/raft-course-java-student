package course.kvraft;

import course.labrpc.ClientEnd;

import static course.kvraft.KvCommon.*;

/**
 * ★ 学生骨架 ★ —— kvraft 客户端（S5）。
 *
 * <p>要点：
 * <ul>
 *   <li>记住 {@code leaderId}，别每次都从 0 开始试（TestSpeed3A 会检查 RPC 次数）；</li>
 *   <li>{@code clientId} 随机、{@code seqId} 单调，**成功后才自增**；</li>
 *   <li>遇到 {@code !ok / ErrWrongLeader / ErrTimeout} 就换下一个节点重试。</li>
 * </ul>
 */
public class Clerk {

    private final ClientEnd[] servers;
    private int leaderId = 0;
    private final long clientId = new java.security.SecureRandom().nextLong() & Long.MAX_VALUE;
    private long seqId = 0;

    public Clerk(ClientEnd[] servers) {
        this.servers = servers;
    }

    public String get(String key) {
        // TODO(S5)
        return "";
    }

    public void put(String key, String value) {
        putAppend(key, value, "Put");
    }

    public void append(String key, String value) {
        putAppend(key, value, "Append");
    }

    private void putAppend(String key, String value, String op) {
        // TODO(S5)
    }
}
