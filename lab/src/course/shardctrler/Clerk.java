package course.shardctrler;

import course.labrpc.ClientEnd;

import java.util.List;
import java.util.Map;

import static course.shardctrler.CtrlerCommon.*;

/**
 * ★ 学生骨架 ★ —— 配置中心客户端（S6）。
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

    public Config query(int num) {
        // TODO(S6)
        return Config.defaultConfig();
    }

    public void join(Map<Integer, List<String>> groups) {
        // TODO(S6)
    }

    public void leave(List<Integer> gids) {
        // TODO(S6)
    }

    public void move(int shard, int gid) {
        // TODO(S6)
    }
}
