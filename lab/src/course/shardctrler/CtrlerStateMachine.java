package course.shardctrler;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 配置状态机（S6）。
 *
 * <p>配置序列 {@code configs[]} 一旦 append 就不可变；三个变更操作都生成新的一份。
 *
 * <p><b>确定性：</b>选 max/min 组时先按 gid 排序，避免 HashMap 遍历顺序导致各副本算出不同配置。
 */
public class CtrlerStateMachine {

    public final List<Config> configs = new ArrayList<>();

    public CtrlerStateMachine() {
        configs.add(Config.defaultConfig());
    }

    /** num < 0 或越界时返回最新配置。返回副本，避免调用方改坏历史。 */
    public Config query(int num) {
        if (num < 0 || num >= configs.size()) {
            return configs.get(configs.size() - 1).copy();
        }
        return configs.get(num).copy();
    }

    /** 加入组 + 完整均衡（任意两个非 0 组的 shard 数差 ≤ 1）。 */
    public void join(Map<Integer, List<String>> groups) {
        Config cfg = configs.get(configs.size() - 1).copy();
        // 1) 合并新组到 groups（已存在的组用新的服务器列表覆盖）
        if (groups != null) {
            for (Map.Entry<Integer, List<String>> e : groups.entrySet()) {
                cfg.groups.put(e.getKey(), new ArrayList<>(e.getValue()));
            }
        }
        // 2) gid -> [shard]（新加入的组先占一个空列表，保证能被选为最少组）
        Map<Integer, List<Integer>> gidToShards = new TreeMap<>();
        for (int gid : cfg.groups.keySet()) {
            gidToShards.computeIfAbsent(gid, k -> new ArrayList<>());
        }
        for (int i = 0; i < Config.N_SHARDS; i++) {
            int gid = cfg.shards[i];
            gidToShards.computeIfAbsent(gid, k -> new ArrayList<>()).add(i);
        }
        // 3) 循环搬移直到 0 已空且各组差 ≤ 1
        while (true) {
            int maxGid = gidWithMaxShards(gidToShards);
            int minGid = gidWithMinShards(gidToShards);
            if (maxGid != 0 && minGid != -1
                    && gidToShards.get(maxGid).size() - gidToShards.get(minGid).size() <= 1) {
                break;
            }
            if (minGid == -1) {
                break; // 没有可接收 shard 的组，无法继续
            }
            int shard = gidToShards.get(maxGid).remove(0);
            gidToShards.computeIfAbsent(minGid, k -> new ArrayList<>()).add(shard);
        }
        // 4) 写回 shards
        for (Map.Entry<Integer, List<Integer>> e : gidToShards.entrySet()) {
            for (int shard : e.getValue()) {
                cfg.shards[shard] = e.getKey();
            }
        }
        cfg.num = configs.size();
        configs.add(cfg);
    }

    /** 删除组 + 把失去主人的 shard 塞给当前最少的组。 */
    public void leave(List<Integer> gids) {
        Config cfg = configs.get(configs.size() - 1).copy();
        if (gids != null) {
            for (int gid : gids) {
                cfg.groups.remove(gid);
            }
        }
        // 失去主人的 shard 归 0
        for (int i = 0; i < Config.N_SHARDS; i++) {
            if (gids != null && gids.contains(cfg.shards[i])) {
                cfg.shards[i] = 0;
            }
        }
        Map<Integer, List<Integer>> gidToShards = new TreeMap<>();
        for (int i = 0; i < Config.N_SHARDS; i++) {
            int gid = cfg.shards[i];
            gidToShards.computeIfAbsent(gid, k -> new ArrayList<>()).add(i);
        }
        // 把 0 的 shard 逐个塞给当前最少的组
        while (gidToShards.containsKey(0) && !gidToShards.get(0).isEmpty()) {
            int minGid = gidWithMinShards(gidToShards);
            if (minGid == -1) {
                break;
            }
            int shard = gidToShards.get(0).remove(0);
            gidToShards.computeIfAbsent(minGid, k -> new ArrayList<>()).add(shard);
        }
        for (Map.Entry<Integer, List<Integer>> e : gidToShards.entrySet()) {
            for (int shard : e.getValue()) {
                cfg.shards[shard] = e.getKey();
            }
        }
        cfg.num = configs.size();
        configs.add(cfg);
    }

    /** 手工把某个 shard 交给某个 gid。 */
    public void move(int shard, int gid) {
        Config cfg = configs.get(configs.size() - 1).copy();
        cfg.shards[shard] = gid;
        cfg.num = configs.size();
        configs.add(cfg);
    }

    /** shard 最多的组；若 gid 0 还有 shard 就优先返回 0。 */
    static int gidWithMaxShards(Map<Integer, List<Integer>> gidToShards) {
        List<Integer> zero = gidToShards.get(0);
        if (zero != null && !zero.isEmpty()) {
            return 0;
        }
        List<Integer> gids = new ArrayList<>(gidToShards.keySet());
        gids.sort(Integer::compareTo);
        int best = -1;
        int bestSize = -1;
        for (int gid : gids) {
            int size = gidToShards.get(gid).size();
            if (size > bestSize) {
                bestSize = size;
                best = gid;
            }
        }
        return best;
    }

    /** shard 最少的组（跳过 0）。 */
    static int gidWithMinShards(Map<Integer, List<Integer>> gidToShards) {
        List<Integer> gids = new ArrayList<>(gidToShards.keySet());
        gids.sort(Integer::compareTo);
        int best = -1;
        int bestSize = Integer.MAX_VALUE;
        for (int gid : gids) {
            if (gid == 0) {
                continue;
            }
            int size = gidToShards.get(gid).size();
            if (size < bestSize) {
                bestSize = size;
                best = gid;
            }
        }
        return best;
    }
}
