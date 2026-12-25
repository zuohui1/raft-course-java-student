package course.shardctrler;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * ★ 学生骨架 ★ —— 配置状态机（S6）。
 *
 * <p>配置序列 {@code Configs[]} 一旦 append 就不可变；三个变更操作都生成新的一份。
 *
 * <p><b>最容易踩的坑：确定性。</b> {@code gidToShards} 是 map，
 * 遍历顺序不稳定；如果直接按 map 顺序决定"搬哪个 shard"，
 * 不同副本会算出不同配置 → 测试偶发失败。所有涉及选择的地方**必须排序**。
 */
public class CtrlerStateMachine {

    public final List<Config> configs = new ArrayList<>();

    public CtrlerStateMachine() {
        configs.add(Config.defaultConfig());
    }

    /** num < 0 或越界时返回最新配置。返回副本，避免调用方改坏历史。 */
    public Config query(int num) {
        // TODO(S6)
        return Config.defaultConfig();
    }

    /** 加入组 + 完整均衡（任意两个非 0 组的 shard 数差 ≤ 1）。 */
    public void join(Map<Integer, List<String>> groups) {
        // TODO(S6)
        // 提示：1) copy 上一份  2) 合并 groups  3) 建 gid -> [shard]
        //       4) 循环：max/min 差 > 1 就搬一个  5) 写回 shards  6) append
    }

    /** 删除组 + 把失去主人的 shard 塞给当前最少的组。 */
    public void leave(List<Integer> gids) {
        // TODO(S6)
    }

    /** 手工把某个 shard 交给某个 gid。 */
    public void move(int shard, int gid) {
        // TODO(S6)
    }

    /** shard 最多的组；若 gid 0 还有 shard 就优先返回 0。 */
    static int gidWithMaxShards(Map<Integer, List<Integer>> gidToShards) {
        // TODO(S6)
        return -1;
    }

    /** shard 最少的组（跳过 0）。 */
    static int gidWithMinShards(Map<Integer, List<Integer>> gidToShards) {
        // TODO(S6)
        return -1;
    }
}
