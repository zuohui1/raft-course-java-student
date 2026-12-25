package course.shardkv;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/** 单个分片的状态机：一份 KV + 迁移状态。 */
public class MemoryKVStateMachine implements Serializable {

    private static final long serialVersionUID = 1L;

    public Map<String, String> kv = new HashMap<>();
    public ShardKvCommon.ShardStatus status = ShardKvCommon.ShardStatus.NORMAL;

    public String get(String key) {
        return kv.get(key);
    }

    public void put(String key, String value) {
        kv.put(key, value);
    }

    public void append(String key, String value) {
        kv.merge(key, value, String::concat);
    }

    /** 迁移时必须拷贝一份，避免调用方持有内部 map 的引用。 */
    public Map<String, String> copyData() {
        return new HashMap<>(kv);
    }
}
