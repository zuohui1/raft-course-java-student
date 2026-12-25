package course.raft;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * ★ 学生骨架 ★ —— 带快照的日志（对应 Go 版 raft_log.go）。
 *
 * <h2>索引方案：一条"哨兵条目"</h2>
 * <pre>
 *   逻辑 index:   0 .... snapLastIdx | snapLastIdx+1 ......... size()-1
 *   tailLog 下标:              0     |        1       ......... len-1
 *                      （哨兵，term = snapLastTerm，commandValid = false）
 * </pre>
 * <ul>
 *   <li>{@code size() = snapLastIdx + tailLog.size()}；</li>
 *   <li>{@code idx(logicIdx) = logicIdx - snapLastIdx}，越界要主动抛异常（帮你早发现 bug）。</li>
 * </ul>
 *
 * <p><b>为什么要哨兵？</b> {@code AppendEntries} 要用
 * {@code log.at(prevLogIndex).term}，而 prevLogIndex 可能正好等于 snapLastIdx。
 * 有哨兵就不用在每个调用点特判快照边界。
 */
public class RaftLog implements Serializable {

    private static final long serialVersionUID = 1L;

    public int snapLastIdx;
    public int snapLastTerm;
    public byte[] snapshot;
    /** tailLog[0] 是哨兵。 */
    public List<LogEntry> tailLog;

    public RaftLog(int snapLastIdx, int snapLastTerm, byte[] snapshot, List<LogEntry> entries) {
        this.snapLastIdx = snapLastIdx;
        this.snapLastTerm = snapLastTerm;
        this.snapshot = snapshot;
        this.tailLog = new ArrayList<>();
        this.tailLog.add(new LogEntry(snapLastTerm, false, null));   // 哨兵
        if (entries != null) {
            this.tailLog.addAll(entries);
        }
    }

    /** 持久化用的扁平结构（不含 snapshot 字节，避免 raft state 膨胀）。 */
    public static class PersistState implements Serializable {
        private static final long serialVersionUID = 1L;
        public int currentTerm;
        public int votedFor;
        public int snapLastIdx;
        public int snapLastTerm;
        public ArrayList<LogEntry> tailLog;
    }

    public void dumpTo(PersistState st) {
        // TODO(S3): 把 snapLastIdx/snapLastTerm/tailLog 写进 st
    }

    public void loadFrom(PersistState st) {
        // TODO(S3): 从 st 恢复
    }

    // ------------------------------------------------------------------
    // 只读
    // ------------------------------------------------------------------

    public int size() {
        // TODO(S2): snapLastIdx + tailLog.size()
        return 0;
    }

    public int idx(int logicIdx) {
        // TODO(S2): 越界抛 IllegalStateException，否则返回 logicIdx - snapLastIdx
        return 0;
    }

    public LogEntry at(int logicIdx) {
        // TODO(S2)
        return null;
    }

    /** @return {@code {index, term}} */
    public int[] last() {
        // TODO(S2)
        return new int[]{0, 0};
    }

    /** 该 term 的第一条日志 index；找不到返回 0（用于冲突加速回退）。 */
    public int firstFor(int term) {
        // TODO(S2)
        return 0;
    }

    /** {@code [startIdx, size())} 的副本。 */
    public List<LogEntry> tail(int startIdx) {
        // TODO(S2)
        return java.util.Collections.emptyList();
    }

    // ------------------------------------------------------------------
    // 变更
    // ------------------------------------------------------------------

    public void append(LogEntry e) {
        // TODO(S2)
    }

    /** 覆盖式写入：截断 prevIdx 之后的内容再追加（Raft 修复分歧的唯一手段）。 */
    public void appendFrom(int logicPrevIndex, List<LogEntry> entries) {
        // TODO(S2)
    }

    /** 应用层检查点：把 index 变成新哨兵，保留其后的尾巴。 */
    public void doSnapshot(int index, byte[] snap) {
        // TODO(S4)
    }

    /** 安装 leader 的快照：丢弃全部本地日志。 */
    public void installSnapshot(int index, int term, byte[] snap) {
        // TODO(S4)
    }

    @Override
    public String toString() {
        // 调试用，可以先留空
        return "log[" + snapLastIdx + ", " + size() + ")";
    }
}
