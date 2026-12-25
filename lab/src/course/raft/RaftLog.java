package course.raft;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * 带快照的日志（对应 Go 版 raft_log.go）。
 *
 * <h2>索引方案：一条"哨兵条目"</h2>
 * <pre>
 *   逻辑 index:   0 .... snapLastIdx | snapLastIdx+1 ......... size()-1
 *   tailLog 下标:              0     |        1       ......... len-1
 *                      （哨兵，term = snapLastTerm，commandValid = false）
 * </pre>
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
        st.snapLastIdx = snapLastIdx;
        st.snapLastTerm = snapLastTerm;
        st.tailLog = new ArrayList<>(tailLog);
    }

    public void loadFrom(PersistState st) {
        snapLastIdx = st.snapLastIdx;
        snapLastTerm = st.snapLastTerm;
        tailLog = new ArrayList<>(st.tailLog);
    }

    // ------------------------------------------------------------------
    // 只读
    // ------------------------------------------------------------------

    public int size() {
        return snapLastIdx + tailLog.size();
    }

    public int idx(int logicIdx) {
        if (logicIdx < snapLastIdx || logicIdx > size() - 1) {
            throw new IllegalStateException("raft log idx out of range: " + logicIdx
                    + " log=[" + snapLastIdx + "," + size() + ")");
        }
        return logicIdx - snapLastIdx;
    }

    public LogEntry at(int logicIdx) {
        return tailLog.get(idx(logicIdx));
    }

    /** @return {@code {index, term}} */
    public int[] last() {
        int index = size() - 1;
        return new int[]{index, tailLog.get(tailLog.size() - 1).term};
    }

    /** 该 term 的第一条日志 index；找不到返回 0（用于冲突加速回退）。 */
    public int firstFor(int term) {
        for (int i = 1; i < tailLog.size(); i++) {
            if (tailLog.get(i).term == term) {
                return snapLastIdx + i;
            }
        }
        return 0;
    }

    /** {@code [startIdx, size())} 的副本。 */
    public List<LogEntry> tail(int startIdx) {
        if (startIdx >= size()) {
            return new ArrayList<>();
        }
        int from = idx(startIdx);
        return new ArrayList<>(tailLog.subList(from, tailLog.size()));
    }

    // ------------------------------------------------------------------
    // 变更
    // ------------------------------------------------------------------

    public void append(LogEntry e) {
        tailLog.add(e);
    }

    /** 覆盖式写入：截断 prevIdx 之后的内容再追加（Raft 修复分歧的唯一手段）。 */
    public void appendFrom(int logicPrevIndex, List<LogEntry> entries) {
        int keep = idx(logicPrevIndex) + 1;
        tailLog = new ArrayList<>(tailLog.subList(0, keep));
        if (entries != null) {
            tailLog.addAll(entries);
        }
    }

    /** 应用层检查点：把 index 变成新哨兵，保留其后的尾巴。 */
    public void doSnapshot(int index, byte[] snap) {
        if (index <= snapLastIdx) {
            return;
        }
        int i = idx(index);
        snapLastIdx = index;
        snapLastTerm = tailLog.get(i).term;
        snapshot = snap;
        List<LogEntry> next = new ArrayList<>();
        next.add(new LogEntry(snapLastTerm, false, null));   // 新哨兵
        next.addAll(tailLog.subList(i + 1, tailLog.size()));
        tailLog = next;
    }

    /** 安装 leader 的快照：丢弃全部本地日志。 */
    public void installSnapshot(int index, int term, byte[] snap) {
        snapLastIdx = index;
        snapLastTerm = term;
        snapshot = snap;
        List<LogEntry> next = new ArrayList<>();
        next.add(new LogEntry(snapLastTerm, false, null));
        tailLog = next;
    }

    @Override
    public String toString() {
        return "log[" + snapLastIdx + ", " + size() + ")";
    }
}
