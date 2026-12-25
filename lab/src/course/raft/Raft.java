package course.raft;

import course.labrpc.ClientEnd;
import course.labstore.Persister;

import java.util.concurrent.BlockingQueue;

/**
 * ★ 学生骨架 ★ —— 按 S1~S4 的顺序把 {@code TODO(Sx)} 补完。
 *
 * <p>这里只保留了"必须由你填"的部分：状态字段、构造、以及 Raft 对外的 API 与
 * 三个 RPC handler。完整参考实现在 {@code solution/src/course/raft/Raft.java}，
 * 但请先自己写，卡住了再看。
 *
 * <h2>对应关系（Go 版 → 本文件章节）</h2>
 * <pre>
 *   raft.go              → §1 状态与构造、§2 角色转换与公共 API
 *   raft_election.go     → §3 选举           S1
 *   raft_replication.go  → §4 日志复制        S2
 *   raft_persistence.go  → §5 持久化          S3
 *   raft_compaction.go   → §6 日志压缩        S4
 *   raft_application.go  → §7 应用循环        S2
 * </pre>
 *
 * <h2>并发约定（务必遵守，否则会死锁或数据竞争）</h2>
 * <ul>
 *   <li>所有状态访问都在 {@code synchronized (this)} 里（等价于 Go 的 {@code rf.mu}）；</li>
 *   <li>{@code applyCh} 的发送<b>必须在锁外</b>；</li>
 *   <li>RPC 调用（{@code peers[i].call}）一律在锁外发起，回到回调里再加锁处理；</li>
 *   <li>以 {@code Locked} 结尾的方法表示"调用者必须已持锁"。</li>
 * </ul>
 */
public class Raft {

    // ==================================================================
    // §1 状态与构造（已给出，不用改）
    // ==================================================================

    static final long ELECTION_TIMEOUT_MIN_MS = 250;
    static final long ELECTION_TIMEOUT_MAX_MS = 400;
    static final long REPLICATE_INTERVAL_MS = 40;

    static final int INVALID_TERM = 0;
    static final int INVALID_INDEX = 0;

    final ClientEnd[] peers;
    final Persister persister;
    final int me;

    Role role = Role.FOLLOWER;
    int currentTerm = 1;
    int votedFor = -1;
    RaftLog log;

    int[] nextIndex;
    int[] matchIndex;

    int commitIndex = 0;
    int lastApplied = 0;
    final BlockingQueue<ApplyMsg> applyCh;
    boolean snapPending = false;

    long electionStartNanos;
    long electionTimeoutMs;

    public Raft(ClientEnd[] peers, int me, Persister persister, BlockingQueue<ApplyMsg> applyCh) {
        this.peers = peers;
        this.persister = persister;
        this.me = me;
        this.applyCh = applyCh;

        this.nextIndex = new int[peers.length];
        this.matchIndex = new int[peers.length];
        this.log = new RaftLog(INVALID_INDEX, INVALID_TERM, null, null);

        // TODO(S1): 启动 electionTicker、applicationTicker 两个循环线程
        //           参考实现：Tasks.spawnLoop("raft-" + me + "-election", this::electionTicker)
        // TODO(S3): 在启动前调用 readPersist(persister.readRaftState()) 恢复状态
    }

    // ==================================================================
    // §2 角色转换与公共 API
    // ==================================================================

    /** 降级为 follower。注意：term 相同时不要清掉 votedFor。 */
    private void becomeFollowerLocked(int term) {
        // TODO(S1)
    }

    /** term++，投自己一票，并**重置选举计时器**（漏了这句会选举风暴）。 */
    private void becomeCandidateLocked() {
        // TODO(S1)
    }

    /** 只有 Candidate 能当选；初始化 nextIndex/matchIndex。 */
    private void becomeLeaderLocked() {
        // TODO(S1)
    }

    /** 迟到的回包是否已经"不属于当年那场选举/那一届 leader"。 */
    private boolean contextLostLocked(Role r, int term) {
        return !(currentTerm == term && role == r);
    }

    public State getState() {
        // TODO(S1): 返回 (currentTerm, role == LEADER)
        return new State(0, false);
    }

    public int getRaftStateSize() {
        // TODO(S4): 返回 persister.raftStateSize()
        return 0;
    }

    /** 只有 leader 能接受命令；返回追加后的 index/term。 */
    public StartResult start(Object command) {
        // TODO(S2): 非 leader 返回 StartResult.NOT_LEADER；
        //           leader 追加 LogEntry(currentTerm, true, command) 并持久化
        return StartResult.NOT_LEADER;
    }

    public void kill() {
        // TODO(S1): 置 dead 标记、notifyAll 唤醒 apply 循环、interrupt 所有 ticker
    }

    public boolean killed() {
        return false;   // TODO(S1): 返回 dead 标记
    }

    // ==================================================================
    // §3 选举（S1）
    // ==================================================================

    void resetElectionTimerLocked() {
        // TODO(S1): electionStartNanos = System.nanoTime();
        //           electionTimeoutMs = 250 + rand(150)
    }

    boolean isElectionTimeoutLocked() {
        // TODO(S1): 判断是否已超时
        return false;
    }

    /** 候选人的最后一条日志是否比我旧？旧就拒绝给他投票。 */
    boolean isMoreUpToDateLocked(int candidateIndex, int candidateTerm) {
        // TODO(S1): 先比最后一条的 term，再比长度
        return false;
    }

    /** RPC handler：Raft.RequestVote */
    public void RequestVote(RequestVoteArgs args, RequestVoteReply reply) {
        // TODO(S1): 四道闸
        //   ① args.term < currentTerm → 拒绝
        //   ② args.term > currentTerm → 降级
        //   ③ votedFor != -1          → 拒绝
        //   ④ 候选人日志不如我新       → 拒绝
        //   通过：投票 + 持久化 + 重置选举计时器
    }

    void startElection(int term) {
        // TODO(S1): 自己一票，然后给每个 peer 起一个线程发 RequestVote
        //   回包处理顺序：对齐 term → 检查 contextLost → 计票 → 过半则 becomeLeader + 启动复制
    }

    private void electionTicker() {
        // TODO(S1): while (!killed()) { 若 role != LEADER 且超时 → becomeCandidate + startElection; sleep(50~350ms) }
    }

    // ==================================================================
    // §4 日志复制（S2）
    // ==================================================================

    /** RPC handler：Raft.AppendEntries */
    public void AppendEntries(AppendEntriesArgs args, AppendEntriesReply reply) {
        // TODO(S2): 对齐 term → 续命选举计时器 → 三条拒绝路径（我太短 / 已被快照裁掉 / term 冲突）
        //           → appendFrom + 持久化 → 推进 commitIndex（记得取 min！）
    }

    boolean startReplication(int term) {
        // TODO(S2): 对每个 peer 计算 prevIdx/prevTerm/entries，起线程发 AppendEntries
        //           若 prevIdx < log.snapLastIdx 则改发 InstallSnapshot（S4）
        return false;
    }

    private void replicationTicker(int term) {
        // TODO(S2): while (!killed()) { startReplication(term)；返回 false 就退出；sleep(REPLICATE_INTERVAL_MS) }
    }

    // ==================================================================
    // §5 持久化（S3）
    // ==================================================================

    void persistLocked() {
        // TODO(S3): 把 currentTerm / votedFor / snapLastIdx / snapLastTerm / tailLog 编码后
        //           与 log.snapshot 一起原子保存：persister.save(bytes, log.snapshot)
    }

    void readPersist(byte[] data) {
        // TODO(S3): 反序列化恢复；并让 commitIndex/lastApplied 不小于 log.snapLastIdx
    }

    // ==================================================================
    // §6 日志压缩 / 快照（S4）
    // ==================================================================

    public void snapshot(int index, byte[] snapshot) {
        // TODO(S4): 校验 index <= commitIndex 且 index > log.snapLastIdx
        //           → log.doSnapshot(index, snapshot) → persistLocked()
    }

    /** RPC handler：Raft.InstallSnapshot */
    public void InstallSnapshot(InstallSnapshotArgs args, InstallSnapshotReply reply) {
        // TODO(S4): 对齐 term（注意用 >=，同 term 的 Candidate 也要降级）
        //           → 已装过就忽略 → log.installSnapshot → 持久化 → snapPending=true → 唤醒 apply
    }

    // ==================================================================
    // §7 应用循环（S2/S4）
    // ==================================================================

    void applicationTicker() {
        // TODO(S2): 用 wait()/notifyAll() 等待 (commitIndex > lastApplied) 或 snapPending
        //           → 锁内取出 [lastApplied+1, commitIndex] 的条目 → 锁外 put 到 applyCh
        //           → 锁内推进 lastApplied
        // TODO(S4): snapPending 时投递 ApplyMsg.ofSnapshot(...)，然后 lastApplied = snapLastIdx
    }
}