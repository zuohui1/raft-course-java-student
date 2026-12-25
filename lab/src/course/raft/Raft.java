package course.raft;

import course.labrpc.ClientEnd;
import course.labgob.LabGob;
import course.labstore.Persister;
import course.util.Tasks;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Raft 副本实现（S1 选举 / S2 日志复制 / S3 持久化 / S4 快照）。
 *
 * <p>并发约定：所有状态读写都在 {@code synchronized (this)} 内；applyCh 发送在锁外；
 * RPC 调用在锁外发起，回到回调里再加锁；以 {@code Locked} 结尾的方法调用者必须已持锁。
 */
public class Raft {

    // ==================================================================
    // §1 状态与构造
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

    private boolean dead = false;
    private Thread electionThread;
    private Thread replicationThread;
    private Thread appThread;

    public Raft(ClientEnd[] peers, int me, Persister persister, BlockingQueue<ApplyMsg> applyCh) {
        this.peers = peers;
        this.persister = persister;
        this.me = me;
        this.applyCh = applyCh;

        this.nextIndex = new int[peers.length];
        this.matchIndex = new int[peers.length];
        this.log = new RaftLog(INVALID_INDEX, INVALID_TERM, null, null);

        readPersist(persister.readRaftState());
        resetElectionTimerLocked();

        electionThread = Tasks.spawnLoop("raft-" + me + "-election", this::electionTicker);
        appThread = Tasks.spawnLoop("raft-" + me + "-apply", this::applicationTicker);
    }

    // ==================================================================
    // §2 角色转换与公共 API
    // ==================================================================

    /** 降级为 follower。注意：term 相同时不要清掉 votedFor。 */
    private void becomeFollowerLocked(int term) {
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = -1;
            persistLocked();
        }
        role = Role.FOLLOWER;
        resetElectionTimerLocked();
    }

    /** term++，投自己一票，并**重置选举计时器**（漏了这句会选举风暴）。 */
    private void becomeCandidateLocked() {
        currentTerm++;
        role = Role.CANDIDATE;
        votedFor = me;
        persistLocked();
        resetElectionTimerLocked();
    }

    /** 只有 Candidate 能当选；初始化 nextIndex/matchIndex。 */
    private void becomeLeaderLocked() {
        if (role != Role.CANDIDATE) {
            return;
        }
        role = Role.LEADER;
        for (int i = 0; i < peers.length; i++) {
            nextIndex[i] = log.size();
            matchIndex[i] = 0;
        }
    }

    /** 迟到的回包是否已经"不属于当年那场选举/那一届 leader"。 */
    private boolean contextLostLocked(Role r, int term) {
        return !(currentTerm == term && role == r);
    }

    public synchronized State getState() {
        return new State(currentTerm, role == Role.LEADER);
    }

    public int getRaftStateSize() {
        return persister.raftStateSize();
    }

    /** 只有 leader 能接受命令；返回追加后的 index/term。 */
    public synchronized StartResult start(Object command) {
        if (role != Role.LEADER) {
            return StartResult.NOT_LEADER;
        }
        LogEntry e = new LogEntry(currentTerm, true, command);
        log.append(e);
        persistLocked();
        int index = log.size() - 1;
        notifyAll();
        startReplication(currentTerm);
        return new StartResult(index, currentTerm, true);
    }

    public synchronized void kill() {
        dead = true;
        notifyAll();
        if (electionThread != null) electionThread.interrupt();
        if (replicationThread != null) replicationThread.interrupt();
        if (appThread != null) appThread.interrupt();
    }

    public synchronized boolean killed() {
        return dead;
    }

    // ==================================================================
    // §3 选举（S1）
    // ==================================================================

    void resetElectionTimerLocked() {
        electionStartNanos = System.nanoTime();
        electionTimeoutMs = ELECTION_TIMEOUT_MIN_MS
                + ThreadLocalRandom.current().nextInt((int) (ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS + 1));
    }

    boolean isElectionTimeoutLocked() {
        return (System.nanoTime() - electionStartNanos) / 1_000_000 > electionTimeoutMs;
    }

    /** 候选人的最后一条日志是否比我新（新才给他投票）。 */
    boolean isMoreUpToDateLocked(int candidateIndex, int candidateTerm) {
        int[] last = log.last();
        int myTerm = last[1];
        int myIndex = last[0];
        if (candidateTerm != myTerm) {
            return candidateTerm > myTerm;
        }
        return candidateIndex >= myIndex;
    }

    /** RPC handler：Raft.RequestVote */
    public void RequestVote(RequestVoteArgs args, RequestVoteReply reply) {
        synchronized (this) {
            reply.term = currentTerm;
            reply.voteGranted = false;
            if (args.term < currentTerm) {
                return;
            }
            if (args.term > currentTerm) {
                becomeFollowerLocked(args.term);
            }
            if (votedFor != -1) {
                return;
            }
            if (!isMoreUpToDateLocked(args.lastLogIndex, args.lastLogTerm)) {
                return;
            }
            reply.voteGranted = true;
            votedFor = args.candidateId;
            persistLocked();
            resetElectionTimerLocked();
        }
    }

    void startElection(int term) {
        AtomicInteger votes = new AtomicInteger(1);
        for (int peer = 0; peer < peers.length; peer++) {
            if (peer == me) {
                continue;
            }
            final int p = peer;
            RequestVoteArgs args = new RequestVoteArgs();
            args.term = term;
            args.candidateId = me;
            int[] last = log.last();
            args.lastLogIndex = last[0];
            args.lastLogTerm = last[1];
            Tasks.run(() -> {
                RequestVoteReply reply = new RequestVoteReply();
                boolean ok = peers[p].call("Raft.RequestVote", args, reply);
                if (!ok) {
                    return;
                }
                synchronized (this) {
                    if (contextLostLocked(Role.CANDIDATE, term)) {
                        return;
                    }
                    if (reply.term > currentTerm) {
                        becomeFollowerLocked(reply.term);
                        return;
                    }
                    if (reply.voteGranted) {
                        if (votes.incrementAndGet() > peers.length / 2) {
                            becomeLeaderLocked();
                            startReplication(term);
                            replicationThread = Tasks.spawnLoop("raft-" + me + "-replication",
                                    () -> replicationTicker(term));
                        }
                    }
                }
            });
        }
    }

    private void electionTicker() {
        while (!killed()) {
            synchronized (this) {
                if (role != Role.LEADER && isElectionTimeoutLocked()) {
                    becomeCandidateLocked();
                    startElection(currentTerm);
                }
            }
            try {
                Tasks.sleep(50 + ThreadLocalRandom.current().nextInt(301));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    // ==================================================================
    // §4 日志复制（S2）
    // ==================================================================

    /** RPC handler：Raft.AppendEntries */
    public void AppendEntries(AppendEntriesArgs args, AppendEntriesReply reply) {
        synchronized (this) {
            reply.term = currentTerm;
            reply.success = false;
            if (args.term < currentTerm) {
                return;
            }
            if (args.term >= currentTerm) {
                becomeFollowerLocked(args.term);
                resetElectionTimerLocked();
            }
            // ① 我太短
            if (args.prevLogIndex >= log.size()) {
                reply.conflictTerm = INVALID_TERM;
                reply.conflictIndex = log.size();
                return;
            }
            // ② 这段已被快照裁掉
            if (args.prevLogIndex < log.snapLastIdx) {
                reply.conflictTerm = log.snapLastTerm;
                reply.conflictIndex = log.snapLastIdx;
                return;
            }
            // ③ term 冲突
            if (log.at(args.prevLogIndex).term != args.prevLogTerm) {
                reply.conflictTerm = log.at(args.prevLogIndex).term;
                reply.conflictIndex = log.firstFor(reply.conflictTerm);
                return;
            }
            log.appendFrom(args.prevLogIndex, args.entries);
            persistLocked();
            reply.success = true;
            int lastNew = args.prevLogIndex + args.entries.size();
            int newCommit = Math.min(args.leaderCommit, lastNew);
            if (newCommit > commitIndex) {
                commitIndex = newCommit;
                notifyAll();
            }
        }
    }

    boolean startReplication(int term) {
        synchronized (this) {
            if (contextLostLocked(Role.LEADER, term)) {
                return false;
            }
            for (int peer = 0; peer < peers.length; peer++) {
                if (peer == me) {
                    matchIndex[me] = log.size() - 1;
                    continue;
                }
                final int p = peer;
                int prevIdx = nextIndex[peer] - 1;
                if (prevIdx < log.snapLastIdx) {
                    // 对端太落后：发 InstallSnapshot
                    InstallSnapshotArgs snapArgs = new InstallSnapshotArgs();
                    snapArgs.term = currentTerm;
                    snapArgs.leaderId = me;
                    snapArgs.lastIncludedIndex = log.snapLastIdx;
                    snapArgs.lastIncludedTerm = log.snapLastTerm;
                    snapArgs.snapshot = log.snapshot;
                    Tasks.run(() -> installToPeer(p, term, snapArgs));
                    continue;
                }
                int prevTerm = prevIdx >= 1 ? log.at(prevIdx).term : INVALID_TERM;
                List<LogEntry> entries = log.tail(prevIdx + 1);
                AppendEntriesArgs args = new AppendEntriesArgs();
                args.term = currentTerm;
                args.leaderId = me;
                args.prevLogIndex = prevIdx;
                args.prevLogTerm = prevTerm;
                args.entries = entries;
                args.leaderCommit = commitIndex;
                Tasks.run(() -> replicateToPeer(p, term, args));
            }
            return true;
        }
    }

    private void replicateToPeer(int peer, int term, AppendEntriesArgs args) {
        AppendEntriesReply reply = new AppendEntriesReply();
        boolean ok = peers[peer].call("Raft.AppendEntries", args, reply);
        if (!ok) {
            return;
        }
        synchronized (this) {
            if (contextLostLocked(Role.LEADER, term)) {
                return;
            }
            if (reply.term > currentTerm) {
                becomeFollowerLocked(reply.term);
                return;
            }
            if (!reply.success) {
                int oldNext = nextIndex[peer];
                if (reply.conflictTerm == INVALID_TERM) {
                    nextIndex[peer] = reply.conflictIndex;
                } else {
                    int first = log.firstFor(reply.conflictTerm);
                    nextIndex[peer] = first != INVALID_INDEX ? first : reply.conflictIndex;
                }
                // 只能回退，不能前进（防止乱序旧回包把 nextIndex 推回去）
                if (nextIndex[peer] > oldNext) {
                    nextIndex[peer] = oldNext;
                }
            } else {
                matchIndex[peer] = args.prevLogIndex + args.entries.size();
                nextIndex[peer] = matchIndex[peer] + 1;
                advanceCommitmentLocked();
            }
        }
    }

    private void installToPeer(int peer, int term, InstallSnapshotArgs args) {
        InstallSnapshotReply reply = new InstallSnapshotReply();
        boolean ok = peers[peer].call("Raft.InstallSnapshot", args, reply);
        if (!ok) {
            return;
        }
        synchronized (this) {
            if (contextLostLocked(Role.LEADER, term)) {
                return;
            }
            if (reply.term > currentTerm) {
                becomeFollowerLocked(reply.term);
                return;
            }
            matchIndex[peer] = log.snapLastIdx;
            nextIndex[peer] = matchIndex[peer] + 1;
        }
    }

    /** 多数派都有的最大 index；只提交本任期条目。 */
    private void advanceCommitmentLocked() {
        int n = peers.length;
        int[] matched = new int[n];
        for (int i = 0; i < n; i++) {
            matched[i] = matchIndex[i];
        }
        java.util.Arrays.sort(matched);
        int majority = matched[(n - 1) / 2];
        if (majority > commitIndex && log.at(majority).term == currentTerm) {
            commitIndex = majority;
            notifyAll();
        }
    }

    private void replicationTicker(int term) {
        while (!killed()) {
            if (!startReplication(term)) {
                return;
            }
            try {
                Tasks.sleep(REPLICATE_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    // ==================================================================
    // §5 持久化（S3）
    // ==================================================================

    void persistLocked() {
        RaftLog.PersistState st = new RaftLog.PersistState();
        st.currentTerm = currentTerm;
        st.votedFor = votedFor;
        log.dumpTo(st);
        persister.save(LabGob.encode(st), log.snapshot);
    }

    void readPersist(byte[] data) {
        if (data == null || data.length == 0) {
            return;
        }
        RaftLog.PersistState st = LabGob.decode(data);
        currentTerm = st.currentTerm;
        votedFor = st.votedFor;
        log.loadFrom(st);
        log.snapshot = persister.readSnapshot();
        if (log.snapLastIdx > commitIndex) {
            commitIndex = log.snapLastIdx;
            lastApplied = log.snapLastIdx;
        }
    }

    // ==================================================================
    // §6 日志压缩 / 快照（S4）
    // ==================================================================

    public synchronized void snapshot(int index, byte[] snapshot) {
        if (index > commitIndex) {
            return;
        }
        if (index <= log.snapLastIdx) {
            return;
        }
        log.doSnapshot(index, snapshot);
        persistLocked();
    }

    /** RPC handler：Raft.InstallSnapshot */
    public void InstallSnapshot(InstallSnapshotArgs args, InstallSnapshotReply reply) {
        synchronized (this) {
            reply.term = currentTerm;
            if (args.term < currentTerm) {
                return;
            }
            if (args.term >= currentTerm) {
                becomeFollowerLocked(args.term);
            }
            if (log.snapLastIdx >= args.lastIncludedIndex) {
                return;
            }
            log.installSnapshot(args.lastIncludedIndex, args.lastIncludedTerm, args.snapshot);
            persistLocked();
            snapPending = true;
            notifyAll();
        }
    }

    // ==================================================================
    // §7 应用循环（S2/S4）
    // ==================================================================

    private void applicationTicker() {
        while (!killed()) {
            List<LogEntry> entries;
            boolean snap;
            int base;
            int snapIdx;
            int snapTerm;
            byte[] snapBytes;
            synchronized (this) {
                while (!snapPending && commitIndex <= lastApplied) {
                    try {
                        wait();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                snap = snapPending;
                base = lastApplied;
                snapIdx = log.snapLastIdx;
                snapTerm = log.snapLastTerm;
                snapBytes = log.snapshot;
                if (snap) {
                    entries = java.util.Collections.emptyList();
                } else {
                    int start = lastApplied + 1;
                    int end = Math.min(commitIndex, log.size() - 1);
                    if (start <= end) {
                        List<LogEntry> all = log.tail(start);
                        entries = new java.util.ArrayList<>(all.subList(0, end - start + 1));
                    } else {
                        entries = java.util.Collections.emptyList();
                    }
                }
            }
            // 锁外投递到应用层
            try {
                if (snap) {
                    applyCh.put(ApplyMsg.ofSnapshot(snapBytes, snapIdx, snapTerm));
                } else {
                    for (int i = 0; i < entries.size(); i++) {
                        applyCh.put(ApplyMsg.ofCommand(entries.get(i).command, base + 1 + i));
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            synchronized (this) {
                if (snap) {
                    lastApplied = snapIdx;
                    commitIndex = Math.max(commitIndex, lastApplied);
                    snapPending = false;
                } else {
                    lastApplied += entries.size();
                }
            }
        }
    }
}
