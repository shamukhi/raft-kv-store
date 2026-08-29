package raftkv;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A single Raft node: leader election + log replication + a replicated
 * key-value state machine.
 *
 * Scope notes (read this before assuming feature parity with the Raft
 * paper): this implements the core consensus algorithm - leader election
 * with randomized timeouts, log replication with the consistency check
 * and conflict-index optimization, and commit-index advancement by
 * majority match. It does NOT implement: log compaction/snapshotting,
 * cluster membership changes, or persistent storage (state resets if a
 * node process restarts, which is fine for demonstrating failover of a
 * *running* node but would lose data on a real crash-and-restart). These
 * are the first three things worth naming if asked "what's missing from
 * a production Raft."
 *
 * All mutable consensus state is guarded by a single lock. This is the
 * same trade-off Raft's own paper makes in its reference description:
 * correctness of the state machine matters far more than fine-grained
 * concurrency here, since the actual network I/O (replication RPCs) is
 * done outside the lock.
 */
public class RaftNode {

    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    private static final int HEARTBEAT_INTERVAL_MS = 300;
    private static final int ELECTION_TIMEOUT_MIN_MS = 1500;
    private static final int ELECTION_TIMEOUT_MAX_MS = 3000;
    private static final int RPC_TIMEOUT_MS = 400;

    private final String nodeId;
    private final int port;
    private final List<PeerInfo> peers;
    private final RpcClient rpcClient = new RpcClient(RPC_TIMEOUT_MS);
    private final KVStateMachine stateMachine = new KVStateMachine();
    private final Random random = new Random();
    private final ReentrantLock lock = new ReentrantLock();

    // --- Persistent state (would be written to disk in a production system) ---
    private int currentTerm = 0;
    private String votedFor = null;
    private final List<LogEntry> log = new ArrayList<>();

    // --- Volatile state ---
    private volatile Role role = Role.FOLLOWER;
    private volatile String currentLeaderId = null;
    private int commitIndex = 0;
    private int lastApplied = 0;
    private long lastHeardFromLeaderOrGrantedVote = System.currentTimeMillis();
    private long currentElectionTimeoutMs = randomElectionTimeout();

    // --- Leader-only volatile state ---
    private final Map<String, Integer> nextIndex = new HashMap<>();
    private final Map<String, Integer> matchIndex = new HashMap<>();

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final AtomicInteger votesReceivedThisElection = new AtomicInteger(0);

    public RaftNode(String nodeId, int port, List<PeerInfo> peers) {
        this.nodeId = nodeId;
        this.port = port;
        this.peers = peers;
    }

    public String getNodeId() { return nodeId; }
    public Role getRole() { return role; }
    public String getCurrentLeaderId() { return currentLeaderId; }
    public int getCurrentTerm() { return currentTerm; }
    public int getLogSize() { return log.size(); }
    public int getCommitIndex() { return commitIndex; }

    private long randomElectionTimeout() {
        return ELECTION_TIMEOUT_MIN_MS + random.nextInt(ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS);
    }

    private void log(String msg) {
        System.out.println("[" + Instant.now() + "] [" + nodeId + "] [term=" + currentTerm + "] [" + role + "] " + msg);
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::electionTimeoutTick, 100, 50, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(this::heartbeatTick, 100, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);
        log("started on port " + port + " with " + peers.size() + " peers");
    }

    public void shutdown() {
        scheduler.shutdownNow();
    }

    // ── Election timeout / heartbeat ticks ─────────────────────────────

    private void electionTimeoutTick() {
        lock.lock();
        try {
            if (role == Role.LEADER) return;
            long elapsed = System.currentTimeMillis() - lastHeardFromLeaderOrGrantedVote;
            if (elapsed > currentElectionTimeoutMs) {
                startElection();
            }
        } finally {
            lock.unlock();
        }
    }

    private void heartbeatTick() {
        if (role != Role.LEADER) return;
        for (PeerInfo peer : peers) {
            new Thread(() -> replicateToPeer(peer)).start();
        }
    }

    // ── Leader election ─────────────────────────────────────────────────

    private void startElection() {
        currentTerm++;
        role = Role.CANDIDATE;
        votedFor = nodeId;
        lastHeardFromLeaderOrGrantedVote = System.currentTimeMillis();
        currentElectionTimeoutMs = randomElectionTimeout();
        votesReceivedThisElection.set(1); // vote for self
        int electionTerm = currentTerm;

        log("starting election");

        int lastLogIndex = log.size();
        int lastLogTerm = lastLogIndex == 0 ? 0 : log.get(lastLogIndex - 1).term();

        for (PeerInfo peer : peers) {
            new Thread(() -> {
                try {
                    RaftMessage req = RaftMessage.requestVote(electionTerm, nodeId, lastLogIndex, lastLogTerm);
                    RaftMessage resp = rpcClient.send(peer.host(), peer.port(), req);
                    handleVoteResponse(resp, electionTerm);
                } catch (Exception e) {
                    // peer unreachable - no vote, election proceeds without it
                }
            }).start();
        }
    }

    private void handleVoteResponse(RaftMessage resp, int electionTerm) {
        lock.lock();
        try {
            if (resp.term > currentTerm) {
                becomeFollower(resp.term);
                return;
            }
            if (role != Role.CANDIDATE || currentTerm != electionTerm) return; // stale response
            if (resp.voteGranted) {
                int votes = votesReceivedThisElection.incrementAndGet();
                int majority = (peers.size() + 1) / 2 + 1;
                if (votes >= majority && role == Role.CANDIDATE) {
                    becomeLeader();
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private void becomeLeader() {
        role = Role.LEADER;
        currentLeaderId = nodeId;
        log("*** ELECTED LEADER *** for term " + currentTerm);
        for (PeerInfo peer : peers) {
            nextIndex.put(peer.id(), log.size() + 1);
            matchIndex.put(peer.id(), 0);
        }
        // Assert authority immediately rather than waiting for the next
        // scheduled heartbeat tick.
        for (PeerInfo peer : peers) {
            new Thread(() -> replicateToPeer(peer)).start();
        }
    }

    private void becomeFollower(int newTerm) {
        currentTerm = newTerm;
        role = Role.FOLLOWER;
        votedFor = null;
        lastHeardFromLeaderOrGrantedVote = System.currentTimeMillis();
    }

    // ── Incoming RPC dispatch ───────────────────────────────────────────

    public RaftMessage handle(RaftMessage msg) {
        switch (msg.type) {
            case REQUEST_VOTE:
                return handleRequestVote(msg);
            case APPEND_ENTRIES:
                return handleAppendEntries(msg);
            case CLIENT_COMMAND:
                return handleClientCommand(msg);
            case STATUS_QUERY:
                return handleStatusQuery(msg);
            default:
                throw new IllegalArgumentException("Unexpected message type at handle(): " + msg.type);
        }
    }

    private RaftMessage handleRequestVote(RaftMessage msg) {
        lock.lock();
        try {
            if (msg.term > currentTerm) {
                becomeFollower(msg.term);
            }
            if (msg.term < currentTerm) {
                return RaftMessage.requestVoteResponse(currentTerm, false);
            }

            int lastLogIndex = log.size();
            int lastLogTerm = lastLogIndex == 0 ? 0 : log.get(lastLogIndex - 1).term();
            boolean candidateLogIsUpToDate =
                    msg.lastLogTerm > lastLogTerm ||
                    (msg.lastLogTerm == lastLogTerm && msg.lastLogIndex >= lastLogIndex);

            boolean canVote = (votedFor == null || votedFor.equals(msg.candidateId));

            if (canVote && candidateLogIsUpToDate) {
                votedFor = msg.candidateId;
                lastHeardFromLeaderOrGrantedVote = System.currentTimeMillis();
                log("voted for " + msg.candidateId + " in term " + currentTerm);
                return RaftMessage.requestVoteResponse(currentTerm, true);
            }
            return RaftMessage.requestVoteResponse(currentTerm, false);
        } finally {
            lock.unlock();
        }
    }

    private RaftMessage handleAppendEntries(RaftMessage msg) {
        lock.lock();
        try {
            if (msg.term < currentTerm) {
                return RaftMessage.appendEntriesResponse(currentTerm, false, log.size() + 1);
            }
            if (msg.term > currentTerm || role != Role.FOLLOWER) {
                becomeFollower(msg.term);
            }
            lastHeardFromLeaderOrGrantedVote = System.currentTimeMillis();
            currentLeaderId = msg.leaderId;

            // Consistency check: do we have an entry at prevLogIndex with
            // a matching term?
            if (msg.prevLogIndex > 0) {
                if (log.size() < msg.prevLogIndex) {
                    // our log is shorter than the leader expects
                    return RaftMessage.appendEntriesResponse(currentTerm, false, log.size() + 1);
                }
                int ourTermAtPrev = log.get(msg.prevLogIndex - 1).term();
                if (ourTermAtPrev != msg.prevLogTerm) {
                    // find the first index of the conflicting term so the
                    // leader can skip back past the whole bad term in one jump
                    int conflictTerm = ourTermAtPrev;
                    int idx = msg.prevLogIndex;
                    while (idx > 1 && log.get(idx - 2).term() == conflictTerm) idx--;
                    return RaftMessage.appendEntriesResponse(currentTerm, false, idx);
                }
            }

            // Append new entries, truncating any conflicting suffix first.
            if (msg.entries != null && !msg.entries.isEmpty()) {
                int insertAt = msg.prevLogIndex; // 0-based position in list
                for (int i = 0; i < msg.entries.size(); i++) {
                    int pos = insertAt + i;
                    LogEntry newEntry = msg.entries.get(i);
                    if (pos < log.size()) {
                        if (log.get(pos).term() != newEntry.term()) {
                            // conflict: truncate from here onward, then append
                            while (log.size() > pos) log.remove(log.size() - 1);
                            log.add(newEntry);
                        }
                        // else: identical entry already present, skip
                    } else {
                        log.add(newEntry);
                    }
                }
            }

            if (msg.leaderCommit > commitIndex) {
                commitIndex = Math.min(msg.leaderCommit, log.size());
                applyCommittedEntries();
            }

            return RaftMessage.appendEntriesResponse(currentTerm, true, -1);
        } finally {
            lock.unlock();
        }
    }

    private RaftMessage handleStatusQuery(RaftMessage msg) {
        String localValue = null;
        if (msg.command != null && !msg.command.isBlank()) {
            localValue = stateMachine.get(msg.command.trim());
        }
        return RaftMessage.statusResponse(role + "(term=" + currentTerm + ")", log.size(), commitIndex, localValue);
    }

    // ── Client commands ─────────────────────────────────────────────────

    private RaftMessage handleClientCommand(RaftMessage msg) {
        lock.lock();
        try {
            if (role != Role.LEADER) {
                return RaftMessage.clientResponse(false, "NOT_LEADER", currentLeaderId);
            }

            String[] parts = msg.command.trim().split(" ", 2);
            if (parts[0].equalsIgnoreCase("GET")) {
                String key = parts.length > 1 ? parts[1].trim() : "";
                return RaftMessage.clientResponse(true, stateMachine.get(key), null);
            }

            // Write command: append to local log first.
            int newIndex = log.size() + 1;
            LogEntry entry = new LogEntry(currentTerm, newIndex, msg.command.trim());
            log.add(entry);
            log("appended entry " + newIndex + ": " + msg.command.trim());
        } finally {
            lock.unlock();
        }

        // Replicate outside the lock (network I/O), then wait for majority.
        boolean committed = replicateAndWaitForMajority();
        if (!committed) {
            return RaftMessage.clientResponse(false, "REPLICATION_TIMEOUT_OR_LOST_LEADERSHIP", currentLeaderId);
        }
        return RaftMessage.clientResponse(true, "OK", null);
    }

    private boolean replicateAndWaitForMajority() {
        int targetIndex;
        lock.lock();
        try {
            targetIndex = log.size();
        } finally {
            lock.unlock();
        }

        long deadline = System.currentTimeMillis() + 2000;
        while (System.currentTimeMillis() < deadline) {
            for (PeerInfo peer : peers) {
                replicateToPeer(peer);
            }
            lock.lock();
            try {
                if (role != Role.LEADER) return false; // lost leadership mid-replication
                int acked = 1; // self
                for (PeerInfo peer : peers) {
                    if (matchIndex.getOrDefault(peer.id(), 0) >= targetIndex) acked++;
                }
                int majority = (peers.size() + 1) / 2 + 1;
                if (acked >= majority) {
                    if (targetIndex > commitIndex && log.get(targetIndex - 1).term() == currentTerm) {
                        commitIndex = targetIndex;
                        applyCommittedEntries();
                    }
                    return true;
                }
            } finally {
                lock.unlock();
            }
            try { Thread.sleep(30); } catch (InterruptedException ignored) {}
        }
        return false;
    }

    /**
     * Sends AppendEntries to one peer: a heartbeat if there is nothing
     * new to replicate, or the peer's missing suffix of the log
     * otherwise. Called both on the periodic heartbeat tick and eagerly
     * after a new client write.
     */
    private void replicateToPeer(PeerInfo peer) {
        int term;
        int prevLogIndex;
        int prevLogTerm;
        List<LogEntry> entriesToSend;
        int leaderCommitSnapshot;

        lock.lock();
        try {
            if (role != Role.LEADER) return;
            term = currentTerm;
            int next = nextIndex.getOrDefault(peer.id(), log.size() + 1);
            prevLogIndex = next - 1;
            prevLogTerm = prevLogIndex == 0 ? 0 : log.get(prevLogIndex - 1).term();
            entriesToSend = prevLogIndex < log.size()
                    ? new ArrayList<>(log.subList(prevLogIndex, log.size()))
                    : new ArrayList<>();
            leaderCommitSnapshot = commitIndex;
        } finally {
            lock.unlock();
        }

        try {
            RaftMessage req = RaftMessage.appendEntries(term, nodeId, prevLogIndex, prevLogTerm, entriesToSend, leaderCommitSnapshot);
            RaftMessage resp = rpcClient.send(peer.host(), peer.port(), req);

            lock.lock();
            try {
                if (resp.term > currentTerm) {
                    becomeFollower(resp.term);
                    return;
                }
                if (role != Role.LEADER || term != currentTerm) return; // stale

                if (resp.success) {
                    int newMatch = prevLogIndex + entriesToSend.size();
                    matchIndex.put(peer.id(), newMatch);
                    nextIndex.put(peer.id(), newMatch + 1);
                } else {
                    // back off nextIndex using the follower's conflict hint
                    int backoff = Math.max(1, resp.conflictIndex);
                    nextIndex.put(peer.id(), backoff);
                }
            } finally {
                lock.unlock();
            }
        } catch (Exception e) {
            // peer unreachable (down, or mid-restart) - next tick retries.
        }
    }

    private void applyCommittedEntries() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            LogEntry entry = log.get(lastApplied - 1);
            String result = stateMachine.apply(entry);
            log("applied entry " + lastApplied + " -> " + result);
        }
    }

    public KVStateMachine getStateMachine() {
        return stateMachine;
    }
}
