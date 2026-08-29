package raftkv;

import java.io.Serializable;
import java.util.List;

/**
 * Single tagged message type used for every RPC in the cluster: leader
 * election, log replication, and client commands.
 *
 * Design trade-off: a real Raft implementation typically defines a
 * distinct class per RPC (RequestVoteRequest, AppendEntriesRequest, ...).
 * Collapsing them into one Serializable envelope with a `type` tag and a
 * superset of fields trades some type-safety for a much simpler transport
 * layer (one send/receive path instead of five), which is the right
 * trade for a project whose point is to make consensus and failover
 * behavior easy to trace end-to-end. In a production system the
 * per-RPC-type approach would be worth the extra boilerplate for
 * compile-time safety.
 */
public class RaftMessage implements Serializable {

    public enum Type {
        REQUEST_VOTE,
        REQUEST_VOTE_RESPONSE,
        APPEND_ENTRIES,
        APPEND_ENTRIES_RESPONSE,
        CLIENT_COMMAND,
        CLIENT_RESPONSE,
        // Debug/inspection only - not part of the core Raft protocol.
        // Lets the demo scripts verify a specific node's own state
        // machine and role directly, regardless of whether it is the
        // leader, to prove data actually replicated onto followers
        // rather than only checking what the leader reports.
        STATUS_QUERY,
        STATUS_RESPONSE,
    }

    public Type type;

    // --- RequestVote fields ---
    public int term;
    public String candidateId;
    public int lastLogIndex;
    public int lastLogTerm;
    public boolean voteGranted;

    // --- AppendEntries fields ---
    public String leaderId;
    public int prevLogIndex;
    public int prevLogTerm;
    public List<LogEntry> entries;
    public int leaderCommit;
    public boolean success;
    // Follower reports back how far its log actually extends, so the
    // leader can jump nextIndex down efficiently on a mismatch instead
    // of decrementing one entry at a time.
    public int conflictIndex;

    // --- Client command fields ---
    public String command;      // e.g. "SET key value" or "GET key"
    public String result;       // response payload
    public boolean ok;
    public String redirectLeaderId; // set when a follower rejects a client write

    public RaftMessage() {}

    public static RaftMessage requestVote(int term, String candidateId, int lastLogIndex, int lastLogTerm) {
        RaftMessage m = new RaftMessage();
        m.type = Type.REQUEST_VOTE;
        m.term = term;
        m.candidateId = candidateId;
        m.lastLogIndex = lastLogIndex;
        m.lastLogTerm = lastLogTerm;
        return m;
    }

    public static RaftMessage requestVoteResponse(int term, boolean voteGranted) {
        RaftMessage m = new RaftMessage();
        m.type = Type.REQUEST_VOTE_RESPONSE;
        m.term = term;
        m.voteGranted = voteGranted;
        return m;
    }

    public static RaftMessage appendEntries(int term, String leaderId, int prevLogIndex, int prevLogTerm,
                                             List<LogEntry> entries, int leaderCommit) {
        RaftMessage m = new RaftMessage();
        m.type = Type.APPEND_ENTRIES;
        m.term = term;
        m.leaderId = leaderId;
        m.prevLogIndex = prevLogIndex;
        m.prevLogTerm = prevLogTerm;
        m.entries = entries;
        m.leaderCommit = leaderCommit;
        return m;
    }

    public static RaftMessage appendEntriesResponse(int term, boolean success, int conflictIndex) {
        RaftMessage m = new RaftMessage();
        m.type = Type.APPEND_ENTRIES_RESPONSE;
        m.term = term;
        m.success = success;
        m.conflictIndex = conflictIndex;
        return m;
    }

    public static RaftMessage clientCommand(String command) {
        RaftMessage m = new RaftMessage();
        m.type = Type.CLIENT_COMMAND;
        m.command = command;
        return m;
    }

    public static RaftMessage clientResponse(boolean ok, String result, String redirectLeaderId) {
        RaftMessage m = new RaftMessage();
        m.type = Type.CLIENT_RESPONSE;
        m.ok = ok;
        m.result = result;
        m.redirectLeaderId = redirectLeaderId;
        return m;
    }

    public static RaftMessage statusQuery(String keyToInspect) {
        RaftMessage m = new RaftMessage();
        m.type = Type.STATUS_QUERY;
        m.command = keyToInspect; // optional key to read from local state machine
        return m;
    }

    public static RaftMessage statusResponse(String roleAndTerm, int logSize, int commitIndex, String localValue) {
        RaftMessage m = new RaftMessage();
        m.type = Type.STATUS_RESPONSE;
        m.result = roleAndTerm + " | logSize=" + logSize + " | commitIndex=" + commitIndex
                + (localValue != null ? " | localValue=" + localValue : "");
        return m;
    }
}
