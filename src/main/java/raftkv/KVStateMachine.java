package raftkv;

import java.util.concurrent.ConcurrentHashMap;

/**
 * The replicated state machine. Every node's RaftNode applies committed
 * log entries to its own instance of this class in the same order, which
 * is what makes the key-value data consistent across the cluster: it's
 * not replicated directly, it's derived deterministically from an
 * identical replicated log.
 */
public class KVStateMachine {

    private final ConcurrentHashMap<String, String> store = new ConcurrentHashMap<>();

    /**
     * Applies a committed command. Supported commands:
     *   SET <key> <value>
     *   DELETE <key>
     * GET is intentionally not applied here — reads are served directly
     * from the map by the leader (see RaftNode#handleClientCommand) since
     * a read-only command doesn't need to go through log replication.
     * That is a deliberate consistency trade-off: it makes reads fast but
     * means a read can be served by a leader that has not yet confirmed
     * it is still the leader for the current term (a stale-leader read).
     * A production system would guard this with a lease or a no-op
     * commit-and-confirm read; noted here rather than implemented, to
     * keep the read path simple for this project's scope.
     */
    public String apply(LogEntry entry) {
        String[] parts = entry.command().split(" ", 3);
        String op = parts[0];
        switch (op) {
            case "SET" -> {
                store.put(parts[1], parts[2]);
                return "OK";
            }
            case "DELETE" -> {
                store.remove(parts[1]);
                return "OK";
            }
            default -> {
                return "ERR unknown command: " + op;
            }
        }
    }

    public String get(String key) {
        String v = store.get(key);
        return v == null ? "(nil)" : v;
    }

    public int size() {
        return store.size();
    }
}
