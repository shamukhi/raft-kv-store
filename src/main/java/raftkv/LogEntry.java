package raftkv;

import java.io.Serializable;

/**
 * A single replicated log entry. `term` is the term in which the leader
 * that created this entry was elected — this is what lets followers
 * detect and discard entries from a stale/deposed leader during
 * AppendEntries consistency checks.
 */
public record LogEntry(int term, int index, String command) implements Serializable {
}
