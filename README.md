# Distributed Key-Value Store with Raft Consensus

A 5-node distributed key-value store implementing the core Raft
consensus algorithm in plain Java — leader election, log replication,
and crash-fault-tolerant failover — with zero third-party dependencies.

## Why this exists

A key-value store on one machine is not interesting. The interesting
problem is: if you run 5 copies of it and one crashes at an arbitrary
moment, how do the other 4 agree on what the data was, elect a new
coordinator, and keep serving writes — without ever disagreeing with
each other about a committed value? That's what Raft solves, and this
project is a working, from-scratch implementation of it, not a wrapper
around an existing consensus library.

## Architecture

```
        ┌────────┐   ┌────────┐   ┌────────┐   ┌────────┐   ┌────────┐
        │ node1  │◄─►│ node2  │◄─►│ node3  │◄─►│ node4  │◄─►│ node5  │
        │ :9001  │   │ :9002  │   │ :9003  │   │ :9004  │   │ :9005  │
        └────────┘   └────────┘   └────────┘   └────────┘   └────────┘
             ▲             ▲            ▲            ▲            ▲
             └─────────────┴────────────┴────────────┴────────────┘
                      every node talks to every other node
                       via plain TCP sockets (RaftMessage)

                              ▲
                              │  client connects to any known node
                        ┌───────────┐
                        │  Client   │  writes go to whichever node
                        │  (CLI)    │  is currently the leader;
                        └───────────┘  followers redirect
```

Each node runs three concurrent responsibilities in one JVM process:
- **RpcServer** — accepts incoming TCP connections from peers and clients
- **RaftNode** — the consensus state machine: role (follower/candidate/
  leader), term, log, commit index, election timer, heartbeat sender
- **KVStateMachine** — the actual key-value data, mutated only by
  applying committed log entries in order

## Design decisions and trade-offs

### One tagged message class instead of one class per RPC type

Real Raft implementations typically define distinct types for
RequestVote, AppendEntries, and their responses. This project collapses
all of them (plus client commands and a debug status query) into a
single `RaftMessage` with a `type` tag and a superset of fields. That
trades compile-time type safety for a single, easy-to-trace send/receive
path — worth it for a project whose goal is to make consensus behavior
inspectable end to end. A production system would likely split these
back out.

### Sockets + `ObjectOutputStream`, no RPC framework

No gRPC, no Netty, no external serialization library — every RPC is a
plain `Socket` with Java's built-in object serialization. This keeps the
project dependency-free (buildable with nothing but `javac`), and keeps
the actual network behavior — connect, timeout, read, write — fully
visible rather than hidden inside a framework.

### RPC timeouts are what make failover possible

Every peer RPC (`RpcClient`) has a hard connect+read timeout (400ms).
Without this, a leader trying to replicate to a dead follower would
block forever on that socket call, stalling the whole replication loop.
The timeout is what lets the leader skip a dead peer and keep making
progress with the followers that are still alive — this is the actual
mechanism behind "fault-tolerant," not just a label.

### Single lock guarding consensus state

All mutations to `currentTerm`, `role`, the log, and the commit index go
through one `ReentrantLock`. Network I/O (the actual RPC calls) happens
*outside* the lock — state is read into local variables, the lock is
released, the RPC is sent, and the lock is re-acquired only to apply the
result. This avoids holding the lock across a network round trip (which
would let one slow peer stall every other operation) while still keeping
the state transitions themselves atomic and easy to reason about.

### What's deliberately NOT implemented

Worth naming explicitly, since these are the first questions a real
system-design conversation about this project would raise:

- **No persistence.** `currentTerm`, `votedFor`, and the log live in
  memory only. Killing a node's *process* (simulating a crash) and
  having the cluster recover is fully supported and is what the failover
  demo proves. Restarting that same node afterward would not recover its
  prior state — a real implementation persists these to disk before
  responding to any RPC.
- **No log compaction / snapshotting.** The log grows unbounded. Fine
  for a demo; a real deployment needs periodic snapshots.
- **No cluster membership changes.** The 5 nodes are fixed at startup.
  Adding/removing nodes safely needs Raft's joint-consensus protocol,
  which isn't implemented here.
- **Leader reads are not linearizable.** A `GET` is served directly from
  the leader's local state without confirming it's still the leader for
  the current term (no lease, no read-index). Documented in
  `KVStateMachine.apply()`'s Javadoc rather than fixed, to keep the read
  path simple for this project's scope.

## Results (measured, not estimated)

All of the following were produced by running the scripts in this repo,
not simulated or hand-written.

**Leader election** (5-node cluster, cold start):
```
[node1] [term=1] [CANDIDATE] starting election
[node3] [term=1] [CANDIDATE] starting election
[node4] [term=1] [CANDIDATE] starting election
[node4] [term=1] [LEADER] *** ELECTED LEADER *** for term 1
```
Three nodes started elections concurrently in the same term (a normal
split-vote scenario in Raft) — exactly one emerged as leader, and every
other node recognized it and stepped down to follower.

**Replication, verified independently per node** — after writing
`SET foo hello` through the leader, querying all 5 nodes directly
(bypassing the leader, via a debug inspection RPC) confirms every node
independently agrees:
```
node1: FOLLOWER(term=1) | logSize=2 | commitIndex=2 | localValue=hello
node2: LEADER(term=1)   | logSize=2 | commitIndex=2 | localValue=hello
node3: FOLLOWER(term=1) | logSize=2 | commitIndex=2 | localValue=hello
node4: FOLLOWER(term=1) | logSize=2 | commitIndex=2 | localValue=hello
node5: FOLLOWER(term=1) | logSize=2 | commitIndex=2 | localValue=hello
```

**Failover with zero data loss** — wrote `critical_data=must_survive`
through the leader, then `kill -9`'d that leader process:
```
=== Initial leader: node5 ===
=== Writing critical_data=must_survive to the leader === -> OK
=== Killing leader node5 (SIGKILL) ===
=== New leader: node2 (old leader node5 is dead) ===
=== Reading critical_data from new leader === -> must_survive
=== Submitting a new write after failover === -> OK
RESULT: PASS - new leader elected, zero data loss, writes continued after failover.
```
Repeated runs elect different nodes as leader each time (randomized
election timeouts), and the result is consistent: no data loss, cluster
resumes accepting writes.

Reproduce this yourself:
```bash
bash scripts/demo_election_and_replication.sh
bash scripts/demo_failover.sh
```
Both scripts exit non-zero if an assertion fails, so they double as
integration tests (and run in CI on every push).

## Running it

Requires only a JDK (21+ used here; should work on 17+ since the only
modern-Java feature used is `record`).

```bash
# Build
bash scripts/build.sh

# Start a 5-node cluster (ports 9001-9005) in the background
bash scripts/run_cluster.sh

# Watch a node's log live
tail -f logs/node1.log

# Connect a client to any node - it will find the leader automatically
java -cp bin raftkv.Client node1:localhost:9001 node2:localhost:9002 node3:localhost:9003 node4:localhost:9004 node5:localhost:9005
> SET mykey myvalue
> GET mykey
> QUIT

# Inspect a specific node's local state directly (bypasses leader routing)
java -cp bin raftkv.Inspect localhost 9002 mykey

# Stop the cluster
bash scripts/stop_cluster.sh
```

## Tests

```bash
javac -d bin -cp bin src/test/java/raftkv/KVStateMachineTest.java
java -cp bin raftkv.KVStateMachineTest
```
Plus the two integration scripts above, which assert on cluster-wide
behavior (election, replication, failover) that a unit test can't
exercise on its own.

## What I'd add next

- Persistent storage of term/votedFor/log (write-ahead to disk before
  responding to RPCs) so a restarted node recovers correctly
- Log snapshotting to bound memory growth
- A read-index or leader-lease mechanism for linearizable reads
- Cluster membership changes (joint consensus)
- Replace hand-rolled serialization with a versioned wire format, so
  nodes running different code versions can interoperate during a
  rolling upgrade

## Tech stack

Java 21 (plain JDK — `java.net.Socket`, `java.io.ObjectOutputStream`,
`java.util.concurrent`), no external dependencies, no build tool beyond
`javac`. GitHub Actions for CI.
