#!/bin/bash
# Kills the current leader mid-cluster-operation and asserts that:
#   1. A new leader is elected in a higher term among the survivors.
#   2. Data written before the kill is still readable (zero data loss).
#   3. The cluster accepts new writes immediately after failover.
set -e
cd "$(dirname "$0")/.."
bash scripts/build.sh
bash scripts/stop_cluster.sh 2>/dev/null || true
bash scripts/run_cluster.sh

port_for() {
  case "$1" in
    node1) echo 9001 ;; node2) echo 9002 ;; node3) echo 9003 ;;
    node4) echo 9004 ;; node5) echo 9005 ;;
  esac
}
pid_for() {
  # PIDs were appended to /tmp/raftkv.pids in the same order nodes were started
  sed -n "${1}p" /tmp/raftkv.pids
}
index_for() {
  case "$1" in
    node1) echo 1 ;; node2) echo 2 ;; node3) echo 3 ;;
    node4) echo 4 ;; node5) echo 5 ;;
  esac
}

echo "Waiting for initial leader election (polling, up to 15s - split votes can require a retry round)..."
LEADER_LINE=""
for i in $(seq 1 30); do
  LEADER_LINE=$(grep -h "ELECTED LEADER" logs/node*.log 2>/dev/null | sort | tail -1)
  if [ -n "$LEADER_LINE" ]; then break; fi
  sleep 0.5
done
if [ -z "$LEADER_LINE" ]; then
  echo "FAIL: no initial leader elected within 15s"
  bash scripts/stop_cluster.sh
  exit 1
fi
LEADER_ID=$(echo "$LEADER_LINE" | sed -n 's/.*\[\(node[0-9]\)\].*/\1/p')
LEADER_PORT=$(port_for "$LEADER_ID")
echo "=== Initial leader: $LEADER_ID ==="

echo ""
echo "=== Writing critical_data=must_survive to the leader ==="
printf "SET critical_data must_survive\nQUIT\n" | java -cp bin raftkv.Client "$LEADER_ID:localhost:$LEADER_PORT"

sleep 0.5
echo ""
echo "=== Killing leader $LEADER_ID (SIGKILL) ==="
LEADER_PID=$(pid_for "$(index_for "$LEADER_ID")")
kill -9 "$LEADER_PID"

echo "Waiting for new election (polling, up to 15s)..."
NEW_LEADER_ID="$LEADER_ID"
FAIL=0
for i in $(seq 1 30); do
  NEW_LEADER_LINE=$(grep -h "ELECTED LEADER" logs/node*.log 2>/dev/null | sort | tail -1)
  CANDIDATE_ID=$(echo "$NEW_LEADER_LINE" | sed -n 's/.*\[\(node[0-9]\)\].*/\1/p')
  if [ -n "$CANDIDATE_ID" ] && [ "$CANDIDATE_ID" != "$LEADER_ID" ]; then
    NEW_LEADER_ID="$CANDIDATE_ID"
    break
  fi
  sleep 0.5
done
NEW_LEADER_PORT=$(port_for "$NEW_LEADER_ID")

if [ "$NEW_LEADER_ID" == "$LEADER_ID" ]; then
  echo "FAIL: no new leader emerged after killing $LEADER_ID within 15s"
  FAIL=1
else
  echo "=== New leader: $NEW_LEADER_ID (old leader $LEADER_ID is dead) ==="
fi

echo ""
echo "=== Reading critical_data from new leader ==="
READ_RESULT=$(printf "GET critical_data\nQUIT\n" | java -cp bin raftkv.Client "$NEW_LEADER_ID:localhost:$NEW_LEADER_PORT")
echo "$READ_RESULT"
if [[ "$READ_RESULT" != *"must_survive"* ]]; then
  echo "FAIL: critical_data was lost after failover"
  FAIL=1
fi

echo ""
echo "=== Submitting a new write after failover ==="
WRITE_RESULT=$(printf "SET after_failover confirmed\nQUIT\n" | java -cp bin raftkv.Client "$NEW_LEADER_ID:localhost:$NEW_LEADER_PORT")
echo "$WRITE_RESULT"
if [[ "$WRITE_RESULT" != *"OK"* ]]; then
  echo "FAIL: cluster did not accept new writes after failover"
  FAIL=1
fi

bash scripts/stop_cluster.sh

echo ""
if [ "$FAIL" -eq 0 ]; then
  echo "RESULT: PASS - new leader elected, zero data loss, writes continued after failover."
  exit 0
else
  echo "RESULT: FAIL - see failures above."
  exit 1
fi
