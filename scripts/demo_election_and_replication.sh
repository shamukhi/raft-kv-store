#!/bin/bash
# Demonstrates leader election and log replication, then asserts that
# every one of the 5 nodes independently reports the same committed
# value for a key written through the leader - proving the data is
# genuinely replicated, not just claimed by the leader.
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

echo "Waiting for leader election (polling, up to 15s - split votes can require a retry round)..."
LEADER_LINE=""
for i in $(seq 1 30); do
  LEADER_LINE=$(grep -h "ELECTED LEADER" logs/node*.log 2>/dev/null | sort | tail -1)
  if [ -n "$LEADER_LINE" ]; then break; fi
  sleep 0.5
done
if [ -z "$LEADER_LINE" ]; then
  echo "FAIL: no leader elected within 15s"
  bash scripts/stop_cluster.sh
  exit 1
fi
LEADER_ID=$(echo "$LEADER_LINE" | sed -n 's/.*\[\(node[0-9]\)\].*/\1/p')
LEADER_PORT=$(port_for "$LEADER_ID")
echo "=== Leader elected: $LEADER_ID ==="
echo "$LEADER_LINE"

echo ""
echo "=== Submitting writes to the leader ==="
printf "SET foo hello\nSET bar world\nQUIT\n" | java -cp bin raftkv.Client "$LEADER_ID:localhost:$LEADER_PORT"

sleep 1
echo ""
echo "=== Verifying all 5 nodes independently agree on the value ==="
FAIL=0
for n in node1 node2 node3 node4 node5; do
  p=$(port_for "$n")
  result=$(java -cp bin raftkv.Inspect localhost "$p" foo)
  echo "$n: $result"
  if [[ "$result" != *"localValue=hello"* ]]; then
    FAIL=1
  fi
done

bash scripts/stop_cluster.sh

echo ""
if [ "$FAIL" -eq 0 ]; then
  echo "RESULT: PASS - all 5 nodes agree on replicated state."
  exit 0
else
  echo "RESULT: FAIL - at least one node disagreed on replicated state."
  exit 1
fi
