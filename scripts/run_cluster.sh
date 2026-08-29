#!/bin/bash
# Starts a 5-node Raft cluster in the background (ports 9001-9005),
# writing each node's log to logs/nodeN.log and PIDs to /tmp/raftkv.pids
# so stop_cluster.sh can clean them up.
set -e
cd "$(dirname "$0")/.."
mkdir -p logs
rm -f /tmp/raftkv.pids

start_node() {
  local id=$1 port=$2; shift 2
  java -cp bin raftkv.Main "$id" "$port" "$@" > "logs/${id}.log" 2>&1 &
  echo $! >> /tmp/raftkv.pids
}

start_node node1 9001 node2:localhost:9002 node3:localhost:9003 node4:localhost:9004 node5:localhost:9005
start_node node2 9002 node1:localhost:9001 node3:localhost:9003 node4:localhost:9004 node5:localhost:9005
start_node node3 9003 node1:localhost:9001 node2:localhost:9002 node4:localhost:9004 node5:localhost:9005
start_node node4 9004 node1:localhost:9001 node2:localhost:9002 node3:localhost:9003 node5:localhost:9005
start_node node5 9005 node1:localhost:9001 node2:localhost:9002 node3:localhost:9003 node4:localhost:9004

echo "5-node cluster started on ports 9001-9005. PIDs saved to /tmp/raftkv.pids."
echo "Logs: logs/node1.log ... logs/node5.log"
echo "Stop with: scripts/stop_cluster.sh"
