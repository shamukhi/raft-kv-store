#!/bin/bash
if [ -f /tmp/raftkv.pids ]; then
  while read -r pid; do
    kill -9 "$pid" 2>/dev/null
  done < /tmp/raftkv.pids
  rm -f /tmp/raftkv.pids
  echo "Cluster stopped."
else
  echo "No running cluster found (/tmp/raftkv.pids missing)."
fi
