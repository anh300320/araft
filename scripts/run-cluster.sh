#!/usr/bin/env bash
# Start a local 3-node cluster from config/examples. Ctrl-C stops all nodes.
# Logs go to ./logs/node-<id>.log.
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p logs bin
go build -o bin/araft ./cmd/server

pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT INT TERM

for cfg in config/examples/node*.yaml; do
  name=$(basename "$cfg" .yaml)
  ./bin/araft -config "$cfg" > "logs/$name.log" 2>&1 &
  pids+=($!)
  echo "started $name (pid $!), logs: logs/$name.log"
done

wait
