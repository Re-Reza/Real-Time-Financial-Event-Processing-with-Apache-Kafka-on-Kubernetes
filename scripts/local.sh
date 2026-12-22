#!/usr/bin/env bash
# Test-only, non-container run using an existing, dedicated PostgreSQL database.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/local-env.sh
: "${KAFKA_HOME:?Set absolute KAFKA_HOME}"
mkdir -p .lab
cleanup() {
  # Drain apps before brokers. Only wait on these PIDs (tee reads the log pipe).
  local f pid kind
  for kind in producer analytics fraud kafka; do
    local pids=()
    for f in .lab/"$kind"*.pid; do
      [[ -e "$f" ]] || continue
      pid=$(cat "$f")
      kill "$pid" 2>/dev/null || true
      pids+=("$pid")
      rm -f "$f"
    done
    for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  done
}
if compgen -G '.lab/*.pid' >/dev/null; then echo 'Check previous .lab PID files before starting'; exit 1; fi
trap cleanup EXIT
for i in 0 1 2; do
  scripts/local-broker.sh "$i" >.lab/kafka-$i.log 2>&1 & echo $! >.lab/kafka-$i.pid
done
for i in {1..60}; do if (echo >/dev/tcp/127.0.0.1/19092) 2>/dev/null; then break; fi; sleep 1; done
node src/init.js
function launch_app() {
  local name=$1 port=$2
  shift 2
  INSTANCE=$name PORT=$port node "$@" >".lab/$name.log" 2>&1 & echo $! >".lab/$name.pid"
}
launch_app producer 3000 src/producer.js
launch_app fraud 3003 src/consumer.js fraud
launch_app analytics1 3001 src/consumer.js analytics
launch_app analytics2 3002 src/consumer.js analytics
for port in 3000 3001 3002 3003; do
  curl -fsS --retry 100 --retry-all-errors --retry-connrefused --retry-delay 1 "http://127.0.0.1:$port/ready"
done
echo
MODE=local source scripts/experiments.sh "${1:-all}"
