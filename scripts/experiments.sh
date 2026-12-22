#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mode=${MODE:-k8s}
ns=finance
case "$mode" in local|k8s) ;; *) exit 2;; esac
which_test=${1:-all}
case "$which_test" in all|1|2|3|4|5|6|bonus) ;; *) echo 'Usage: experiments.sh [1|2|3|4|5|6|bonus|all]'; exit 2;; esac
stamp="$(date -u +%Y%m%d%H%M%S)-$RANDOM"
mkdir -p evidence
exec > >(tee "evidence/$mode-$stamp.log") 2>&1
echo "START mode=$mode run=$stamp"
if [[ $mode == k8s ]]; then
  [[ $(kubectl config current-context) == "${PROFILE:-finance}" ]] || { echo 'Wrong Minikube context'; exit 2; }
  k=(kubectl -n "$ns")
  "${k[@]}" get pods,svc,pvc
  pod=$("${k[@]}" get pods -l app=producer -o jsonpath='{.items[0].metadata.name}')
fi
function probe() {
  local cmd=$1
  shift
  if [[ $mode == local ]]; then node scripts/check.js "$cmd" "$run" "$@"
  else "${k[@]}" exec "$pod" -- node scripts/check.js "$cmd" "$run" "$@"; fi
}
function stop_local(){
  local pid
  pid=$(cat ".lab/$1.pid")
  kill "-$2" "$pid"
  for i in {1..70}; do
    if ! kill -0 "$pid" 2>/dev/null; then rm -f ".lab/$1.pid"; return; fi
    sleep 0.5
  done
  echo "Timed out stopping $1"; return 1
}
function workers(){
  echo "analytics replicas -> $1"
  if [[ $mode == k8s ]]; then
    "${k[@]}" scale deployment/analytics --replicas="$1"
    "${k[@]}" rollout status deployment/analytics --timeout=180s
    "${k[@]}" get pods -l app=analytics
  else
    for i in 1 2; do
      if ((i>$1)) && [[ -f .lab/analytics$i.pid ]]; then
        stop_local "analytics$i" "${2:-TERM}"
      elif ((i<=$1)) && [[ ! -f .lab/analytics$i.pid ]]; then
        INSTANCE=analytics$i PORT=$((3000+i)) node src/consumer.js analytics >>".lab/analytics$i.log" 2>&1 &
        echo $! >".lab/analytics$i.pid"
      fi
    done
  fi
}
function brokers(){
  echo "kafka replicas -> $1"
  if [[ $mode == k8s ]]; then
    "${k[@]}" scale statefulset/kafka --replicas="$1"
    if [[ $1 == 2 ]]; then
      "${k[@]}" wait --for=delete pod/kafka-2 --timeout=150s
    else
      "${k[@]}" rollout status statefulset/kafka --timeout=210s
    fi
    "${k[@]}" get pods -l app=kafka
  elif [[ $1 == 2 ]]; then
    stop_local kafka-2 KILL
  elif [[ ! -f .lab/kafka-2.pid ]]; then
    scripts/local-broker.sh 2 >>.lab/kafka-2.log 2>&1 & echo $! >.lab/kafka-2.pid
  fi
}
workload='' restore=''
function restore_on_exit(){
  set +e
  if [[ $restore == broker ]]; then brokers 3; fi
  if [[ $restore == worker ]]; then workers 2; fi
  if [[ -n $workload ]]; then probe stop; wait "$workload"; fi
}
if [[ $mode == local ]]; then trap "restore_on_exit; cleanup" EXIT; else trap restore_on_exit EXIT; fi
function start_load(){
  probe load & workload=$!
  probe progress before
}
function stop_load(){
  probe stop
  wait "$workload"
  workload=''
  probe verify-load
  if [[ $mode == local ]]; then
    cp "/tmp/iust-$run.jsonl" "evidence/$mode-$run.jsonl"
  else
    "${k[@]}" exec "$pod" -- cat "/tmp/iust-$run.jsonl" >"evidence/$mode-$run.jsonl"
  fi
}
for experiment in 1 2 3 4 5 6 bonus; do
  [[ $which_test == all || $which_test == "$experiment" ]] || continue
  run="r$stamp-$experiment"
  echo "BEGIN $experiment $run"
  case $experiment in
    1) probe parallel ;;
    2)
      probe group 2
      start_load
      restore=worker
      workers 1 KILL
      probe group 1
      probe progress one-worker
      workers 2
      probe group 2
      restore=''
      probe progress recovered
      stop_load ;;
    3) probe repeat ;;
    4) probe order ;;
    5) probe invalid ;;
    6)
      probe seed
      restore=worker
      workers 0
      probe reset
      workers 2
      probe replayed
      restore='' ;;
    bonus)
      probe isr 3
      start_load
      restore=broker
      brokers 2
      probe isr 2
      probe progress degraded
      brokers 3
      probe isr 3
      restore=''
      probe progress recovered
      stop_load ;;
  esac
  echo "PASS $experiment"
done
echo 'ALL SELECTED CHECKS PASSED'
