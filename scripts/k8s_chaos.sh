#!/usr/bin/env bash
# Chaos soak for the Kubernetes deployment (run AFTER scripts/k8s_smoke.sh,
# which creates the kind cluster and deploys raftdb).
#
# A writer pod writes numbered keys non-stop and records which writes were
# acknowledged. Meanwhile this script repeatedly:
#   - gracefully deletes a random raftdb pod
#   - force-kills a random pod (like kill -9)
#   - force-kills two pods at once (quorum lost, then recovered)
#   - freezes a whole kind worker node with `docker pause` (stalled/partitioned node)
# At the end EVERY acknowledged write must read back. Writes that were not
# acknowledged ("outcome unknown") may or may not exist; that is allowed.
#
# Env: DURATION_SECONDS=600 CHAOS_INTERVAL=30 PAUSE_SECONDS=25 WRITE_PAUSE=0.2
#      SEED=<n> (replays the same action sequence) OUT=chaos-out NS=raftdb CLUSTER=raftdb
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

NS=${NS:-raftdb}
CLUSTER=${CLUSTER:-raftdb}
DURATION_SECONDS=${DURATION_SECONDS:-600}
CHAOS_INTERVAL=${CHAOS_INTERVAL:-30}
PAUSE_SECONDS=${PAUSE_SECONDS:-25}
WRITE_PAUSE=${WRITE_PAUSE:-0.2}
REPLICAS=${REPLICAS:-3}
OUT=${OUT:-chaos-out}
SEED=${SEED:-$RANDOM}
RANDOM=$SEED

mkdir -p "$OUT"
LOG="$OUT/chaos.log"
log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$LOG"; }
wexec() { kubectl -n "$NS" exec raftdb-writer -- "$@"; }

mapfile -t WORKERS < <(kind get nodes --name "$CLUSTER" 2>/dev/null | grep -- '-worker' || true)
FAILED=0
COLLECTED=0

ready_pods() {
  local n
  n=$(kubectl -n "$NS" get pods -l app.kubernetes.io/name=raftdb \
        -o jsonpath='{range .items[*]}{.metadata.deletionTimestamp}{"|"}{.status.containerStatuses[0].ready}{"\n"}{end}' 2>/dev/null \
      | grep -c '^|true$')
  echo "${n:-0}"
}

# When a recovery takes longer than SLOW_SECONDS (default 45), save the state of
# all pods once, while the problem is still happening. The files land in
# $OUT/slow-recovery-*.txt and are uploaded with the other artifacts.
slow_dump() {
  local f
  f="$OUT/slow-recovery-$(date -u +%H%M%S).txt"
  log "recovery is slow (over ${SLOW_SECONDS:-45}s); saving pod state to $f"
  {
    echo "== pods"; kubectl -n "$NS" get pods -o wide
    echo "== events (last 40)"; kubectl -n "$NS" get events --sort-by=.lastTimestamp | tail -40
    local i
    for i in $(seq 0 $((REPLICAS - 1))); do
      echo "== describe raftdb-$i"; kubectl -n "$NS" describe pod "raftdb-$i" | tail -40
      echo "== logs raftdb-$i (last 60 lines)"; kubectl -n "$NS" logs "raftdb-$i" --tail=60 2>&1
    done
  } > "$f" 2>&1 || true
}

wait_all_ready() {
  local start=$SECONDS dumped=0
  local deadline=$((SECONDS + ${1:-300}))
  while [ "$SECONDS" -lt "$deadline" ]; do
    [ "$(ready_pods)" -eq "$REPLICAS" ] && return 0
    if [ "$dumped" -eq 0 ] && [ $((SECONDS - start)) -ge "${SLOW_SECONDS:-45}" ]; then
      dumped=1
      slow_dump
    fi
    sleep 3
  done
  return 1
}

rand_pod() { echo "raftdb-$((RANDOM % REPLICAS))"; }

act_graceful() { local p; p=$(rand_pod); log "ACTION graceful delete $p"; kubectl -n "$NS" delete pod "$p" --wait=true >/dev/null; }
act_force()    { local p; p=$(rand_pod); log "ACTION force kill $p"; kubectl -n "$NS" delete pod "$p" --grace-period=0 --force --wait=false >/dev/null 2>&1; }
act_double() {
  local a b
  a=$((RANDOM % REPLICAS)); b=$(((a + 1 + RANDOM % (REPLICAS - 1)) % REPLICAS))
  log "ACTION force kill raftdb-$a and raftdb-$b together (quorum lost)"
  kubectl -n "$NS" delete pod "raftdb-$a" "raftdb-$b" --grace-period=0 --force --wait=false >/dev/null 2>&1
}
act_pause() {
  if [ "${#WORKERS[@]}" -eq 0 ]; then act_force; return; fi
  local w=${WORKERS[RANDOM % ${#WORKERS[@]}]}
  log "ACTION freeze node $w for ${PAUSE_SECONDS}s"
  docker pause "$w" >/dev/null && sleep "$PAUSE_SECONDS"
  docker unpause "$w" >/dev/null
}

collect() {
  [ "$COLLECTED" -eq 1 ] && return
  COLLECTED=1
  kubectl -n "$NS" get pods -o wide > "$OUT/pods.txt" 2>&1 || true
  kubectl -n "$NS" describe pods > "$OUT/describe.txt" 2>&1 || true
  kubectl -n "$NS" get events --sort-by=.lastTimestamp > "$OUT/events.txt" 2>&1 || true
  local i
  for i in $(seq 0 $((REPLICAS - 1))); do
    kubectl -n "$NS" logs "raftdb-$i" --tail=3000 > "$OUT/raftdb-$i.log" 2>&1 || true
  done
  wexec cat /work/failed.log > "$OUT/failed-writes.txt" 2>/dev/null || true
}

cleanup() {
  local w
  for w in "${WORKERS[@]}"; do docker unpause "$w" >/dev/null 2>&1 || true; done
  collect
}
trap cleanup EXIT

log "chaos soak: duration=${DURATION_SECONDS}s interval=${CHAOS_INTERVAL}s seed=$SEED workers=${#WORKERS[@]}"
wait_all_ready 180 || { log "FAIL: cluster not ready before the test (run scripts/k8s_smoke.sh first)"; exit 1; }

kubectl -n "$NS" delete pod raftdb-writer --ignore-not-found --wait=true >/dev/null
sed "s/__PAUSE__/$WRITE_PAUSE/" deploy/test/writer.yaml | kubectl apply -f - >/dev/null
kubectl -n "$NS" wait --for=condition=Ready pod/raftdb-writer --timeout=120s >/dev/null || { log "FAIL: writer pod not ready"; exit 1; }
sleep 10

START=$SECONDS
ACTIONS=0
while [ $((SECONDS - START)) -lt "$DURATION_SECONDS" ]; do
  case $((RANDOM % 4)) in
    0) act_graceful ;;
    1) act_force ;;
    2) act_double ;;
    3) act_pause ;;
  esac
  ACTIONS=$((ACTIONS + 1))
  if ! wait_all_ready 300; then
    log "FAIL: cluster did not return to $REPLICAS ready pods within 300s"
    FAILED=1
    break
  fi
  log "recovered after action $ACTIONS (elapsed $((SECONDS - START))s)"
  sleep "$CHAOS_INTERVAL"
done

log "stopping writer"
wexec touch /work/stop >/dev/null 2>&1 || true
for _ in $(seq 1 40); do wexec test -f /work/done >/dev/null 2>&1 && break; sleep 3; done
wait_all_ready 300 || { log "FAIL: cluster not fully ready after the soak"; FAILED=1; }

ACKED=$(wexec sh -c 'wc -l < /work/acked.log' 2>/dev/null | tr -d ' ')
NOTACKED=$(wexec sh -c 'wc -l < /work/failed.log' 2>/dev/null | tr -d ' ')
log "writer: acknowledged=${ACKED:-?} not-acknowledged=${NOTACKED:-?} chaos-actions=$ACTIONS"
if [ "${ACKED:-0}" -lt 50 ]; then
  log "FAIL: fewer than 50 acknowledged writes; the writer made no real progress"
  FAILED=1
fi

log "verifying that every acknowledged write reads back"
if wexec sh -c '
  miss=0; total=0
  while read -r i; do
    total=$((total+1)); ok=0; n=0
    while [ $n -lt 5 ]; do
      out=$(timeout 20 raftdb get --cluster "$CL" "k-$i" 2>/dev/null </dev/null) || out=""
      case "$out" in *"v-$i-end"*) ok=1; break;; esac
      n=$((n+1)); sleep 2
    done
    if [ $ok -eq 0 ]; then echo "MISSING k-$i"; miss=$((miss+1)); fi
  done < /work/acked.log
  echo "verified=$total missing=$miss"
  [ $miss -eq 0 ]
' 2>&1 | tee -a "$LOG"; then
  :
else
  FAILED=1
fi

collect
if grep -l 'panicked at' "$OUT"/raftdb-*.log >/dev/null 2>&1; then
  log "WARNING: a raftdb pod logged a panic (see $OUT/raftdb-*.log); a panic is a real finding unless you injected disk faults"
fi

if [ "$FAILED" -eq 0 ]; then
  log "PASS"
else
  log "FAILED (artifacts in $OUT/)"
  exit 1
fi
