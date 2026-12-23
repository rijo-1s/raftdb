#!/usr/bin/env bash
# Membership check on a local kind cluster (mutual TLS + authorization):
#   1. take a backup, then destroy the whole cluster and its volumes
#   2. rebuild: restore the backup into node 1 alone, then grow it back to
#      three nodes with --join and add-node
#   3. check that everything written before the backup is back and that a write
#      made after the backup is gone
#   4. return to the normal configuration with a rolling restart
#   5. remove node 3 with remove-node, wipe its volume, and add it back
#   6. take a backup of the rebuilt cluster
# It deletes any existing raftdb resources and volumes in the cluster first.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=raftdb
NS=raftdb
OUT=${TLS_OUT:-${TMPDIR:-/tmp}/raftdb-tls}
SVC=raftdb.$NS.svc.cluster.local
ADM="--tls-ca /clients/ca.pem --tls-cert /clients/client.pem --tls-key /clients/client.key"
KEYS=50

step() { printf '\n==> %s\n' "$*"; }
addr() { echo "$(($1 + 1))=raftdb-$1.$SVC:6001"; }
cl() { local s="" o; for o in "$@"; do s="${s:+$s,}$(addr "$o")"; done; echo "$s"; }
cexec() { kubectl -n "$NS" exec raftdb-test-client -- "$@"; }
retry() {
  local tries=$1 pause=$2 n=0
  shift 2
  until "$@"; do
    n=$((n + 1))
    if [ "$n" -ge "$tries" ]; then return 1; fi
    sleep "$pause"
  done
}
pod_exists() { # the StatefulSet controller needs a moment to create or recreate a pod
  local n=0
  until kubectl -n "$NS" get pod "$1" >/dev/null 2>&1; do
    n=$((n + 1))
    if [ "$n" -ge 60 ]; then echo "FAIL: pod $1 was not created"; return 1; fi
    sleep 1
  done
}
wait_running() { pod_exists "$1" && kubectl -n "$NS" wait --for=jsonpath='{.status.phase}'=Running "pod/$1" --timeout=180s; }
wait_ready() { pod_exists "$1" && kubectl -n "$NS" wait --for=condition=Ready "pod/$1" --timeout=300s; }
wait_all_ready() {
  local n=0
  until [ "$(kubectl -n "$NS" get pods -l app.kubernetes.io/name=raftdb --no-headers 2>/dev/null | wc -l)" -ge 3 ]; do
    n=$((n + 1))
    if [ "$n" -ge 60 ]; then echo "FAIL: the pods were not created"; return 1; fi
    sleep 2
  done
  kubectl -n "$NS" wait --for=condition=Ready pod -l app.kubernetes.io/name=raftdb --timeout=300s
}

put_keys() { # cluster-list count [prefix]
  # shellcheck disable=SC2086
  cexec sh -c "for i in \$(seq 1 $2); do timeout 30 raftdb put --cluster '$1' $ADM \"${3:-k}-\$i\" \"v-\$i-end\" >/dev/null || exit 1; done"
}
check_keys() { # cluster-list count
  # shellcheck disable=SC2086
  cexec sh -c "miss=0; for i in \$(seq 1 $2); do out=\$(timeout 30 raftdb get --cluster '$1' $ADM \"k-\$i\" 2>/dev/null </dev/null) || out=''; case \"\$out\" in *\"v-\$i-end\"*) ;; *) echo \"missing k-\$i\"; miss=\$((miss+1));; esac; done; echo \"missing=\$miss\"; [ \$miss -eq 0 ]"
}
get_value() { # cluster-list key
  # shellcheck disable=SC2086
  cexec timeout 30 raftdb get --cluster "$1" $ADM "$2" 2>/dev/null || true
}
put_value() { # cluster-list key value
  # shellcheck disable=SC2086
  cexec timeout 30 raftdb put --cluster "$1" $ADM "$2" "$3"
}
membership() { # add-node|remove-node cluster-list node-id
  # shellcheck disable=SC2086
  cexec timeout 60 raftdb "$1" --cluster "$2" $ADM "$3"
}
metrics_of() { # pod: its /metrics text, read from inside the cluster (the image has no curl)
  cexec bash -c "exec 3<>/dev/tcp/$1.$SVC/9100 && printf 'GET /metrics HTTP/1.0\r\n\r\n' >&3 && cat <&3" 2>/dev/null
}
# raft_snapshots_taken_total is declared but never incremented (metrics.rs marks
# it "reserved"), so a compaction is detected by the snapshot file changing.
snapshot_stamp() { # pod: modification time and size of its snapshot file, or "none"
  kubectl -n "$NS" exec "$1" -- sh -c 'stat -c "%Y-%s" /data/node.wal.snapshot 2>/dev/null || echo none' 2>/dev/null
}
declare -A SNAP_BEFORE
note_snapshots() { # pods: remember their current snapshot file
  local p
  for p in "$@"; do SNAP_BEFORE[$p]=$(snapshot_stamp "$p"); done
}
snapshot_changed() {
  local now
  now=$(snapshot_stamp "$1")
  echo "  $1: snapshot file ${now:-unreadable} (before: ${SNAP_BEFORE[$1]:-unknown})" >&2
  [ -n "$now" ] && [ "$now" != none ] && [ "$now" != "${SNAP_BEFORE[$1]:-unknown}" ]
}
snapshot_present() {
  local now
  now=$(snapshot_stamp "$1")
  echo "  $1: snapshot file ${now:-unreadable}" >&2
  [ -n "$now" ] && [ "$now" != none ]
}
wait_compacted() { # pods that must have written a new snapshot file
  local p
  for p in "$@"; do
    retry 30 3 snapshot_changed "$p" || {
      echo "FAIL: $p has not written a new snapshot; its data directory and metrics:"
      kubectl -n "$NS" exec "$p" -- ls -l /data 2>&1 | head -12 || true
      metrics_of "$p" | grep -E '^(raft_log_last_index|raft_commit_index|raft_applied_index|raft_is_leader|node_writes_protected)' || true
      return 1
    }
  done
}
leader_pod() { # the pod whose node reports raft_is_leader 1, if any
  local p
  for p in raftdb-0 raftdb-1 raftdb-2; do
    if metrics_of "$p" | awk '/^raft_is_leader/ { if (int($2) == 1) found = 1 } END { exit !found }'; then
      echo "$p"
      return 0
    fi
  done
  return 1
}
find_leader() { # waits up to 30 seconds for an election to finish
  local n=0 l
  until l=$(leader_pod); do
    n=$((n + 1))
    if [ "$n" -ge 15 ]; then return 1; fi
    sleep 2
  done
  echo "$l"
}
roll() { # restart the named pods one at a time
  local p
  for p in "$@"; do
    kubectl -n "$NS" delete pod "$p" --wait=true
    wait_ready "$p"
  done
}

step "build image"
[ "${SKIP_BUILD:-0}" = 1 ] || docker build --provenance=false --sbom=false -t raftdb:dev .

step "create kind cluster (if missing)"
kind get clusters | grep -qx "$CLUSTER" || \
  kind create cluster --name "$CLUSTER" --config deploy/kind/kind-config.yaml
kind load docker-image raftdb:dev --name "$CLUSTER"

step "certificates, authorization file, test client"
./scripts/k8s_tls_certs.sh
./scripts/k8s_authz.sh
kubectl -n "$NS" create secret generic raftdb-test-clients \
  --from-file=ca.pem="$OUT/ca.pem" \
  --from-file=client.pem="$OUT/client.pem" --from-file=client.key="$OUT/client.key" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

step "clean slate"
kubectl -n "$NS" delete statefulset,cronjob,job,pod/raftdb-test-client --all --ignore-not-found --wait=true >/dev/null 2>&1 || true
kubectl -n "$NS" delete pvc --all --ignore-not-found --wait=true >/dev/null

step "deploy three nodes and write $KEYS keys"
kubectl apply -k deploy/overlays/kind-authz
kubectl apply -f deploy/test/client.yaml
wait_all_ready
wait_ready raftdb-test-client
CL3=$(cl 0 1 2)
put_keys "$CL3" "$KEYS"
check_keys "$CL3" "$KEYS"

step "take a backup, then write one more key that the backup will not contain"
kubectl -n "$NS" create job dr-backup --from=cronjob/raftdb-backup
kubectl -n "$NS" wait --for=condition=complete job/dr-backup --timeout=300s
kubectl -n "$NS" logs job/dr-backup | tail -3
put_value "$CL3" after-backup "written-after-the-backup"

step "disaster: delete the StatefulSet and every node volume"
kubectl -n "$NS" delete statefulset raftdb --wait=true
kubectl -n "$NS" wait --for=delete pod -l app.kubernetes.io/name=raftdb --timeout=180s || true
kubectl -n "$NS" delete pvc data-raftdb-0 data-raftdb-1 data-raftdb-2 --ignore-not-found --wait=true
if cexec timeout 20 raftdb get --cluster "$CL3" $ADM k-1 >/dev/null 2>&1; then
  echo "FAIL: the cluster still answers after the disaster"; exit 1
fi
echo "the cluster is gone, as intended"

step "restore the newest backup into node 1's volume"
kubectl apply -f - <<'YAML'
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data-raftdb-0
  namespace: raftdb
spec:
  accessModes: ["ReadWriteOnce"]
  resources:
    requests:
      storage: 5Gi
YAML
kubectl apply -f deploy/test/restore-job.yaml
if ! kubectl -n "$NS" wait --for=condition=complete job/raftdb-restore --timeout=300s; then
  kubectl -n "$NS" logs job/raftdb-restore || true
  echo "FAIL: restore job did not complete"; exit 1
fi
kubectl -n "$NS" logs job/raftdb-restore | tail -8

step "start the restored node alone (node 1)"
kubectl kustomize deploy/overlays/kind-authz | sed 's/^  replicas: 3$/  replicas: 0/' | kubectl apply -f - >/dev/null
kubectl -n "$NS" set env statefulset/raftdb RAFTDB_MEMBERS=0 RAFTDB_KNOWN="1 2"
kubectl -n "$NS" scale statefulset/raftdb --replicas=1
wait_ready raftdb-0
CL1=$(cl 0)
check_keys "$CL1" "$KEYS"
echo "all $KEYS keys from before the backup are back"
if get_value "$CL1" after-backup | grep -q "written-after-the-backup"; then
  echo "FAIL: a write made after the backup survived the restore"; exit 1
fi
echo "the write made after the backup is gone, as documented"

step "add node 2: start it with --join, then add-node"
kubectl -n "$NS" set env statefulset/raftdb RAFTDB_MEMBERS=0 RAFTDB_KNOWN="1 2" RAFTDB_JOIN=1
kubectl -n "$NS" scale statefulset/raftdb --replicas=2
wait_running raftdb-1
retry 20 3 membership add-node "$CL1" 2
wait_ready raftdb-1

step "add node 3"
kubectl -n "$NS" set env statefulset/raftdb RAFTDB_MEMBERS="0 1" RAFTDB_KNOWN="1 2" RAFTDB_JOIN=2
kubectl -n "$NS" scale statefulset/raftdb --replicas=3
wait_running raftdb-2
retry 20 3 membership add-node "$(cl 0 1)" 3
wait_all_ready
check_keys "$CL3" "$KEYS"
put_value "$CL3" after-rebuild "written-after-the-rebuild"
echo "three nodes again, data intact, writes accepted"

step "make every node take a snapshot that lists the new membership"
# A node that joined by receiving a snapshot older than its own addition is
# judged "removed" if it restarts without --join before it has taken a snapshot
# of its own, and it then refuses to start (node.removed). Writing past the
# compaction threshold makes each node take one (docs/kubernetes-operations.md).
note_snapshots raftdb-0 raftdb-1 raftdb-2
put_keys "$CL3" 120 fill
wait_compacted raftdb-0 raftdb-1 raftdb-2
echo "every node has written a new snapshot"

step "return to the normal configuration with a rolling restart"
kubectl -n "$NS" set env statefulset/raftdb RAFTDB_MEMBERS- RAFTDB_KNOWN- RAFTDB_JOIN-
roll raftdb-2 raftdb-1 raftdb-0
wait_all_ready
check_keys "$CL3" "$KEYS"
get_value "$CL3" after-rebuild | grep -q "written-after-the-rebuild"
echo "restarted with the normal flags, data intact"

step "remove node 3 from the cluster"
# A leader cannot remove itself: propose_remove_node only accepts ids in the
# leader's peer list, which excludes the leader. So node 3 must not be leading.
# Restarting a leader makes another node win the election.
for attempt in 1 2 3 4 5; do
  LEADER=$(find_leader || true)
  echo "  leader: ${LEADER:-none yet} (attempt $attempt)"
  if [ -n "$LEADER" ] && [ "$LEADER" != raftdb-2 ]; then break; fi
  if [ "$LEADER" = raftdb-2 ]; then
    kubectl -n "$NS" delete pod raftdb-2 --wait=true
    wait_ready raftdb-2
    sleep 5
  fi
done
[ -n "${LEADER:-}" ] && [ "$LEADER" != raftdb-2 ] || { echo "FAIL: node 3 keeps winning the election"; exit 1; }
retry 20 3 membership remove-node "$CL3" 3
put_value "$(cl 0 1)" after-remove "written-with-two-nodes"
check_keys "$(cl 0 1)" "$KEYS"
echo "two nodes keep serving"

step "let both remaining nodes compact past the removal"
# A fresh node 3 that replays its own earlier removal applies RemoveNode(3), stays
# removed for good and writes node.removed. Once the leader has compacted past the
# removal, a joiner receives a snapshot that already contains it and never replays
# it (docs/kubernetes-operations.md).
note_snapshots raftdb-0 raftdb-1
put_keys "$(cl 0 1)" 120 gone
wait_compacted raftdb-0 raftdb-1
echo "both nodes wrote a new snapshot after the removal"

step "wipe node 3's volume and add it back"
kubectl -n "$NS" scale statefulset/raftdb --replicas=2
kubectl -n "$NS" wait --for=delete pod/raftdb-2 --timeout=180s
kubectl -n "$NS" delete pvc data-raftdb-2 --wait=true
kubectl -n "$NS" set env statefulset/raftdb RAFTDB_MEMBERS="0 1" RAFTDB_JOIN=2
kubectl -n "$NS" scale statefulset/raftdb --replicas=3
wait_running raftdb-2
retry 20 3 membership add-node "$(cl 0 1)" 3
wait_all_ready
retry 30 3 snapshot_present raftdb-2
note_snapshots raftdb-2
put_keys "$CL3" 120 fill2
wait_compacted raftdb-2
echo "node 3 before the restart:"
kubectl -n "$NS" exec raftdb-2 -- ls -l /data
kubectl -n "$NS" logs raftdb-2 --tail=8
kubectl -n "$NS" set env statefulset/raftdb RAFTDB_MEMBERS- RAFTDB_JOIN-
roll raftdb-2
check_keys "$CL3" "$KEYS"
get_value "$CL3" after-remove | grep -q "written-with-two-nodes"
echo "node 3 replaced and restarted with the normal flags"

step "backup of the rebuilt cluster"
kubectl -n "$NS" delete job dr-backup-2 --ignore-not-found >/dev/null
kubectl -n "$NS" create job dr-backup-2 --from=cronjob/raftdb-backup
kubectl -n "$NS" wait --for=condition=complete job/dr-backup-2 --timeout=300s
kubectl -n "$NS" logs job/dr-backup-2 | tail -3

echo; echo "PASS"
