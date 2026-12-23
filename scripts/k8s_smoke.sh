#!/usr/bin/env bash
# End-to-end Kubernetes check on a local kind cluster:
# build -> deploy -> write -> kill a pod -> verify data survived.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=raftdb
NS=raftdb
SVC=raftdb.$NS.svc.cluster.local
CL="1=raftdb-0.$SVC:6001,2=raftdb-1.$SVC:6001,3=raftdb-2.$SVC:6001"

step() { printf '\n==> %s\n' "$*"; }
rexec() { kubectl -n "$NS" exec "$1" -- "${@:2}"; }

step "build image"
[ "${SKIP_BUILD:-0}" = 1 ] || docker build --provenance=false --sbom=false -t raftdb:dev .

step "create kind cluster (if missing)"
kind get clusters | grep -qx "$CLUSTER" || \
  kind create cluster --name "$CLUSTER" --config deploy/kind/kind-config.yaml

step "load image + deploy"
kind load docker-image raftdb:dev --name "$CLUSTER"
kubectl apply -k deploy/overlays/kind
# the pods may not exist yet; kubectl wait fails on an empty selection
for _ in $(seq 1 60); do [ "$(kubectl -n "$NS" get pods -l app.kubernetes.io/name=raftdb --no-headers 2>/dev/null | wc -l)" -ge 3 ] && break; sleep 2; done
kubectl -n "$NS" wait --for=condition=Ready pod -l app.kubernetes.io/name=raftdb --timeout=240s

step "write a key"
rexec raftdb-0 raftdb put --cluster "$CL" smoke "before-crash"

step "kill pod raftdb-1 and wait for it to come back"
kubectl -n "$NS" delete pod raftdb-1 --wait=true
until kubectl -n "$NS" get pod raftdb-1 >/dev/null 2>&1; do sleep 1; done  # the controller needs a moment to recreate a deleted pod
kubectl -n "$NS" wait --for=condition=Ready pod/raftdb-1 --timeout=240s

step "read the key back from a different pod"
OUT=$(rexec raftdb-2 raftdb get --cluster "$CL" smoke)
echo "got: $OUT"
echo "$OUT" | grep -q "before-crash"

echo; echo "PASS"
