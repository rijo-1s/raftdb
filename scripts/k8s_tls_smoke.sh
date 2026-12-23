#!/usr/bin/env bash
# TLS + backup check on a local kind cluster:
#   build -> certs -> deploy with mutual TLS -> write/read over TLS ->
#   confirm plaintext and certificate-less clients are REFUSED ->
#   kill a pod -> read back -> run the backup job (backup + restore drill).
# Re-deploys from scratch: it deletes any existing raftdb StatefulSet and its
# volumes in the cluster first (TLS and plaintext nodes cannot be mixed).
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=raftdb
NS=raftdb
SVC=raftdb.$NS.svc.cluster.local
CL="1=raftdb-0.$SVC:6001,2=raftdb-1.$SVC:6001,3=raftdb-2.$SVC:6001"
TLS="--tls-ca /tls/ca.pem --tls-cert /tls/node.pem --tls-key /tls/node.key"

step() { printf '\n==> %s\n' "$*"; }
rexec() { kubectl -n "$NS" exec "$1" -- "${@:2}"; }

step "build image"
[ "${SKIP_BUILD:-0}" = 1 ] || docker build --provenance=false --sbom=false -t raftdb:dev .

step "create kind cluster (if missing)"
kind get clusters | grep -qx "$CLUSTER" || \
  kind create cluster --name "$CLUSTER" --config deploy/kind/kind-config.yaml
kind load docker-image raftdb:dev --name "$CLUSTER"

step "certificates and secrets"
./scripts/k8s_tls_certs.sh

step "clean slate (TLS and plaintext nodes cannot be mixed)"
kubectl -n "$NS" delete statefulset,cronjob,job --all --ignore-not-found --wait=true >/dev/null
kubectl -n "$NS" delete pvc --all --ignore-not-found --wait=true >/dev/null

step "deploy with mutual TLS"
kubectl apply -k deploy/overlays/kind-tls
# the pods may not exist yet; kubectl wait fails on an empty selection
for _ in $(seq 1 60); do [ "$(kubectl -n "$NS" get pods -l app.kubernetes.io/name=raftdb --no-headers 2>/dev/null | wc -l)" -ge 3 ] && break; sleep 2; done
kubectl -n "$NS" wait --for=condition=Ready pod -l app.kubernetes.io/name=raftdb --timeout=300s

step "node logs say TLS is on"
kubectl -n "$NS" logs raftdb-0 | grep -m1 'tls=on'

step "write and read over TLS"
# shellcheck disable=SC2086
rexec raftdb-0 raftdb put --cluster "$CL" $TLS tls-smoke "over-tls"
# shellcheck disable=SC2086
OUT=$(rexec raftdb-1 raftdb get --cluster "$CL" $TLS tls-smoke)
echo "got: $OUT"
echo "$OUT" | grep -q "over-tls"

step "a plaintext client must be refused"
if rexec raftdb-0 timeout 30 raftdb put --cluster "$CL" plaintext-attempt nope >/dev/null 2>&1; then
  echo "FAIL: a plaintext write succeeded on a TLS cluster"; exit 1
fi
echo "refused, as required"

step "a client with the CA but no certificate must be refused"
if rexec raftdb-0 timeout 30 raftdb put --cluster "$CL" --tls-ca /tls/ca.pem nocert-attempt nope >/dev/null 2>&1; then
  echo "FAIL: a client without a certificate was accepted"; exit 1
fi
echo "refused, as required"

step "kill pod raftdb-1 and read back"
kubectl -n "$NS" delete pod raftdb-1 --wait=true
until kubectl -n "$NS" get pod raftdb-1 >/dev/null 2>&1; do sleep 1; done  # the controller needs a moment to recreate a deleted pod
kubectl -n "$NS" wait --for=condition=Ready pod/raftdb-1 --timeout=300s
# shellcheck disable=SC2086
OUT=$(rexec raftdb-2 raftdb get --cluster "$CL" $TLS tls-smoke)
echo "$OUT" | grep -q "over-tls"

step "run the backup job now (backup + restore drill)"
kubectl -n "$NS" delete job tls-smoke-backup --ignore-not-found >/dev/null
kubectl -n "$NS" create job tls-smoke-backup --from=cronjob/raftdb-backup
if ! kubectl -n "$NS" wait --for=condition=complete job/tls-smoke-backup --timeout=300s; then
  kubectl -n "$NS" logs job/tls-smoke-backup || true
  echo "FAIL: backup job did not complete"; exit 1
fi
kubectl -n "$NS" logs job/tls-smoke-backup | tail -5

echo; echo "PASS"
