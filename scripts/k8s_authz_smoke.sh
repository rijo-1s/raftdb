#!/usr/bin/env bash
# Authorization check on a local kind cluster (mutual TLS + roles):
#   admin may write and read; read-only may read but not write; an unlisted
#   certificate, a client without a certificate and a NODE certificate used as
#   a client are all refused; the cluster forms with node-role certificates,
#   survives a pod kill, and the backup job (admin certificate) completes.
# It deletes any existing raftdb StatefulSet and volumes in the cluster first.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=raftdb
NS=raftdb
OUT=${TLS_OUT:-${TMPDIR:-/tmp}/raftdb-tls}
SVC=raftdb.$NS.svc.cluster.local
CL="1=raftdb-0.$SVC:6001,2=raftdb-1.$SVC:6001,3=raftdb-2.$SVC:6001"
ADM="--tls-ca /clients/ca.pem --tls-cert /clients/client.pem --tls-key /clients/client.key"
RDR="--tls-ca /clients/ca.pem --tls-cert /clients/reader.pem --tls-key /clients/reader.key"
STR="--tls-ca /clients/ca.pem --tls-cert /clients/stranger.pem --tls-key /clients/stranger.key"
NOCERT="--tls-ca /clients/ca.pem"
NODEC="--tls-ca /tls/ca.pem --tls-cert /tls/node.pem --tls-key /tls/node.key"

step() { printf '\n==> %s\n' "$*"; }
cexec() { kubectl -n "$NS" exec raftdb-test-client -- "$@"; }
must_fail() {
  local desc=$1; shift
  if "$@" >/dev/null 2>&1; then echo "FAIL: allowed but should be refused: $desc"; exit 1; fi
  echo "refused, as required: $desc"
}
mkcert() {
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=raftdb-$1" \
    -keyout "$OUT/$1.key" -out "$OUT/$1.csr" 2>/dev/null
  printf "subjectAltName=DNS:raftdb-%s\nextendedKeyUsage=clientAuth\n" "$1" > "$OUT/ext-$1.cnf"
  openssl x509 -req -in "$OUT/$1.csr" -CA "$OUT/ca.pem" -CAkey "$OUT/ca.key" -CAcreateserial \
    -days 30 -extfile "$OUT/ext-$1.cnf" -out "$OUT/$1.pem" 2>/dev/null
}

step "build image"
[ "${SKIP_BUILD:-0}" = 1 ] || docker build --provenance=false --sbom=false -t raftdb:dev .

step "create kind cluster (if missing)"
kind get clusters | grep -qx "$CLUSTER" || \
  kind create cluster --name "$CLUSTER" --config deploy/kind/kind-config.yaml
kind load docker-image raftdb:dev --name "$CLUSTER"

step "certificates, test clients and the authorization file"
./scripts/k8s_tls_certs.sh
mkcert reader
mkcert stranger
./scripts/k8s_authz.sh read-only:reader.pem:reader   # the stranger is deliberately NOT listed
kubectl -n "$NS" create secret generic raftdb-test-clients \
  --from-file=ca.pem="$OUT/ca.pem" \
  --from-file=client.pem="$OUT/client.pem" --from-file=client.key="$OUT/client.key" \
  --from-file=reader.pem="$OUT/reader.pem" --from-file=reader.key="$OUT/reader.key" \
  --from-file=stranger.pem="$OUT/stranger.pem" --from-file=stranger.key="$OUT/stranger.key" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

step "clean slate"
kubectl -n "$NS" delete statefulset,cronjob,job,pod/raftdb-test-client --all --ignore-not-found --wait=true >/dev/null 2>&1 || true
kubectl -n "$NS" delete pvc --all --ignore-not-found --wait=true >/dev/null

step "deploy with mutual TLS and authorization"
kubectl apply -k deploy/overlays/kind-authz
kubectl apply -f deploy/test/client.yaml
# the pods may not exist yet; kubectl wait fails on an empty selection
for _ in $(seq 1 60); do [ "$(kubectl -n "$NS" get pods -l app.kubernetes.io/name=raftdb --no-headers 2>/dev/null | wc -l)" -ge 3 ] && break; sleep 2; done
kubectl -n "$NS" wait --for=condition=Ready pod -l app.kubernetes.io/name=raftdb --timeout=300s
kubectl -n "$NS" wait --for=condition=Ready pod/raftdb-test-client --timeout=120s
kubectl -n "$NS" logs raftdb-0 | grep -m1 'authz=on'

step "admin can write and read"
# shellcheck disable=SC2086
cexec raftdb put --cluster "$CL" $ADM authz-smoke "admin-wrote"
# shellcheck disable=SC2086
cexec raftdb get --cluster "$CL" $ADM authz-smoke | grep -q "admin-wrote"
echo "ok"

step "read-only can read but not write"
# shellcheck disable=SC2086
cexec raftdb get --cluster "$CL" $RDR authz-smoke | grep -q "admin-wrote"
echo "ok: read-only read"
# shellcheck disable=SC2086
must_fail "read-only write" cexec timeout 30 raftdb put --cluster "$CL" $RDR authz-smoke "reader-wrote"
# shellcheck disable=SC2086
cexec raftdb get --cluster "$CL" $ADM authz-smoke | grep -q "admin-wrote"
echo "ok: value unchanged after the refused write"

step "unlisted certificate, no certificate, and a node certificate are refused"
# shellcheck disable=SC2086
must_fail "unlisted (stranger) certificate" cexec timeout 30 raftdb get --cluster "$CL" $STR authz-smoke
# shellcheck disable=SC2086
must_fail "client without a certificate" cexec timeout 30 raftdb get --cluster "$CL" $NOCERT authz-smoke
# shellcheck disable=SC2086
must_fail "node certificate used as a client" kubectl -n "$NS" exec raftdb-0 -- timeout 30 raftdb get --cluster "$CL" $NODEC authz-smoke

step "refusals are logged (authz_denied)"
DENIED=$(for p in 0 1 2; do kubectl -n "$NS" logs "raftdb-$p" 2>/dev/null; done | grep -c 'authz_denied' || true)
echo "authz_denied log lines: $DENIED"
[ "${DENIED:-0}" -gt 0 ] || { echo "FAIL: no authz_denied events were logged"; exit 1; }

step "kill pod raftdb-1; admin still reads the data"
kubectl -n "$NS" delete pod raftdb-1 --wait=true
until kubectl -n "$NS" get pod raftdb-1 >/dev/null 2>&1; do sleep 1; done  # the controller needs a moment to recreate a deleted pod
kubectl -n "$NS" wait --for=condition=Ready pod/raftdb-1 --timeout=300s
# shellcheck disable=SC2086
cexec raftdb get --cluster "$CL" $ADM authz-smoke | grep -q "admin-wrote"
echo "ok"

step "backup job (admin certificate) completes"
kubectl -n "$NS" delete job authz-smoke-backup --ignore-not-found >/dev/null
kubectl -n "$NS" create job authz-smoke-backup --from=cronjob/raftdb-backup
if ! kubectl -n "$NS" wait --for=condition=complete job/authz-smoke-backup --timeout=300s; then
  kubectl -n "$NS" logs job/authz-smoke-backup || true
  echo "FAIL: backup job did not complete"; exit 1
fi
kubectl -n "$NS" logs job/authz-smoke-backup | tail -3

echo; echo "PASS"
