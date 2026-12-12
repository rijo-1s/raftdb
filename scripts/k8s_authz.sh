#!/usr/bin/env bash
# Builds the authorization file from certificates and stores it as the
# ConfigMap raftdb-authz.
#
#   ./scripts/k8s_authz.sh [role:certfile:label ...]
#
# Always included (certificates made by scripts/k8s_tls_certs.sh):
#   node   node.pem    "nodes"        the shared node certificate
#   admin  client.pem  "admin-client" also used by the backup CronJob
# Extra entries, certfile relative to TLS_OUT:  read-only:reader.pem:dashboard
#
#   TLS_OUT=<dir>  where the certificates are (default /tmp/raftdb-tls)
#   SKIP_K8S=1     only write authz.txt; do not touch the cluster
#
# The node entry is labelled "nodes", not "node1": all pods share one node
# certificate, and a nodeN label would bind it to a single node id and make the
# other nodes' messages fail the identity check (docs/authorization.md).
set -euo pipefail

NS=${NS:-raftdb}
OUT=${TLS_OUT:-${TMPDIR:-/tmp}/raftdb-tls}

fp() { openssl x509 -in "$1" -noout -fingerprint -sha256 | cut -d= -f2; }

for f in node.pem client.pem; do
  [ -f "$OUT/$f" ] || { echo "missing $OUT/$f; run scripts/k8s_tls_certs.sh first" >&2; exit 1; }
done

{
  echo "# role        sha256 fingerprint of the certificate                           label"
  printf '%-12s %s %s\n' node "$(fp "$OUT/node.pem")" nodes
  printf '%-12s %s %s\n' admin "$(fp "$OUT/client.pem")" admin-client
  for e in "$@"; do
    IFS=: read -r role file label <<<"$e"
    [ -f "$OUT/$file" ] || { echo "missing $OUT/$file" >&2; exit 1; }
    printf '%-12s %s %s\n' "$role" "$(fp "$OUT/$file")" "$label"
  done
} > "$OUT/authz.txt"

echo "wrote $OUT/authz.txt:"
cut -c1-60 "$OUT/authz.txt"

if [ "${SKIP_K8S:-0}" = 1 ]; then exit 0; fi

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n "$NS" create configmap raftdb-authz --from-file=authz.txt="$OUT/authz.txt" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
echo "configmap raftdb-authz applied in namespace $NS"
