#!/usr/bin/env bash
# Creates a private CA, one shared node certificate and one client certificate,
# then stores them as Kubernetes Secrets (raftdb-tls, raftdb-client-tls).
#
#   TLS_OUT=<dir>   where the files go (default /tmp/raftdb-tls, outside the repo)
#   FORCE=1         regenerate even if the files already exist
#   SKIP_K8S=1      only write the files; do not touch the cluster
#
# ca.key never goes into the cluster. Keep it offline. NEVER commit these files.
set -euo pipefail

NS=${NS:-raftdb}
SERVICE=${SERVICE:-raftdb}
OUT=${TLS_OUT:-${TMPDIR:-/tmp}/raftdb-tls}

umask 077
mkdir -p "$OUT"
cd "$OUT"

if [ "${FORCE:-0}" = 1 ]; then rm -f ca.* node.* client.* ext-*.cnf; fi

if [ ! -f ca.pem ]; then
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -days 3650 -subj "/CN=raftdb CA" -keyout ca.key -out ca.pem 2>/dev/null
fi

if [ ! -f node.pem ]; then
  DOMAIN="$SERVICE.$NS.svc.cluster.local"
  SAN="DNS:*.${DOMAIN},DNS:${DOMAIN},DNS:localhost,IP:127.0.0.1"
  for n in 0 1 2 3 4; do SAN="$SAN,DNS:raftdb-$n.${DOMAIN}"; done
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -subj "/CN=raftdb-node" -keyout node.key -out node.csr 2>/dev/null
  printf "subjectAltName=%s\nextendedKeyUsage=serverAuth,clientAuth\n" "$SAN" > ext-node.cnf
  openssl x509 -req -in node.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
    -days 825 -extfile ext-node.cnf -out node.pem 2>/dev/null
fi

if [ ! -f client.pem ]; then
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -subj "/CN=raftdb-client" -keyout client.key -out client.csr 2>/dev/null
  printf "subjectAltName=DNS:raftdb-client\nextendedKeyUsage=clientAuth\n" > ext-client.cnf
  openssl x509 -req -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
    -days 825 -extfile ext-client.cnf -out client.pem 2>/dev/null
fi
chmod 600 ./*.key

echo "certificates in $OUT (node cert valid 825 days; rotate before it expires)"

if [ "${SKIP_K8S:-0}" = 1 ]; then exit 0; fi

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n "$NS" create secret generic raftdb-tls \
  --from-file=ca.pem --from-file=node.pem --from-file=node.key \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n "$NS" create secret generic raftdb-client-tls \
  --from-file=ca.pem --from-file=client.pem --from-file=client.key \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
echo "secrets raftdb-tls and raftdb-client-tls applied in namespace $NS"
