#!/bin/sh
# Derives raftdb flags from the StatefulSet pod name.
#   raftdb-0 -> --id 1, raftdb-1 -> --id 2, ...
# Peers are every OTHER ordinal, addressed by stable headless-service DNS names.
#
# TLS: if TLS_DIR is set, the node starts with mutual TLS using
#   $TLS_DIR/node.pem, node.key and ca.pem. If any file is missing the node
#   refuses to start; it never falls back to plaintext.
#
# Authorization: if AUTHZ_FILE is set, the node starts with --authz-file. It
#   needs TLS (roles are identified by the client certificate) and refuses to
#   start if the file is missing.
set -eu

: "${REPLICAS:=3}"
: "${SERVICE:=raftdb}"
: "${NAMESPACE:?NAMESPACE must be set (use the downward API)}"
: "${GRPC_PORT:=6001}"
: "${METRICS_PORT:=9100}"
: "${DATA_DIR:=/data}"

# shellcheck disable=SC3028  # HOSTNAME is injected by the container runtime
POD="${HOSTNAME:-$(hostname)}"
ORD="${POD##*-}"
BASE="${POD%-*}"
ID=$((ORD + 1))

PEERS=""
i=0
while [ "$i" -lt "$REPLICAS" ]; do
  if [ "$i" -ne "$ORD" ]; then
    P="$((i + 1))=${BASE}-${i}.${SERVICE}.${NAMESPACE}.svc.cluster.local:${GRPC_PORT}"
    PEERS="${PEERS:+$PEERS,}$P"
  fi
  i=$((i + 1))
done

TLS_ARGS=""
if [ -n "${TLS_DIR:-}" ]; then
  for f in node.pem node.key ca.pem; do
    if [ ! -r "${TLS_DIR}/${f}" ]; then
      echo "raftdb entrypoint: TLS_DIR is set but ${TLS_DIR}/${f} is missing or unreadable" >&2
      exit 1
    fi
  done
  TLS_ARGS="--tls-cert ${TLS_DIR}/node.pem --tls-key ${TLS_DIR}/node.key --tls-ca ${TLS_DIR}/ca.pem --tls-require-client-cert"
fi

AUTHZ_ARGS=""
if [ -n "${AUTHZ_FILE:-}" ]; then
  if [ -z "$TLS_ARGS" ]; then
    echo "raftdb entrypoint: AUTHZ_FILE needs TLS_DIR (roles are identified by client certificate)" >&2
    exit 1
  fi
  if [ ! -r "$AUTHZ_FILE" ]; then
    echo "raftdb entrypoint: AUTHZ_FILE is set but $AUTHZ_FILE is missing or unreadable" >&2
    exit 1
  fi
  AUTHZ_ARGS="--authz-file ${AUTHZ_FILE}"
fi

echo "raftdb entrypoint: id=${ID} peers=${PEERS} tls=$([ -n "$TLS_ARGS" ] && echo on || echo off) authz=$([ -n "$AUTHZ_ARGS" ] && echo on || echo off)" >&2

# RAFTDB_EXTRA_ARGS, TLS_ARGS and AUTHZ_ARGS are intentionally unquoted so they word-split into flags.
# shellcheck disable=SC2086
exec raftdb start \
  --id "${ID}" \
  --addr "0.0.0.0:${GRPC_PORT}" \
  --peers "${PEERS}" \
  --data-dir "${DATA_DIR}" \
  --engine "${RAFTDB_ENGINE:-lsm}" \
  --metrics-addr "0.0.0.0:${METRICS_PORT}" \
  ${TLS_ARGS} \
  ${AUTHZ_ARGS} \
  ${RAFTDB_EXTRA_ARGS:-}
