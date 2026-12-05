#!/bin/sh
# Derives raftdb flags from the StatefulSet pod name.
#   raftdb-0 -> --id 1, raftdb-1 -> --id 2, ...
# Peers are every OTHER ordinal, addressed by stable headless-service DNS names.
set -eu

: "${REPLICAS:=3}"
: "${SERVICE:=raftdb}"
: "${NAMESPACE:?NAMESPACE must be set (use the downward API)}"
: "${GRPC_PORT:=6001}"
: "${METRICS_PORT:=9100}"
: "${DATA_DIR:=/data}"

ORD="${HOSTNAME##*-}"
BASE="${HOSTNAME%-*}"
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

echo "raftdb entrypoint: id=${ID} peers=${PEERS}" >&2

# RAFTDB_EXTRA_ARGS is intentionally unquoted so it word-splits into flags.
# shellcheck disable=SC2086
exec raftdb start \
  --id "${ID}" \
  --addr "0.0.0.0:${GRPC_PORT}" \
  --peers "${PEERS}" \
  --data-dir "${DATA_DIR}" \
  --engine "${RAFTDB_ENGINE:-lsm}" \
  --metrics-addr "0.0.0.0:${METRICS_PORT}" \
  ${RAFTDB_EXTRA_ARGS:-}
