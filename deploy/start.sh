#!/bin/sh
set -e

# If arguments are passed (e.g. from docker-compose), pass them directly
if [ "$#" -gt 0 ]; then
  exec atlaskv-server "$@"
fi

PORT_TO_USE="${PORT:-8001}"
HTTP_TO_USE="${HTTP_ADDR:-0.0.0.0:${PORT_TO_USE}}"
DATA_TO_USE="${DATA_DIR:-/data}"

mkdir -p "$DATA_TO_USE"

exec atlaskv-server \
  -id    "${NODE_ID:-node1}" \
  -addr  "${RAFT_ADDR:-127.0.0.1:9001}" \
  -http  "$HTTP_TO_USE" \
  -peers "${PEERS:-node1=127.0.0.1:9001}" \
  -data  "$DATA_TO_USE"


