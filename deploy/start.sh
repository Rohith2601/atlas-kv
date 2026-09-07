#!/bin/sh
set -e
exec atlaskv-server \
  -id    "${NODE_ID:-node1}" \
  -addr  "${RAFT_ADDR:-0.0.0.0:9001}" \
  -http  "${HTTP_ADDR:-0.0.0.0:8001}" \
  -peers "${PEERS:-node1=localhost:9001}" \
  -data  "${DATA_DIR:-/data}"
