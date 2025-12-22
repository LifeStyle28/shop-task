#!/usr/bin/env bash
set -e

: "${SHARD_ID:?SHARD_ID is not set}"

SERVICE_DIR="/shared/shard-worker-$SHARD_ID"
mkdir -p "$SERVICE_DIR"

cleanup() {
  echo "Cleaning $SERVICE_DIR ..."
  rm -rf "$SERVICE_DIR"/* || true
}

trap cleanup EXIT TERM INT

exec python /app/main.py
