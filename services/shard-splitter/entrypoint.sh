#!/usr/bin/env bash
set -e

SERVICE_DIR="/shared/shard-splitter"
mkdir -p "$SERVICE_DIR"

cleanup() {
  echo "Cleaning $SERVICE_DIR ..."
  rm -rf "$SERVICE_DIR"/* || true
}

trap cleanup EXIT TERM INT

exec python /app/main.py
