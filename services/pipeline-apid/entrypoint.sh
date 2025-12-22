#!/usr/bin/env bash
set -e

SERVICE_DIR="/shared/pipeline-apid"
mkdir -p "$SERVICE_DIR"

cleanup() {
  echo "Cleaning $SERVICE_DIR ..."
  rm -rf "$SERVICE_DIR"/* || true
}

trap cleanup EXIT TERM INT

exec uvicorn main:app --host 0.0.0.0 --port 8080
