#!/usr/bin/env bash
# Runs the AWS Emulator in Docker on 127.0.0.1:$PORT (default 9297). Ctrl+C stops it; state is in memory.
set -euo pipefail
PORT=${1:-9297}
docker image inspect aws-emulator >/dev/null 2>&1 || docker build -t aws-emulator "$(dirname "$0")"
mkdir -p "$HOME/.aws/emulator"
exec docker run --rm --name "graph-ddb-emulator-$PORT" --user "$(id -u):$(id -g)" \
  --memory=2g --memory-swap=2g -p "127.0.0.1:$PORT:$PORT" \
  -e HOME="$HOME" -v "$HOME/.aws/emulator:$HOME/.aws/emulator" \
  aws-emulator -p "$PORT" --telemetry off
