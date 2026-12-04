#!/usr/bin/env bash
# Runs every test, including the emulator ones, against the emulator started by start.sh.
set -euo pipefail
PORT=${PORT:-9297}
dir="$HOME/.aws/emulator/$PORT"
[ -f "$dir/ca.pem" ] || { echo "no emulator on port $PORT: run emulator/start.sh first" >&2; exit 1; }
# Real credentials must not be in scope; the tests also refuse any endpoint but 127.0.0.1.
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE
export AWS_ENDPOINT_URL="https://127.0.0.1:$PORT"
export AWS_SHARED_CREDENTIALS_FILE="$dir/emulator_credentials"
export AWS_CONFIG_FILE="$dir/config"
export AWS_CA_BUNDLE="$dir/ca.pem"
export AWS_EC2_METADATA_DISABLED=true
export AWS_REGION=us-east-1 AWS_PAGER=""
# A fresh shared table per run: the emulator keeps every table in memory until it is full.
# The endpoint above is the emulator; the tests create the table again.
if aws dynamodb describe-table --table-name graph-ddb-test >/dev/null 2>&1; then
  aws dynamodb delete-table --table-name graph-ddb-test >/dev/null
  aws dynamodb wait table-not-exists --table-name graph-ddb-test
fi
cd "$(dirname "$0")/.."
exec cargo test "$@" -- --include-ignored
