#!/usr/bin/env bash
# Runs the adapter tests against real DynamoDB, then deletes the table they share.
# The tests create one on-demand table, graph-ddb-test; this costs a little money.
set -euo pipefail
PROFILE=${1:?usage: test-aws.sh <profile> <region> [cargo test args]}
REGION=${2:?usage: test-aws.sh <profile> <region> [cargo test args]}
shift 2
unset AWS_ENDPOINT_URL AWS_CA_BUNDLE AWS_SHARED_CREDENTIALS_FILE AWS_CONFIG_FILE \
  AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
export AWS_PROFILE="$PROFILE" AWS_REGION="$REGION" AWS_PAGER="" GRAPH_DDB_REAL_AWS=1
cleanup() {
  if aws dynamodb describe-table --table-name graph-ddb-test >/dev/null 2>&1; then
    aws dynamodb delete-table --table-name graph-ddb-test >/dev/null && echo "deleted graph-ddb-test"
  fi
}
trap cleanup EXIT
cd "$(dirname "$0")/.."
cargo test --test emulator "$@" -- --include-ignored
