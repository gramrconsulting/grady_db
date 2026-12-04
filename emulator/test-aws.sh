#!/usr/bin/env bash
# Runs the adapter tests against real DynamoDB, then deletes the tables they created.
# Creates one on-demand table per test, named graph-ddb-test-*; this costs a little money.
set -euo pipefail
PROFILE=${1:?usage: test-aws.sh <profile> <region> [cargo test args]}
REGION=${2:?usage: test-aws.sh <profile> <region> [cargo test args]}
shift 2
unset AWS_ENDPOINT_URL AWS_CA_BUNDLE AWS_SHARED_CREDENTIALS_FILE AWS_CONFIG_FILE \
  AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
export AWS_PROFILE="$PROFILE" AWS_REGION="$REGION" AWS_PAGER="" GRAPH_DDB_REAL_AWS=1
cleanup() {
  for table in $(aws dynamodb list-tables --output text \
      --query "TableNames[?starts_with(@, 'graph-ddb-test-')]"); do
    aws dynamodb delete-table --table-name "$table" >/dev/null && echo "deleted $table"
  done
}
trap cleanup EXIT
cd "$(dirname "$0")/.."
cargo test --test emulator "$@" -- --include-ignored
