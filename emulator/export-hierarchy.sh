#!/usr/bin/env bash
# Exports the hierarchy table for tests/hierarchy.rs: one read-only Scan, as DynamoDB JSON.
# The snapshot is real customer data: data/ is git-ignored and must never be committed.
set -euo pipefail
PROFILE=${1:?usage: export-hierarchy.sh <profile> <region>}
REGION=${2:?usage: export-hierarchy.sh <profile> <region>}
cd "$(dirname "$0")/.."
mkdir -p data/hierarchy
out=data/hierarchy/table.json
unset AWS_ENDPOINT_URL AWS_CA_BUNDLE AWS_SHARED_CREDENTIALS_FILE AWS_CONFIG_FILE
# Search items and embeddings are derived data the test does not use.
aws dynamodb scan --profile "$PROFILE" --region "$REGION" --table-name hierarchy \
  --filter-expression "sk <> :search" \
  --expression-attribute-values '{":search":{"S":"search"}}' --output json |
  jq '{Items: [.Items[] | del(.embedding)]}' >"$out.tmp"
mv "$out.tmp" "$out"
echo "wrote $(jq '.Items | length' "$out") items to $out"
