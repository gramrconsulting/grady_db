#!/usr/bin/env bash
# Proves src/proved.rs: translates it with Charon and Aeneas, fails if the committed Lean
# translation differs (--write updates it), fails on any escape hatch, then runs lake build.
set -euo pipefail
cd "$(dirname "$0")/.."

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
charon rustc --preset=aeneas --dest-file "$tmp/grady_proved.llbc" -- \
  --crate-type=lib --crate-name=grady_proved src/proved.rs >/dev/null
aeneas -backend lean -no-progress-bar -abort-on-error -dest "$tmp" "$tmp/grady_proved.llbc" >/dev/null

if [[ "${1:-}" == --write ]]; then
  cp "$tmp/GradyProved.lean" proofs/GradyProved.lean
elif ! diff -u proofs/GradyProved.lean "$tmp/GradyProved.lean"; then
  echo "proofs/GradyProved.lean is stale: run proofs/check.sh --write, then fix the proofs" >&2
  exit 1
fi

if grep -rnwE 'sorry|admit|axiom|native_decide|bv_decide' proofs/Proofs.lean proofs/Proofs; then
  echo "escape hatch in the proofs" >&2
  exit 1
fi

cd proofs
[[ -d .lake/packages/mathlib/.lake/build ]] || lake exe cache get
lake build
