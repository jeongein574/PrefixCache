#!/usr/bin/env bash
# run compare.sh at a few backend cache sizes, smaller cache = more local misses
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SIZES="${SIZES:-1024 256 64}"
mkdir -p "$ROOT/bin"
: >"$ROOT/bin/sweep.txt"

for kb in $SIZES; do
  MEMORY_KB="$kb" LABEL="mem=${kb}KB" POLICIES="${POLICIES:-least-loaded cache-aware}" \
    OUT="$ROOT/bin/compare-${kb}.txt" "$ROOT/scripts/compare.sh" >/dev/null
  cat "$ROOT/bin/compare-${kb}.txt" >>"$ROOT/bin/sweep.txt"
  echo "done mem=${kb}KB"
done

echo "wrote $ROOT/bin/sweep.txt"