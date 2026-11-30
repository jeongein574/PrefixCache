#!/usr/bin/env bash
# steady load while a backend and then a store node crash, to see ttft and hit rates over time
#   ./scripts/recovery.sh && python3 scripts/recovery.py
#   NO_STORE=1 ./scripts/recovery.sh   same run without the store, for comparison
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${OUT:-$ROOT/bin/recovery.txt}"
KILL_BACKEND_AT="${KILL_BACKEND_AT:-8}"
KILL_STORE_AT="${KILL_STORE_AT:-16}"

"$ROOT/scripts/demo.sh" >/dev/null 2>&1 &
demo=$!
trap 'kill $demo 2>/dev/null || true; wait $demo 2>/dev/null || true' EXIT

# wait for the gateway
for _ in $(seq 1 100); do
  if (echo >/dev/tcp/127.0.0.1/8080) >/dev/null 2>&1; then break; fi
  sleep 0.2
done
sleep 2

"$ROOT/bin/loadgen" --url http://127.0.0.1:8080/v1/chat/completions \
  --conversations "${CONV:-60}" --turns 4 --rate "${RATE:-3}" --prompts 8 >"$OUT" &
lg=$!

sleep "$KILL_BACKEND_AT"
"$ROOT/scripts/kill.sh" b1
sleep "$((KILL_STORE_AT - KILL_BACKEND_AT))"
"$ROOT/scripts/kill.sh" s1
wait $lg

echo "wrote $OUT (b1 killed at ${KILL_BACKEND_AT}s, s1 at ${KILL_STORE_AT}s)"