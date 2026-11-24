#!/usr/bin/env bash
# Run random and cache-aware, each with the store off and on.
# Prints one JSON line per request, then a summary line, for each mode.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${GATEWAY_PORT:-18080}"
OUT="${OUT:-$ROOT/bin/compare.txt}"
CONV="${CONV:-32}"
TURNS="${TURNS:-4}"
RATE="${RATE:-10}"
PROMPTS="${PROMPTS:-8}"
POLICIES="${POLICIES:-random least-loaded cache-aware}"
LABEL="${LABEL:-}"
mkdir -p "$ROOT/bin"
: >"$OUT"

# wait_port returns once something is accepting TCP connections on port.
wait_port() {
  local port="$1"
  for _ in $(seq 1 100); do
    if (echo >/dev/tcp/127.0.0.1/"${port}") >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

for store in 0 1; do
  for policy in $POLICIES; do
    echo "=== ${LABEL:+$LABEL }policy=${policy} store=${store} ===" | tee -a "$OUT"
    log="$ROOT/bin/run-${policy}-${store}.log"
    STORE="$store" POLICY="$policy" GATEWAY_PORT="$PORT" N=4 \
      "$ROOT/scripts/run_local.sh" >"$log" 2>&1 &
    pid=$!
    if ! wait_port "$PORT"; then
      echo "gateway did not start; see $log" >&2
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      exit 1
    fi
    "$ROOT/bin/loadgen" --url "http://127.0.0.1:${PORT}/v1/chat/completions" \
      --conversations "$CONV" --turns "$TURNS" --rate "$RATE" --prompts "$PROMPTS" | tee -a "$OUT"
    kill -TERM "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    sleep 2
  done
done

echo "wrote $OUT"
