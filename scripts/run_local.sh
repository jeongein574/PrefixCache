#!/usr/bin/env bash
# Start N mock backends and one random-routing gateway.
#   N=4 ./scripts/run_local.sh
# Then, from another terminal:
#   curl -N http://127.0.0.1:8080/v1/chat/completions \
#     -H 'Content-Type: application/json' \
#     -d '{"messages":[{"role":"user","content":"hello"}]}'
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
GO="${GO:-/usr/local/go/bin/go}"
N="${N:-4}"
POLICY="${POLICY:-random}"
GATEWAY_PORT="${GATEWAY_PORT:-8080}"
RECOMPUTE_COST="${RECOMPUTE_COST:-20ms}"
MEMORY_MB="${MEMORY_MB:-64}"
MEMORY_KB="${MEMORY_KB:-0}"
LOAD_MARGIN="${LOAD_MARGIN:-2}"
STORE="${STORE:-0}"

trap 'kill $(jobs -p) 2>/dev/null || true' EXIT
trap 'kill $(jobs -p) 2>/dev/null || true; exit 130' INT
trap 'kill $(jobs -p) 2>/dev/null || true; exit 143' TERM

mkdir -p "$ROOT/bin"
(
  cd "$ROOT/src"
  "$GO" build -o "$ROOT/bin/gateway" ./cmd/gateway
  "$GO" build -o "$ROOT/bin/backend" ./cmd/backend
  "$GO" build -o "$ROOT/bin/storenode" ./cmd/storenode
  "$GO" build -o "$ROOT/bin/loadgen" ./cmd/loadgen
)

STORE_ADDRS=""
if [[ "$STORE" == "1" ]]; then
  STORE_ADDRS="127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
  for i in 1 2 3; do
    "$ROOT/bin/storenode" --addr "127.0.0.1:$((7000 + i))" --limit-mb 512 --seeds "$STORE_ADDRS" &
  done
  # Wait until each store accepts TCP before backends start writing to it.
  for i in 1 2 3; do
    port=$((7000 + i))
    for _ in $(seq 1 50); do
      if (echo >/dev/tcp/127.0.0.1/"${port}") >/dev/null 2>&1; then
        break
      fi
      sleep 0.05
    done
  done
fi

BACKENDS=""
for i in $(seq 1 "$N"); do
  port=$((9000 + i))
  id="b${i}"
  if [[ -n "$STORE_ADDRS" ]]; then
    "$ROOT/bin/backend" --addr ":${port}" --id "$id" --recompute-cost "$RECOMPUTE_COST" --memory-mb "$MEMORY_MB" --memory-kb "$MEMORY_KB" --store "$STORE_ADDRS" &
  else
    "$ROOT/bin/backend" --addr ":${port}" --id "$id" --recompute-cost "$RECOMPUTE_COST" --memory-mb "$MEMORY_MB" --memory-kb "$MEMORY_KB" &
  fi
  if [[ -n "$BACKENDS" ]]; then
    BACKENDS+=","
  fi
  BACKENDS+="${id}=127.0.0.1:${port}"
done

# Do not start the gateway until every backend answers /health.
for i in $(seq 1 "$N"); do
  port=$((9000 + i))
  ready=0
  for _ in $(seq 1 50); do
    if curl -sf "http://127.0.0.1:${port}/health" >/dev/null; then
      ready=1
      break
    fi
    sleep 0.1
  done
  if [[ "$ready" -ne 1 ]]; then
    echo "backend b${i} did not become healthy on :${port}" >&2
    exit 1
  fi
done

"$ROOT/bin/gateway" --addr ":${GATEWAY_PORT}" --policy "$POLICY" --load-margin "$LOAD_MARGIN" --backends "$BACKENDS" &

for _ in $(seq 1 50); do
  if (echo >/dev/tcp/127.0.0.1/"${GATEWAY_PORT}") >/dev/null 2>&1; then
    break
  fi
  sleep 0.05
done

echo "gateway http://127.0.0.1:${GATEWAY_PORT} policy=${POLICY} store=${STORE} backends=${BACKENDS}"
wait
