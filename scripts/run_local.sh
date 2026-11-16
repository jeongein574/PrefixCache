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

trap 'kill $(jobs -p) 2>/dev/null || true' EXIT
trap 'kill $(jobs -p) 2>/dev/null || true; exit 130' INT
trap 'kill $(jobs -p) 2>/dev/null || true; exit 143' TERM

mkdir -p "$ROOT/bin"
(
  cd "$ROOT/src"
  "$GO" build -o "$ROOT/bin/gateway" ./cmd/gateway
  "$GO" build -o "$ROOT/bin/backend" ./cmd/backend
)

BACKENDS=""
for i in $(seq 1 "$N"); do
  port=$((9000 + i))
  id="b${i}"
  "$ROOT/bin/backend" --addr ":${port}" --id "$id" &
  if [[ -n "$BACKENDS" ]]; then
    BACKENDS+=","
  fi
  BACKENDS+="${id}=127.0.0.1:${port}"
done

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

"$ROOT/bin/gateway" --addr ":${GATEWAY_PORT}" --policy "$POLICY" --backends "$BACKENDS" &

for _ in $(seq 1 50); do
  if (echo >/dev/tcp/127.0.0.1/"${GATEWAY_PORT}") >/dev/null 2>&1; then
    break
  fi
  sleep 0.05
done

echo "gateway http://127.0.0.1:${GATEWAY_PORT} policy=${POLICY} backends=${BACKENDS}"
wait
