#!/usr/bin/env bash
# full system for the demo: 3 store nodes, 4 backends, 3 gateways, all in swim
#   ./scripts/demo.sh            (ctrl+c stops everything)
# kill one piece from another terminal with ./scripts/kill.sh b2, s1 or g1
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/bin"
LOGS="$ROOT/bin/logs"
mkdir -p "$BIN" "$LOGS"

trap 'kill $(jobs -p) 2>/dev/null; cat "$LOGS"/*.pid 2>/dev/null | xargs kill 2>/dev/null || true' EXIT
trap 'exit 130' INT TERM

(cd "$ROOT/src" && for c in gateway backend storenode loadgen; do go build -o "$BIN/$c" ./cmd/$c; done)

STORES="127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
for i in 1 2 3; do
  "$BIN/storenode" --addr "127.0.0.1:700$i" --limit-mb 512 --seeds "$STORES" >"$LOGS/s$i.log" 2>&1 &
  echo $! >"$LOGS/s$i.pid"
done
sleep 0.5

GATEWAY_SWIM="127.0.0.1:8080,127.0.0.1:8081,127.0.0.1:8082"
STORE_ARG="$STORES"
if [[ -n "${NO_STORE:-}" ]]; then
  STORE_ARG=""
fi

BACKENDS=""
for i in 1 2 3 4; do
  "$BIN/backend" --addr "127.0.0.1:900$i" --id "b$i" --memory-kb "${MEMORY_KB:-1024}" \
    --store "$STORE_ARG" --gateway http://127.0.0.1:8080 \
    --swim "127.0.0.1:900$i" --swim-seed "$GATEWAY_SWIM" >"$LOGS/b$i.log" 2>&1 &
  echo $! >"$LOGS/b$i.pid"
  BACKENDS+="${BACKENDS:+,}b$i=127.0.0.1:900$i"
done
sleep 0.5

echo "$BACKENDS" >"$LOGS/backends"
for i in 1 2 3; do
  port=$((8079 + i))
  peers=""
  for j in 1 2 3; do
    [[ $j == "$i" ]] || peers+="${peers:+,}http://127.0.0.1:$((8079 + j))"
  done
  "$BIN/gateway" --addr "127.0.0.1:$port" --policy "${POLICY:-cache-aware}" \
    --backends "$BACKENDS" --swim "127.0.0.1:$port" --peers "$peers" >"$LOGS/g$i.log" 2>&1 &
  echo $! >"$LOGS/g$i.pid"
done
sleep 1

echo "running: gateways g1-g3 :8080-8082, backends b1-b4 :9001-9004, stores s1-s3 :7001-7003"


echo "logs in $LOGS, ctrl+c to stop"
wait