#!/usr/bin/env bash
# bring back a killed process with the same flags as demo.sh, like ./scripts/restart.sh b1, s2 or g1
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/bin"
LOGS="$ROOT/bin/logs"
GATEWAY_SWIM="127.0.0.1:8080,127.0.0.1:8081,127.0.0.1:8082"
STORES="127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
STORE_ARG="$STORES"
if [[ -n "${NO_STORE:-}" ]]; then
  STORE_ARG=""
fi

name="$1"
i="${name:1}"
case "$name" in
  b[1-4])
    nohup "$BIN/backend" --addr "127.0.0.1:900$i" --id "$name" --memory-kb "${MEMORY_KB:-1024}" \
      --store "$STORE_ARG" --gateway http://127.0.0.1:8080 \
      --swim "127.0.0.1:900$i" --swim-seed "$GATEWAY_SWIM" >>"$LOGS/$name.log" 2>&1 &
    ;;
  s[1-3])
    nohup "$BIN/storenode" --addr "127.0.0.1:700$i" --limit-mb 512 --seeds "$STORES" >>"$LOGS/$name.log" 2>&1 &
    ;;
  g[1-3])
    port=$((8079 + i))
    peers=""
    for j in 1 2 3; do
      [[ $j == "$i" ]] || peers+="${peers:+,}http://127.0.0.1:$((8079 + j))"
    done
    nohup "$BIN/gateway" --addr "127.0.0.1:$port" --policy "${POLICY:-cache-aware}" \
      --backends "$(cat "$LOGS/backends")" --swim "127.0.0.1:$port" --peers "$peers" >>"$LOGS/$name.log" 2>&1 &
    ;;
  *)
    echo "usage: $0 b1..b4, s1..s3 or g1..g3" >&2
    exit 1
    ;;
esac
echo $! >"$LOGS/$name.pid"
echo "restarted $name (pid $!), starts empty"