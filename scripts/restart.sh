#!/usr/bin/env bash
# bring back a killed process with the same flags as demo.sh, like ./scripts/restart.sh b1 or ./scripts/restart.sh s2
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/bin"
LOGS="$ROOT/bin/logs"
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
      --swim "127.0.0.1:900$i" --swim-seed 127.0.0.1:8080 >>"$LOGS/$name.log" 2>&1 &
    ;;
  s[1-3])
    nohup "$BIN/storenode" --addr "127.0.0.1:700$i" --limit-mb 512 --seeds "$STORES" >>"$LOGS/$name.log" 2>&1 &
    ;;
  *)
    echo "usage: $0 b1..b4 or s1..s3" >&2
    exit 1
    ;;
esac
echo $! >"$LOGS/$name.pid"
echo "restarted $name (pid $!), empty cache and new incarnation"