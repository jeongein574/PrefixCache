#!/usr/bin/env bash
# crash one process from demo.sh, like ./scripts/kill.sh b2 or ./scripts/kill.sh s1
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
pid="$(cat "$ROOT/bin/logs/$1.pid")"
kill -9 "$pid" && echo "killed $1 (pid $pid)"