#!/usr/bin/env bash
# send one chat turn through the gateway and show where its blocks came from
#   ./scripts/ask.sh conversation_name turns [g1|g2|g3]
set -euo pipefail
name="${1:-alice}"; turns="${2:-1}"; gw="${3:-g1}"
port=$((8079 + ${gw:1}))
sys="$(printf 'You are a helpful assistant. %.0s' $(seq 1 20))"
msgs="{\"role\":\"system\",\"content\":\"$sys\"}"
for t in $(seq 1 "$turns"); do
  msgs+=",{\"role\":\"user\",\"content\":\"$(printf '%-64s' "$name turn $t" | tr ' ' '.')\"}"
done
out="$(curl -sN -D - http://127.0.0.1:$port/v1/chat/completions \
  -H 'Content-Type: application/json' -d "{\"messages\":[$msgs]}" | tr -d '\r')"
mem=$(echo "$out" | sed -n 's/^X-Prefill-Memory: //p')
store=$(echo "$out" | sed -n 's/^X-Prefill-Store: //p')
recomp=$(echo "$out" | sed -n 's/^X-Prefill-Recomputed: //p')
from=$(echo "$out" | grep -o '"content":" *b[0-9]*:' | grep -o 'b[0-9]*' | head -1 || true)
echo "$gw backend=$from  memory=$mem store=$store recomputed=$recomp"
