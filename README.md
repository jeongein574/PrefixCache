# FALL2026-P3: Cache-Aware LLM Routing Gateway with a Distributed KV Cache

Ein Jeong (einj), Eugene Hwang (eugenehw)

## Summary
LLM servers can skip re-computing a prompt prefix that they have already seen. We distribute this across a cluster.

- A gateway sends each request on to the backend which is most likely to have its prefix cached (using a radix tree over block keys). If that backend is significantly busier it instead picks the least loaded one.
- Backends which miss a prefix fetch the blocks from a shared store rather than recompute them. Each block is stored on 2 nodes as picked by a consistent hash ring and moves to new owners when store nodes join or leave.
- The prompts are broken into 64 character blocks with chained keys so a match on block i implies that blocks 1 to i all match.
- All the processes are in a single SWIM cluster so dead nodes are detected and the old index entries of a restarted backend are simply dropped.
- Gateways and backends share one SWIM cluster and store nodes have their own cluster so dead nodes are detected and the old index entries for a backend that has restarted are simply dropped.
- The prefix index is an observed-remove set so the replicas can merge in any order. Gateways gossip it to each other, so a restarted gateway catches up from its peers.
- Caching only has an effect on speed. A miss just means the backend recomputes and the output is the same.

The spec is in the proposal in docs/.
 
## Demo
 
From the repo root. 

Terminal 1:
```
./scripts/demo.sh
```
This starts 3 store nodes, 4 backends and 3 gateways (g1, g2, g3) on localhost.

Terminal 2:
```
./scripts/ask.sh demo 1     # turn 1 of a chat called demo
./scripts/ask.sh demo 2     # same backend, blocks from memory
./scripts/kill.sh b1        # crash that backend
./scripts/ask.sh demo 3     # another backend, blocks from the store
./scripts/kill.sh s2        # crash a store node
./scripts/ask.sh demo 4     # still works off the backup copies
./scripts/restart.sh b1     # b1 comes back empty with a new incarnation
./scripts/ask.sh demo 5     # still not sent to b1, its old entries were dropped
```

Gateways (`ask.sh` goes through g1 unless you pass g2 or g3):
```

./scripts/ask.sh chat 1 g1  # new chat through g1
sleep 1                     # wait for gossip
./scripts/ask.sh chat 2 g2  # g2 sends it to the same backend, it got g1's index by gossip
./scripts/kill.sh g1        # crash g1
./scripts/restart.sh g1     # g1 comes back with an empty index
sleep 1                     # let it catch up from g2 and g3
./scripts/ask.sh chat 3 g1  # still the same backend
```

## Tests
 
```
cd src
go test -race ./...
```
Tests are next to the code as `*_test.go`.
 
## Benchmarks
 
```
./scripts/sweep.sh && python3 scripts/summarize.py bin/sweep.txt   # caching modes
./scripts/recovery.sh                                              # backend and store crash under load
cd src && go run ./cmd/storebench                                  # store latency and throughput
cd src && go run ./cmd/swimbench                                   # SWIM detection vs packet loss
```

## Structure
 
```
src/
  cmd/
    gateway/      gateway process
    backend/      mock LLM backend
    storenode/    store node process
    loadgen/      load generator
    storebench/   store benchmark
    swimbench/    SWIM benchmark
  internal/
    blocks/       chained block keys
    chat/         chat request parsing
    gateway/      radix tree, policies, proxy, gossip
    index/        replicated prefix index
    backend/      prefill and HTTP server
    kvstore/      hash ring, store nodes, client
    lru/          byte limited LRU
    membership/   SWIM
    transport/    fault injection
    history/      history checker
scripts/          demo and benchmarks
docs/             proposal and sprint summaries
```