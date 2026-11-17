# P3 Sprint Summary Template

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | 1 |
|---|---|
| **Partner 1** | Ein Jeong, einj |
| **Partner 2** | Eugene Hwang, eugenehw |
| **Commit summarized** | 912710c |

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

| **Goal** | **Status** |
|---|---|
| Single gateway: radix tree over chained block keys | Done |
| Single gateway: cache-aware, least-loaded, and round-robin | Done |
| Single gateway: proxy and retry | Done |
| Mock LLM backend: local block LRU | Done |
| Mock LLM backend: prefill-cost model | Done |
| Mock LLM backend: streamed output | Done |
| Mock LLM backend: eviction events | Partial |
| Mock LLM backend: ground-truth counters | Done |
| Block store: consistent-hash ring with virtual nodes | Done |
| Block store: Put, Get, LongestPrefix with replication factor 2 on a static membership | Done |
| Block store: backends fetch or recompute | Done |
| Fault-injecting transport | Partial |
| Load generator | Partial |
| First TTFT and hit-rate comparison for all four caching modes | Done |

*For any goal not done, say briefly why and what you will do about it.*

Eviction events have not been added since the CRDT index has not been implemented yet (TBD in Sprint 2). The transport has drop, delay, bandwidth cap and partition, but not duplicate or reorder yet since they only affect gossip messages, which are again under the scope of Sprint 2. The load generator sends one request at a time, so least-loaded and cache-aware came out the same in the first comparison. In sprint 2, concurrent Poisson arrivals and Zipf will be added.

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*

In terms of design decisions, we decided to split prompts into 64-character blocks, with chained keys so that a match on block i means blocks 1 to i also match. The blocks package is used in both the gateway and cache so the keys can match across all components. Store nodes keep blocks with an LRU limit since evicted blocks can be recomputed any time. Every block is stored on 2 nodes and it uses a hash ring with 64 virtual nodes. This is to avoid losing data after crash, and the virtual nodes keep load even when a node is added. In the client, a dead node, timeout or bad checksum are all returned as a miss to prevent waiting or returning bad data. 

One change from the proposal is that checksum verification was initially marked as part of Sprint 2 but has already been implemented during this sprint, since the client needs it to fall back to the backup copy safely.
Random stays alongside round-robin. Round-robin is the proposal's third policy and cycles through backends in configured order. Random ignores load and cache and picks uniformly, so it is the baseline the other policies are compared against.

Our remaining parts of core component include SWIM membership and store rebalancing when nodes join or leave, which will be completed in Sprint 2. 

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*

Our tests follow the failure model we created as part of the design doc:

| Failure | Spec | Test |
|---|---|---|
| Messages dropped, delayed, duplicated, reordered | S2, S3, S5 | drop 30% of store messages, no wrong data. gossip TBD in Sprint 2 |
| Partition between gateways | S1, S2, S5 | Sprint 2 |
| Backend crashes | S1, S6 | Sprint 2 |
| Backend restarts with an empty cache | S3, S4 | Sprint 2 |
| Gateway crashes and restarts | S5 | Sprint 2 |
| Backend dies before first token | S1 | gateway retries the next backend (`TestRetryBeforeFirstToken`); no switch after the first body byte (`TestNoRetryAfterFirstByte`) |
| One store node crashes | K3, K4 | kill 1 node, get all blocks from backups |
| Backend can't reach the store | K4, K5 | cut off the whole store, backend recomputes and gets the same result |
| Corrupted block in transit | K1 | send a block with a bad checksum, not saved by node |
| Store node joins or leaves | K6 | add a 6th node to 5, ~16% of blocks change owner |

The test cases cause the failure using the fault transport (drop, delay, partition). The test results are compared against expected bytes so wrong data would fail. All tests pass with the race detector (go test -race ./...). 

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*

These numbers are from one sequential pass of `./scripts/compare.sh` (16 conversations, 4 turns) summarized by `python3 scripts/summarize.py`. The load generator sends one request at a time. Almost every block was served from a backend's local cache, so the store recorded no hits in this run. Concurrent Poisson arrivals are Sprint 2.

| Mode | p50 (ms) | p99 (ms) | Local hit | Store hit | Recomputed |
|---|---|---|---|---|---|
| random, no store | 1 | 43 | 99% | 0% | 10 |
| least-loaded, no store | 2 | 65 | 99% | 0% | 6 |
| cache-aware, no store | 2 | 23 | 99% | 0% | 5 |
| random, store | 2 | 23 | 100% | 0% | 3 |
| least-loaded, store | 1 | 42 | 99% | 0% | 4 |
| cache-aware, store | 0 | 41 | 99% | 0% | 5 |

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*

We have not started yet. Our plan is to implement a chat CLI and a live view that show where blocks come from and the mapping between request and backend. Fault tolerance will be shown by killing a store node and a backend during the presentation, which ideally should show the same result, with only a slight increase in TTFT.

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|
| Ein | KV cache (block keys, LRU, hash ring, store nodes, client, backend prefill), fault transport, fault tests, benchmark summary script |
| Eugene | Gateway: chained-key radix tree, cache-aware, least-loaded, round-robin, and random policies, streaming proxy with retry before the first token. Mock backend HTTP server wired to prefill. Load generator that replays a shared prefix and records TTFT |

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
| SWIM membership with suspicion and incarnations, shared by all components | Both |
| Replicated index: observed-remove set with version vectors | Eugene |
| Gossip anti-entropy with deltas, gateway catch-up, incarnation fencing | Eugene |
| Store rebalancing on join and leave | Ein |
| Checksum verification | Ein (done) |
| History checker for S1-S7 and K1-K6 | Both |
| Tests for gateway crashes, partitions, and concurrent add/evict | Ein |
| Tests for store and backend crashes and partitions | Eugene |
| Eviction events from backends to gateways| Eugene |
| Duplicate and reorder faults in the transport | Ein |
| Concurrent Poisson arrivals and Zipf in the load generator | Eugene |

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?*

The main Sprint 2 risk is the replicated index and SWIM membership, which the retry path and the store do not depend on yet. If time runs short we will cut duplicate/reorder faults and the long churn run before cutting membership or the index, since those are what the safety properties are about.