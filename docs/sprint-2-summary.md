# P3 Sprint Summary Template

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | 2 |
|---|---|
| **Partner 1** | Ein Jeong, einj |
| **Partner 2** | Eugene Hwang, eugenehw |
| **Commit summarized** | 247a7c4 |

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

| **Goal** | **Status** |
|---|---|
| SWIM membership with suspicion and incarnations, shared by all components | Done |
| Replicated index: observed-remove set with version vectors | Done |
| Gossip anti-entropy, gateway catch-up, incarnation fencing | Partial. Deltas, Exchange, and incarnation fencing are in. Gateways do not exchange at runtime. |
| Store rebalancing on join and leave | Done |
| Checksum verification | Done (Sprint 1) |
| History checker | Partial (K1, K2, K3, K5 done, S checks need the index) |
| Tests for gateway crashes, partitions, and concurrent add/evict | Not done |
| Tests for store and backend crashes and partitions | Done. Store tests were already in. Backend death and gateway-backend partition are in. |
| Mock LLM backend: eviction events (from Sprint 1) | Done. An eviction drops that key from the gateway index. |
| Fault-injecting transport: duplicate and reorder (from Sprint 1) | Done |
| Load generator: Poisson arrivals and Zipf (from Sprint 1) | Done |

*For any goal not done, say briefly why and what you will do about it.*

Following the Sprint 1 feedback, the history checker only covers safety properties, and timing properties (K6, S5, S6) are measured in tests and benchmarks instead. The S checks and the gateway tests depend on the replicated index, so they are moved to the final sprint.

The index, live-backend routing, and eviction notices are on main. A restarted gateway still does not catch up from its peer. That, and the S checks in the history checker, are left for the final sprint.

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*

In terms of design decisions, SWIM runs over UDP and each message contains the full member list of the sender. Given that our cluster is small, this was actually simpler than just sending the deltas. A node uses its start time as its incarnation, so if it restarts it will always have a higher incarnation and the gateway can use that for fencing. All the members have a role (store, backend or gateway) so all the components can be in the same cluster. When the store members change, each store node sends its blocks to their new owners and deletes the ones it no longer owns. That way a new node only gets about 1/N of the blocks, and after a crash every block ends up with 2 copies again.

One change from the proposal is how we read K3. We only count a miss as a violation if a replica returns not found, since a timeout under load is still an allowed miss under K4.

The prefix index is an observed-remove set of (backend, incarnation, block key). A remove drops the dots and keeps the version vector, so there is no per-entry tombstone. A higher incarnation drops that backend's older entries, and a merge does not bring them back. An exchange sends dots the peer has not seen, not the full state. Dots a newer counter would cover are included, so the merge does not treat them as removals. Gateways and backends now join SWIM, and the gateway routes only to live backends. Wiring two gateways to run this exchange is the remaining index work.

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*

Our tests follow the failure model from the proposal:

| Failure | Spec | Test |
|---|---|---|
| Messages dropped, delayed, duplicated, reordered | S2, S3, S5, K1 | drop 30% of store messages, no bad data. Index exchange is tested without packet loss (TestDeltaToEmptyPeer, TestEmptyReplicaCatchesUp). |
| Partition between gateways | S1, S2, S5 | Not done. TestPartitionHealReturnsBackend cuts one backend off the gateway, then heals it. |
| Backend crashes | S1, S6 | SWIM marks it dead in ~0.4s. TestDeadBackendIsNotRouted serves the request from the other backend. |
| Backend restarts with an empty cache | S3, S4 | SWIM assigns a new incarnation. TestOldIncarnationDoesNotReturn and TestLearnDropsOldPrefix drop the old prefix. |
| Gateway crashes and restarts | S5 | Not done. Exchange matches two index values. Gateways do not run it. |
| Backend fails before first token | S1 | gateway retries the next backend |
| Concurrent add and evict | S2, S3 | final sprint |
| One store node crashes | K3, K4, K5 | kill 1 node, get all blocks from backups, blocks get copied again |
| Backend to store partition | K4, K5 | cut off the whole store, backend recomputes, same result |
| Corrupted block in transit | K1, K5 | bad checksum rejected |
| Store node joins or leaves | K2, K6 | add a 4th node to 3, ~26% of copies move |
| Random faults | K1, K2, K3, K5 | crash then 20% drops and delays, no violations in ~1900 events |

We also added a history checker which logs store and backend events during a test and then checks K1, K2, K3 and K5 at the end. We've tested the checker itself by introducing some artificial bugs (e.g. a node returning corrupted data, a node forgetting blocks) and it caught both. All tests pass with the race detector (go test -race ./...).

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*

These numbers are from one run of `./scripts/sweep.sh` (32 conversations, 4 turns, Poisson arrivals, 8 system prompts selected via Zipf), summarized by `python3 scripts/summarize.py bin/sweep.txt`. With a large cache, cache-aware recomputes less than least-loaded (216 vs 290), and with the store both drop to 184 (which is the number of blocks that no backend had seen before). With a small cache (64KB), the store takes p50 from around 200ms down to 25ms.

| Cache | Mode | p50 (ms) | p99 (ms) | Local hit | Store hit | Recomputed |
|---|---|---|---|---|---|---|
| 1024 KB | least-loaded, no store | 22 | 187 | 78% | 0% | 290 |
| 1024 KB | cache-aware, no store | 22 | 186 | 84% | 0% | 216 |
| 1024 KB | least-loaded, store | 23 | 191 | 80% | 7% | 184 |
| 1024 KB | cache-aware, store | 23 | 191 | 84% | 2% | 184 |
| 64 KB | least-loaded, no store | 202 | 243 | 21% | 0% | 1056 |
| 64 KB | cache-aware, no store | 185 | 243 | 32% | 0% | 920 |
| 64 KB | least-loaded, store | 25 | 191 | 20% | 67% | 184 |
| 64 KB | cache-aware, store | 25 | 192 | 27% | 60% | 184 |

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*

Not started. The presentation will show one gateway avoiding a dead backend and dropping a prefix after an eviction.

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|
| Ein | SWIM membership, store rebalancing, dup/reorder faults, history checker and fault test, load generator updates, cache size benchmark |
| Eugene | Observed-remove prefix index, cache routing from it, incarnation fencing, index deltas and empty-replica catch-up, SWIM routing to live backends, backend death and partition tests, eviction notices |

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
| Run the index exchange between gateway processes, including catch-up after a gateway restart | Eugene |
| Concurrent add/evict test | Ein |
| Add S safety checks to the history checker | Eugene |
| Random fault runs that mix all faults | Both |
| Store benchmarks (latency vs block size, throughput vs number of nodes) | Ein |
| SWIM detection time vs packet loss, recovery after a store crash | Ein |
| Gossip convergence time, cost of 1, 3 and 5 gateways | Eugene |
| Demo, write-up and presentation | Both |

If we run out of time we will cut the long churn run (S7), the index accuracy and the fetch vs recompute benchmark and just focus on the safety tests and the demo.

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?*

Gateway processes do not run the index exchange yet, so a gateway restart does not catch up. We will wire that before adding the S checks.