# Experiment f2-review-e-1

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0, node-kill:follower:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3974 |
| Errors | 26 (0.65%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 40.671 |
| search latency p95 (ms) | 71.510 |
| search latency p99 (ms) | 94.511 |
| upsert latency p50 (ms) | 32.399 |
| upsert latency p95 (ms) | 82.857 |
| upsert latency p99 (ms) | 147.375 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 156.818 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7701 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.291 s and recovered at t=12.452 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 541 | 225 | 316 | 4 | 0 | 34.505 | 128.281 |
| during | 1756 | 866 | 890 | 22 | 0 | 42.583 | 145.622 |
| after | 1703 | 909 | 794 | 0 | 0 | 36.514 | 89.832 |

Per-second series: `client/timeline.csv`.

Latency percentiles use every recorded operation latency, including errors. Error percentage uses all operations as its denominator; partial percentage uses only search attempts. Recall averages per-search intersection with exact ground-truth IDs over k; failed searches contribute zero. Recall is `n/a` for workloads without searches.

## Artifacts

- `run.json`: parameters, seed, commit, target, status, and server log source.
- `client/latencies.csv`: one row per attempt; invocation/response times are monotonic seconds.
- `client/history-*.jsonl`: SDK request histories.
- `client/e3_observations.jsonl`: E3 GET snapshots, when applicable.
- `faults.jsonl`: fault request/application/recovery events, when applicable.
- `status_before.json`, `status_after.json`, `metrics_before.json`, `metrics_after.json`.
- `logs/*.jsonl`: runner events and collected Ray server logs, when available.
- `dataset/demo/`: generated data and exact ground truth used by this run.

## Phase 2 (native cluster)

- Gateways: http://127.0.0.1:8081, http://127.0.0.1:8082, http://127.0.0.1:8083, http://127.0.0.1:8084, http://127.0.0.1:8085 (SDK failover, 3 retries).
- Faults: node-kill:leader:s0, node-kill:follower:s0; status `recovered`.
- Applied as: node-kill:n3, node-kill:n1.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n3 | 1.218 | 263 |
| s1 | n5 | 0.234 | 316 |
| s2 | n3 | 1.321 | 283 |
| s3 | n3 | 1.388 | 282 |
| s4 | n3 | 1.14 | 280 |
| s5 | n1 | 1.258 | 300 |
| s6 | n1 | 1.245 | 283 |
| s7 | n1 | 1.482 | 302 |

Maximum: 1.482 s.

### Recovery

- Nodes hit: n1, n3; every replica ready 2.21 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 7 |
| `raft.leader_elected` | 7 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 1 |
| `replica.ready` | 16 |
| `replica.not_ready` | 16 |

Step-downs by reason: none. Elections counted by Status: 7.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7701, 'timeout': 52}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6983, 'not_found': 25, 'failed': 0}.
