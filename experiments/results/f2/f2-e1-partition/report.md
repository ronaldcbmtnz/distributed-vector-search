# Experiment f2-e1-partition

## Scope

- Scenario: `e1`.
- Fault: `partition:n1,n2|n3,n4,n5`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `17bb4473b2bcbb405488cbd8165bb56d34c4c2c3-dirty`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3998 |
| Errors | 2 (0.05%) |
| Partial search responses | 28 (1.40%) |
| search latency p50 (ms) | 34.212 |
| search latency p95 (ms) | 145.269 |
| search latency p99 (ms) | 303.210 |
| upsert latency p50 (ms) | 6.384 |
| upsert latency p95 (ms) | 59.076 |
| upsert latency p99 (ms) | 2530.159 |
| Recall@10 vs exact ground truth | 0.989 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 304.944 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7810 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.762 s and recovered at t=18.138 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 662 | 280 | 382 | 2 | 2 | 33.180 | 146.708 |
| during | 1292 | 1110 | 182 | 0 | 26 | 35.650 | 304.368 |
| after | 2046 | 610 | 1436 | 0 | 0 | 6.581 | 89.923 |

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
- Faults: partition:n1,n2|n3,n4,n5; status `recovered`.
- Applied as: partition:n1,n2|n3,n4,n5.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 6.588 | 306 |
| s1 | n1 | 6.645 | 307 |
| s2 | n2 | 5.077 | 300 |
| s3 | n2 | 6.851 | 304 |
| s4 | n3 | 0.129 | 259 |
| s5 | n1 | 6.98 | 257 |
| s6 | n1 | 6.593 | 296 |
| s7 | n1 | 7.046 | 298 |

Maximum: 7.046 s.

### Recovery

- Nodes hit: n1, n2, n3, n4, n5; every replica ready 1.392 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 7 |
| `raft.leader_elected` | 7 |
| `raft.stepped_down` | 7 |
| `raft.truncated` | 4 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'check_quorum': 7}. Elections counted by Status: 7.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7810, 'timeout': 2}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7007, 'not_found': 1, 'failed': 0}.
