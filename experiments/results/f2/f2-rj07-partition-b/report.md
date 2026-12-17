# Experiment f2-rj07-partition-b

## Scope

- Scenario: `e1`.
- Fault: `partition:n4,n5|n1,n2,n3`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `669e9b6eb03b8bd495acce262f9a555bca3a6a73-dirty`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3995 |
| Errors | 5 (0.12%) |
| Partial search responses | 8 (0.40%) |
| search latency p50 (ms) | 41.726 |
| search latency p95 (ms) | 91.367 |
| search latency p99 (ms) | 117.380 |
| upsert latency p50 (ms) | 22.846 |
| upsert latency p95 (ms) | 135.167 |
| upsert latency p99 (ms) | 194.576 |
| Recall@10 vs exact ground truth | 0.997 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 304.928 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7807 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.749 s and recovered at t=18.155 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 680 | 262 | 418 | 1 | 4 | 34.010 | 303.576 |
| during | 2113 | 1122 | 991 | 4 | 4 | 44.754 | 190.042 |
| after | 1207 | 616 | 591 | 0 | 0 | 33.196 | 99.788 |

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
- Faults: partition:n4,n5|n1,n2,n3; status `recovered`.
- Applied as: partition:n4,n5|n1,n2,n3.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n4 | 1.33 | 280 |
| s1 | n1 | 1.249 | 282 |
| s2 | n5 | 1.822 | 297 |
| s3 | n1 | 1.294 | 282 |
| s4 | n5 | 1.951 | 292 |
| s5 | n2 | 1.263 | 285 |
| s6 | n2 | 1.444 | 287 |
| s7 | n5 | 1.822 | 285 |

Maximum: 1.951 s.

### Recovery

- Nodes hit: n1, n2, n3, n4, n5; every replica ready 0.426 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 4 |
| `raft.leader_elected` | 4 |
| `raft.stepped_down` | 4 |
| `raft.truncated` | 8 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'check_quorum': 4}. Elections counted by Status: 4.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7807, 'timeout': 9}; reads: {'eventual': 144, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 144, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7004, 'not_found': 4, 'failed': 0}.
