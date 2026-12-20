# Experiment f2-rj05-e-two-nodes

## Scope

- Scenario: `e1`.
- Fault: `node-kill:n1, node-kill:n2`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `212347be7fc47f0e44a6c9659383df9a1e5a23d3`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3970 |
| Errors | 30 (0.75%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 39.871 |
| search latency p95 (ms) | 97.031 |
| search latency p99 (ms) | 123.852 |
| upsert latency p50 (ms) | 27.869 |
| upsert latency p95 (ms) | 104.431 |
| upsert latency p99 (ms) | 185.322 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 177.913 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7806 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.283 s and recovered at t=12.46 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 593 | 228 | 365 | 4 | 0 | 33.088 | 130.168 |
| during | 1508 | 649 | 859 | 26 | 0 | 44.731 | 185.117 |
| after | 1899 | 1123 | 776 | 0 | 0 | 35.369 | 115.575 |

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
- Faults: node-kill:n1, node-kill:n2; status `recovered`.
- Applied as: node-kill:n1, node-kill:n2.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n2 | 0.979 | 298 |
| s1 | n5 | 0.178 | 311 |
| s2 | n1 | 1.361 | 289 |
| s3 | n1 | 1.92 | 270 |
| s4 | n3 | 0.229 | 302 |
| s5 | n1 | 1.384 | 293 |
| s6 | n1 | 1.413 | 284 |
| s7 | n4 | 0.169 | 315 |

Maximum: 1.92 s.

### Recovery

- Nodes hit: n1, n2; every replica ready 1.791 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 5 |
| `raft.leader_elected` | 5 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 16 |
| `replica.not_ready` | 16 |

Step-downs by reason: none. Elections counted by Status: 5.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7806, 'timeout': 51}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6981, 'not_found': 27, 'failed': 0}.
