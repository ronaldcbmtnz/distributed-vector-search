# Experiment f2-rj07-partition-b

## Scope

- Scenario: `e1`.
- Fault: `partition:n4,n5|n1,n2,n3`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3997 |
| Errors | 3 (0.07%) |
| Partial search responses | 7 (0.35%) |
| search latency p50 (ms) | 40.509 |
| search latency p95 (ms) | 91.927 |
| search latency p99 (ms) | 120.185 |
| upsert latency p50 (ms) | 24.765 |
| upsert latency p95 (ms) | 139.886 |
| upsert latency p99 (ms) | 210.061 |
| Recall@10 vs exact ground truth | 0.996 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 316.581 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7776 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.767 s and recovered at t=18.154 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 679 | 263 | 416 | 1 | 3 | 34.121 | 181.655 |
| during | 2024 | 1115 | 909 | 2 | 4 | 47.166 | 208.785 |
| after | 1297 | 622 | 675 | 0 | 0 | 33.516 | 105.782 |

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
| s0 | n5 | 1.866 | 271 |
| s1 | n5 | 1.829 | 286 |
| s2 | n1 | 0.005 | 290 |
| s3 | n1 | 1.351 | 281 |
| s4 | n1 | 1.394 | 287 |
| s5 | n4 | 1.358 | 281 |
| s6 | n1 | 0.008 | 276 |
| s7 | n3 | 1.261 | 289 |

Maximum: 1.866 s.

### Recovery

- Nodes hit: n1, n2, n3, n4, n5; every replica ready 0.415 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 3 |
| `raft.leader_elected` | 3 |
| `raft.stepped_down` | 3 |
| `raft.truncated` | 6 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'check_quorum': 3}. Elections counted by Status: 3.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7776, 'timeout': 5}; reads: {'eventual': 152, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 152, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7005, 'not_found': 3, 'failed': 0}.
