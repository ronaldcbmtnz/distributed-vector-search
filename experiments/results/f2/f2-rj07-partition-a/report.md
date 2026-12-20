# Experiment f2-rj07-partition-a

## Scope

- Scenario: `e1`.
- Fault: `partition:n1,n2|n3,n4,n5`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3998 |
| Errors | 2 (0.05%) |
| Partial search responses | 7 (0.35%) |
| search latency p50 (ms) | 39.012 |
| search latency p95 (ms) | 91.695 |
| search latency p99 (ms) | 114.810 |
| upsert latency p50 (ms) | 27.240 |
| upsert latency p95 (ms) | 135.506 |
| upsert latency p99 (ms) | 180.888 |
| Recall@10 vs exact ground truth | 0.997 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 306.711 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7786 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.791 s and recovered at t=18.196 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 671 | 261 | 410 | 1 | 4 | 33.666 | 303.306 |
| during | 2117 | 1129 | 988 | 1 | 3 | 46.313 | 172.525 |
| after | 1212 | 610 | 602 | 0 | 0 | 34.138 | 114.343 |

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
| s0 | n3 | 0.104 | 283 |
| s1 | n5 | 0.028 | 287 |
| s2 | n4 | 0.201 | 255 |
| s3 | n5 | 0.18 | 282 |
| s4 | n1 | 1.239 | 314 |
| s5 | n1 | 1.232 | 279 |
| s6 | n3 | 0.16 | 281 |
| s7 | n1 | 1.793 | 293 |

Maximum: 1.793 s.

### Recovery

- Nodes hit: n1, n2, n3, n4, n5; every replica ready 0.422 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 3 |
| `raft.leader_elected` | 3 |
| `raft.stepped_down` | 3 |
| `raft.truncated` | 2 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'check_quorum': 3}. Elections counted by Status: 3.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7786, 'timeout': 4}; reads: {'eventual': 160, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 160, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7007, 'not_found': 1, 'failed': 0}.
