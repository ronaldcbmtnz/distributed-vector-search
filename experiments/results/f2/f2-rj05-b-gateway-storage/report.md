# Experiment f2-rj05-b-gateway-storage

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s1/storage, proc-kill:follower:s1/gateway`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3987 |
| Errors | 13 (0.33%) |
| Partial search responses | 54 (2.70%) |
| search latency p50 (ms) | 41.132 |
| search latency p95 (ms) | 119.276 |
| search latency p99 (ms) | 515.616 |
| upsert latency p50 (ms) | 23.791 |
| upsert latency p95 (ms) | 82.946 |
| upsert latency p99 (ms) | 301.943 |
| Recall@10 vs exact ground truth | 0.974 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 37 (slowest search 709.234 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7814 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.224 s and recovered at t=13.18 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 516 | 194 | 322 | 0 | 0 | 34.037 | 251.270 |
| during | 1590 | 642 | 948 | 13 | 23 | 36.654 | 566.458 |
| after | 1894 | 1164 | 730 | 0 | 31 | 37.782 | 450.369 |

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
- Faults: proc-kill:leader:s1/storage, proc-kill:follower:s1/gateway; status `recovered`.
- Applied as: proc-kill:n3/storage, proc-kill:n1/gateway.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 0.215 | 322 |
| s1 | n3 | 1.227 | 273 |
| s2 | n1 | 0.134 | 329 |
| s3 | n5 | 0.041 | 297 |
| s4 | n5 | 0.067 | 304 |
| s5 | n4 | 0.186 | 288 |
| s6 | n3 | 1.268 | 280 |
| s7 | n1 | 0.104 | 318 |

Maximum: 1.268 s.

### Recovery

- Nodes hit: n3; every replica ready 1.043 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 2 |
| `raft.leader_elected` | 2 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 8 |
| `replica.not_ready` | 8 |

Step-downs by reason: none. Elections counted by Status: 2.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7814, 'timeout': 19}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6995, 'not_found': 13, 'failed': 0}.
