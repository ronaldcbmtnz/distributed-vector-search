# Experiment f2-e2-netem

## Scope

- Scenario: `e2`.
- Fault: `netem:n2;delay_ms=200`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `17bb4473b2bcbb405488cbd8165bb56d34c4c2c3-dirty`; seed: `20261125`.
- Workload: 2000 searches over 5000 vectors; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 2000 |
| Successful operations | 2000 |
| Errors | 0 (0.00%) |
| Partial search responses | 2 (0.10%) |
| search latency p50 (ms) | 46.432 |
| search latency p95 (ms) | 248.021 |
| search latency p99 (ms) | 404.625 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 21 (slowest search 502.696 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 5521 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.23 s and recovered at t=12.324 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 320 | 320 | 0 | 0 | 0 | 54.907 | 135.962 |
| during | 881 | 881 | 0 | 0 | 2 | 38.593 | 438.513 |
| after | 799 | 799 | 0 | 0 | 0 | 48.745 | 143.125 |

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
- Faults: netem:n2;delay_ms=200; status `recovered`.
- Applied as: netem:n2;delay_ms=200.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n5 | 0.24 | 60 |
| s1 | n1 | 0.06 | 60 |
| s2 | n1 | 0.068 | 60 |
| s3 | n2 | 0.45 | 43 |
| s4 | n1 | 0.052 | 60 |
| s5 | n1 | 0.03 | 60 |
| s6 | n2 | 0.469 | 44 |
| s7 | n5 | 0.206 | 60 |

Maximum: 0.469 s.

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 0 |
| `raft.leader_elected` | 0 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: none. Elections counted by Status: 0.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 5521}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 5008, 'final': 5008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 5008, 'found': 5008, 'not_found': 0, 'failed': 0}.
