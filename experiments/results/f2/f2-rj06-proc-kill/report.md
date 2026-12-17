# Experiment f2-rj06-proc-kill

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s0/storage`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `3c87585fef61b663e931f92e99e9f1f620434558-dirty`; seed: `20261125`.
- Workload: 3000 searches + 3000 upserts; clients=4, top-k=10; dataset=100000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 6000 |
| Successful operations | 5992 |
| Errors | 8 (0.13%) |
| Partial search responses | 527 (17.57%) |
| search latency p50 (ms) | 227.188 |
| search latency p95 (ms) | 303.969 |
| search latency p99 (ms) | 305.117 |
| upsert latency p50 (ms) | 9.201 |
| upsert latency p95 (ms) | 238.675 |
| upsert latency p99 (ms) | 473.914 |
| Recall@10 vs exact ground truth | 0.886 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 312.869 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 113053 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.506 s and recovered at t=35.554 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 212 | 49 | 163 | 0 | 6 | 63.425 | 363.614 |
| during | 1437 | 266 | 1171 | 8 | 38 | 10.280 | 427.439 |
| after | 4351 | 2685 | 1666 | 0 | 483 | 204.366 | 333.655 |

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
- Faults: proc-kill:leader:s0/storage; status `recovered`.
- Applied as: proc-kill:n1/storage.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 1.912 | 1543 |
| s1 | n1 | 2.248 | 1628 |
| s2 | n3 | 0.258 | 1590 |
| s3 | n4 | 0.244 | 1602 |
| s4 | n5 | 0.276 | 1557 |
| s5 | n5 | 0.04 | 1594 |
| s6 | n1 | 2.246 | 1554 |
| s7 | n4 | 0.243 | 1651 |

Maximum: 2.248 s.

### Recovery

- Nodes hit: n1; every replica ready 0.218 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 4 |
| `raft.leader_elected` | 3 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 8 |
| `replica.not_ready` | 8 |

Step-downs by reason: none. Elections counted by Status: 4.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 113053, 'timeout': 21}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 103008, 'final': 103008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 103008, 'found': 103000, 'not_found': 8, 'failed': 0}.
