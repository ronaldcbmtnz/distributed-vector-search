# Experiment f2-rj07-partition-a

## Scope

- Scenario: `e1`.
- Fault: `partition:n1,n2|n3,n4,n5`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `3c87585fef61b663e931f92e99e9f1f620434558-dirty`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3967 |
| Errors | 33 (0.82%) |
| Partial search responses | 7 (0.35%) |
| search latency p50 (ms) | 41.015 |
| search latency p95 (ms) | 92.566 |
| search latency p99 (ms) | 131.160 |
| upsert latency p50 (ms) | 23.746 |
| upsert latency p95 (ms) | 148.891 |
| upsert latency p99 (ms) | 230.051 |
| Recall@10 vs exact ground truth | 0.997 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 303.819 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7729 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.741 s and recovered at t=18.164 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 653 | 261 | 392 | 2 | 4 | 35.089 | 303.373 |
| during | 2065 | 1161 | 904 | 31 | 3 | 44.073 | 227.734 |
| after | 1282 | 578 | 704 | 0 | 0 | 32.990 | 123.498 |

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
| s0 | n1 | 3.198 | 285 |
| s1 | n1 | 3.12 | 278 |
| s2 | n2 | 3.386 | 238 |
| s3 | n3 | 0.023 | 277 |
| s4 | n1 | 3.152 | 310 |
| s5 | n5 | 0.009 | 289 |
| s6 | n1 | 3.154 | 283 |
| s7 | n1 | 3.202 | 286 |

Maximum: 3.386 s.

### Recovery

- Nodes hit: n1, n2, n3, n4, n5; every replica ready 0.444 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 6 |
| `raft.leader_elected` | 6 |
| `raft.stepped_down` | 6 |
| `raft.truncated` | 8 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'check_quorum': 6}. Elections counted by Status: 6.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7729, 'timeout': 61}; reads: {'eventual': 152, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 152, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6975, 'not_found': 33, 'failed': 0}.
