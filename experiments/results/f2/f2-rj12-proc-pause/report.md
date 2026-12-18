# Experiment f2-rj12-proc-pause

## Scope

- Scenario: `e1`.
- Fault: `proc-pause:leader:s0/storage`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:18081`.
- Commit: `12638f7aabff557bf72c3ffcffd1b4b19fd664ca-dirty`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 4000 |
| Errors | 0 (0.00%) |
| Partial search responses | 1311 (65.55%) |
| search latency p50 (ms) | 390.000 |
| search latency p95 (ms) | 563.000 |
| search latency p99 (ms) | 656.150 |
| upsert latency p50 (ms) | 360.000 |
| upsert latency p95 (ms) | 657.000 |
| upsert latency p99 (ms) | 844.000 |
| Recall@10 vs exact ground truth | 0.519 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 906 (slowest search 938.000 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 9821 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.375 s and recovered at t=17.344 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 115 | 54 | 61 | 0 | 43 | 360.000 | 776.660 |
| during | 199 | 114 | 85 | 0 | 105 | 422.000 | 2783.240 |
| after | 3686 | 1832 | 1854 | 0 | 1163 | 375.000 | 797.000 |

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

- Gateways: http://127.0.0.1:18081, http://127.0.0.1:18082, http://127.0.0.1:18083, http://127.0.0.1:18084, http://127.0.0.1:18085 (SDK failover, 3 retries).
- Faults: proc-pause:leader:s0/storage; status `recovered`.
- Applied as: proc-pause:n2/storage.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n2 | 4.282 | 603 |
| s1 | n1 | 0.657 | 561 |
| s2 | n2 | 3.782 | 592 |
| s3 | n1 | 0.547 | 564 |
| s4 | n5 | 0.688 | 643 |
| s5 | n1 | 0.438 | 583 |
| s6 | n1 | 0.469 | 568 |
| s7 | n1 | 0.75 | 564 |

Maximum: 4.282 s.

### Recovery

- Nodes hit: n2; every replica ready 3.281 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 3 |
| `raft.leader_elected` | 3 |
| `raft.stepped_down` | 3 |
| `raft.truncated` | 1 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'higher_term': 3}. Elections counted by Status: 3.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 9821, 'timeout': 318}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7008, 'not_found': 0, 'failed': 0}.
