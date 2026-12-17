# Experiment f2-rj06-node-kill

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `669e9b6eb03b8bd495acce262f9a555bca3a6a73-dirty`; seed: `20261125`.
- Workload: 3000 searches + 3000 upserts; clients=4, top-k=10; dataset=100000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 6000 |
| Successful operations | 5997 |
| Errors | 3 (0.05%) |
| Partial search responses | 549 (18.30%) |
| search latency p50 (ms) | 227.510 |
| search latency p95 (ms) | 303.968 |
| search latency p99 (ms) | 305.123 |
| upsert latency p50 (ms) | 39.586 |
| upsert latency p95 (ms) | 306.054 |
| upsert latency p99 (ms) | 509.032 |
| Recall@10 vs exact ground truth | 0.878 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 311.832 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 112700 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.524 s and recovered at t=35.645 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 216 | 51 | 165 | 0 | 8 | 61.821 | 368.888 |
| during | 717 | 252 | 465 | 3 | 71 | 183.357 | 477.744 |
| after | 5067 | 2697 | 2370 | 0 | 470 | 201.418 | 445.173 |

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
- Faults: node-kill:leader:s0; status `recovered`.
- Applied as: node-kill:n1.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 1.6 | 1558 |
| s1 | n3 | 0.007 | 1519 |
| s2 | n1 | 1.6 | 1575 |
| s3 | n1 | 1.497 | 1579 |
| s4 | n2 | 0.558 | 1598 |
| s5 | n4 | 0.326 | 1563 |
| s6 | n5 | 0.565 | 1504 |
| s7 | n5 | 0.452 | 1464 |

Maximum: 1.6 s.

### Recovery

- Nodes hit: n1; every replica ready 3.224 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 3 |
| `raft.leader_elected` | 3 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 8 |
| `replica.not_ready` | 8 |

Step-downs by reason: none. Elections counted by Status: 3.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 112700, 'timeout': 14}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 103008, 'final': 103008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 103008, 'found': 103005, 'not_found': 3, 'failed': 0}.
