# Experiment f2-rj06-proc-kill

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s0/storage`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `5ee61151f6cb37ccb02511c2e0f4683cf508002d`; seed: `20261125`.
- Workload: 3000 searches + 3000 upserts; clients=4, top-k=10; dataset=100000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 6000 |
| Successful operations | 5992 |
| Errors | 8 (0.13%) |
| Partial search responses | 748 (24.93%) |
| search latency p50 (ms) | 237.015 |
| search latency p95 (ms) | 304.085 |
| search latency p99 (ms) | 305.497 |
| upsert latency p50 (ms) | 29.870 |
| upsert latency p95 (ms) | 386.280 |
| upsert latency p99 (ms) | 569.326 |
| Recall@10 vs exact ground truth | 0.836 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 310.337 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 112972 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.349 s and recovered at t=35.401 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 194 | 44 | 150 | 0 | 10 | 29.502 | 454.795 |
| during | 856 | 259 | 597 | 8 | 54 | 126.604 | 515.925 |
| after | 4950 | 2697 | 2253 | 0 | 684 | 206.070 | 508.831 |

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
- Applied as: proc-kill:n2/storage.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n2 | 1.674 | 1547 |
| s1 | n1 | 0.175 | 1576 |
| s2 | n2 | 3.007 | 1547 |
| s3 | n3 | 0.08 | 1582 |
| s4 | n1 | 0.176 | 1568 |
| s5 | n3 | 0.089 | 1634 |
| s6 | n2 | 1.686 | 1564 |
| s7 | n5 | 0.468 | 1657 |

Maximum: 3.007 s.

### Recovery

- Nodes hit: n2; every replica ready 0.274 s after the recovery started (polled every 0.2 s).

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
- Writes: {'ok': 112972, 'timeout': 21}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 103008, 'final': 103008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 103008, 'found': 103000, 'not_found': 8, 'failed': 0}.
