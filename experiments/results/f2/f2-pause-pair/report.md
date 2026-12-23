# Experiment f2-pause-pair

## Scope

- Scenario: `e1`.
- Fault: `node-pause:leader:s0, node-pause:follower:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `5ee61151f6cb37ccb02511c2e0f4683cf508002d`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 4000 |
| Errors | 0 (0.00%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 39.764 |
| search latency p95 (ms) | 72.624 |
| search latency p99 (ms) | 92.417 |
| upsert latency p50 (ms) | 19.930 |
| upsert latency p95 (ms) | 62.578 |
| upsert latency p99 (ms) | 86.966 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 4 (slowest search 10078.204 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7817 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.181 s and recovered at t=12.201 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 545 | 221 | 324 | 0 | 0 | 34.556 | 149.778 |
| during | 6 | 3 | 3 | 0 | 0 | 5068.625 | 10076.043 |
| after | 3449 | 1776 | 1673 | 0 | 0 | 34.524 | 88.578 |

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
- Faults: node-pause:leader:s0, node-pause:follower:s0; status `recovered`.
- Applied as: node-pause:n3, node-pause:n1.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n3 | 2.554 | 298 |
| s1 | n1 | 2.631 | 298 |
| s2 | n1 | 7.819 | 322 |
| s3 | n5 | 2.607 | 279 |
| s4 | n5 | 2.552 | 306 |
| s5 | n1 | 7.782 | 313 |
| s6 | n1 | 2.753 | 288 |
| s7 | n1 | 7.818 | 309 |

Maximum: 7.819 s.

### Recovery

- Nodes hit: n1, n3; every replica ready 0.069 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 6 |
| `raft.leader_elected` | 6 |
| `raft.stepped_down` | 6 |
| `raft.truncated` | 3 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'higher_term': 6}. Elections counted by Status: 6.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7817}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7008, 'not_found': 0, 'failed': 0}.
