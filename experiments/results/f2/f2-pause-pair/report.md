# Experiment f2-pause-pair

## Scope

- Scenario: `e1`.
- Fault: `node-pause:leader:s0, node-pause:follower:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 4000 |
| Errors | 0 (0.00%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 40.789 |
| search latency p95 (ms) | 70.127 |
| search latency p99 (ms) | 87.301 |
| upsert latency p50 (ms) | 17.389 |
| upsert latency p95 (ms) | 63.330 |
| upsert latency p99 (ms) | 89.035 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 4 (slowest search 10110.157 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7803 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.197 s and recovered at t=12.221 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 583 | 221 | 362 | 0 | 0 | 33.066 | 83.993 |
| during | 4 | 2 | 2 | 0 | 0 | 10045.454 | 10095.391 |
| after | 3413 | 1777 | 1636 | 0 | 0 | 34.782 | 86.898 |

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
- Applied as: node-pause:n4, node-pause:n1.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n4 | 2.679 | 288 |
| s1 | n5 | 2.6 | 293 |
| s2 | n4 | 5.175 | 309 |
| s3 | n3 | 2.564 | 277 |
| s4 | n5 | 2.575 | 302 |
| s5 | n1 | 5.211 | 303 |
| s6 | n5 | 2.599 | 283 |
| s7 | n1 | 2.631 | 305 |

Maximum: 5.211 s.

### Recovery

- Nodes hit: n1, n4; every replica ready 0.065 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 4 |
| `raft.leader_elected` | 4 |
| `raft.stepped_down` | 4 |
| `raft.truncated` | 6 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'higher_term': 4}. Elections counted by Status: 4.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7803}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7008, 'not_found': 0, 'failed': 0}.
