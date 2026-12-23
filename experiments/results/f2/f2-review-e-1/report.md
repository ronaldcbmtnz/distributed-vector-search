# Experiment f2-review-e-1

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0, node-kill:follower:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `5ee61151f6cb37ccb02511c2e0f4683cf508002d`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3977 |
| Errors | 23 (0.57%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 42.181 |
| search latency p95 (ms) | 94.078 |
| search latency p99 (ms) | 117.583 |
| upsert latency p50 (ms) | 26.191 |
| upsert latency p95 (ms) | 76.804 |
| upsert latency p99 (ms) | 150.308 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 198.927 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7849 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.319 s and recovered at t=12.477 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 580 | 215 | 365 | 3 | 0 | 34.471 | 150.544 |
| during | 1724 | 648 | 1076 | 20 | 0 | 36.396 | 163.222 |
| after | 1696 | 1137 | 559 | 0 | 0 | 37.504 | 103.907 |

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
- Faults: node-kill:leader:s0, node-kill:follower:s0; status `recovered`.
- Applied as: node-kill:n5, node-kill:n1.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n5 | 1.386 | 272 |
| s1 | n1 | 1.341 | 312 |
| s2 | n5 | 1.371 | 290 |
| s3 | n4 | 0.14 | 303 |
| s4 | n3 | 0.164 | 297 |
| s5 | n1 | 1.044 | 303 |
| s6 | n3 | 0.194 | 303 |
| s7 | n4 | 0.048 | 323 |

Maximum: 1.386 s.

### Recovery

- Nodes hit: n1, n5; every replica ready 1.961 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 4 |
| `raft.leader_elected` | 4 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 1 |
| `replica.ready` | 16 |
| `replica.not_ready` | 16 |

Step-downs by reason: none. Elections counted by Status: 4.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7849, 'timeout': 38}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6986, 'not_found': 22, 'failed': 0}.
