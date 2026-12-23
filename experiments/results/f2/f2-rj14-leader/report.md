# Experiment f2-rj14-leader

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `5ee61151f6cb37ccb02511c2e0f4683cf508002d`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3972 |
| Errors | 28 (0.70%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 41.885 |
| search latency p95 (ms) | 80.805 |
| search latency p99 (ms) | 99.570 |
| upsert latency p50 (ms) | 16.818 |
| upsert latency p95 (ms) | 71.959 |
| upsert latency p99 (ms) | 125.112 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 152.055 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7773 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.293 s and recovered at t=12.423 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 533 | 197 | 336 | 7 | 0 | 34.497 | 114.429 |
| during | 2300 | 754 | 1546 | 21 | 0 | 29.492 | 118.801 |
| after | 1167 | 1049 | 118 | 0 | 0 | 36.381 | 89.082 |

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
- Applied as: node-kill:n2.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n2 | 1.649 | 303 |
| s1 | n1 | 0.092 | 316 |
| s2 | n2 | 1.276 | 281 |
| s3 | n4 | 0.081 | 311 |
| s4 | n3 | 0.217 | 298 |
| s5 | n1 | 0.094 | 312 |
| s6 | n2 | 1.164 | 265 |
| s7 | n1 | 0.089 | 276 |

Maximum: 1.649 s.

### Recovery

- Nodes hit: n2; every replica ready 1.98 s after the recovery started (polled every 0.2 s).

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
- Writes: {'ok': 7773, 'timeout': 40}; reads: {'eventual': 752, 'read_your_writes': 748, 'strong': 7742, 'final': 7008, 'failed': 118, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6982, 'not_found': 26, 'failed': 0}.

### Reads during the fault (G5-G7)

Reads by id that started and were answered with the fault active (10.001 s). Only the answered ones can be judged by the checker; every level answered where it matters: **True**. Shards that lost their leader: [0, 2, 6]. Unmatched: answers whose version no confirmed write explains.

| Reads | Level | Answered | 503 | Other | Unmatched |
|---|---|---:|---:|---:|---:|
| all | `eventual` | 306 | 0 | 32 | 0 |
| all | `read_your_writes` | 302 | 4 | 32 | 0 |
| all | `strong` | 288 | 17 | 32 | 0 |
| leaderless | `eventual` | 118 | 0 | 12 | 0 |
| leaderless | `read_your_writes` | 114 | 4 | 12 | 0 |
| leaderless | `strong` | 101 | 17 | 12 | 0 |
