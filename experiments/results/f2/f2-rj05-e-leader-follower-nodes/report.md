# Experiment f2-rj05-e-leader-follower-nodes

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0, node-kill:follower:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `669e9b6eb03b8bd495acce262f9a555bca3a6a73-dirty`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3975 |
| Errors | 25 (0.62%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 39.130 |
| search latency p95 (ms) | 104.438 |
| search latency p99 (ms) | 124.627 |
| upsert latency p50 (ms) | 34.004 |
| upsert latency p95 (ms) | 117.513 |
| upsert latency p99 (ms) | 179.844 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 199.038 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7800 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.299 s and recovered at t=12.46 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 549 | 226 | 323 | 6 | 0 | 35.170 | 107.489 |
| during | 1200 | 601 | 599 | 19 | 0 | 65.648 | 193.214 |
| after | 2251 | 1173 | 1078 | 0 | 0 | 36.614 | 113.385 |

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
- Applied as: node-kill:n1, node-kill:n2.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 1.549 | 314 |
| s1 | n1 | 1.598 | 282 |
| s2 | n5 | 0.208 | 292 |
| s3 | n1 | 1.427 | 309 |
| s4 | n1 | 1.483 | 269 |
| s5 | n3 | 0.244 | 327 |
| s6 | n3 | 0.167 | 311 |
| s7 | n3 | 0.118 | 295 |

Maximum: 1.598 s.

### Recovery

- Nodes hit: n1, n2; every replica ready 1.565 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 4 |
| `raft.leader_elected` | 4 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 16 |
| `replica.not_ready` | 16 |

Step-downs by reason: none. Elections counted by Status: 4.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7800, 'timeout': 41}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6983, 'not_found': 25, 'failed': 0}.
