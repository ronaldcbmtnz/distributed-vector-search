# Experiment f2-rj05-c-two-follower-storages

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:n3/storage, proc-kill:n4/storage`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `212347be7fc47f0e44a6c9659383df9a1e5a23d3`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 4000 |
| Errors | 0 (0.00%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 36.698 |
| search latency p95 (ms) | 71.142 |
| search latency p99 (ms) | 100.334 |
| upsert latency p50 (ms) | 25.398 |
| upsert latency p95 (ms) | 56.164 |
| upsert latency p99 (ms) | 82.467 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 124.903 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7733 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.241 s and recovered at t=12.291 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 545 | 229 | 316 | 0 | 0 | 35.599 | 77.774 |
| during | 2355 | 886 | 1469 | 0 | 0 | 35.645 | 99.879 |
| after | 1100 | 885 | 215 | 0 | 0 | 34.327 | 75.404 |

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
- Faults: proc-kill:n3/storage, proc-kill:n4/storage; status `recovered`.
- Applied as: proc-kill:n3/storage, proc-kill:n4/storage.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 0.112 | 279 |
| s1 | n1 | 0.067 | 307 |
| s2 | n1 | 0.102 | 272 |
| s3 | n2 | 0.081 | 269 |
| s4 | n1 | 0.068 | 290 |
| s5 | n1 | 0.036 | 317 |
| s6 | n2 | 0.054 | 292 |
| s7 | n1 | 0.103 | 309 |

Maximum: 0.112 s.

### Recovery

- Nodes hit: n3, n4; every replica ready 0.131 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 0 |
| `raft.leader_elected` | 0 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 16 |
| `replica.not_ready` | 16 |

Step-downs by reason: none. Elections counted by Status: 0.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7733}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7008, 'not_found': 0, 'failed': 0}.
