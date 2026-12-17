# Experiment f2-rj05-d-leader-follower-storages

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s0/storage, proc-kill:follower:s0/storage`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `669e9b6eb03b8bd495acce262f9a555bca3a6a73-dirty`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3978 |
| Errors | 22 (0.55%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 37.596 |
| search latency p95 (ms) | 74.125 |
| search latency p99 (ms) | 96.825 |
| upsert latency p50 (ms) | 25.377 |
| upsert latency p95 (ms) | 65.659 |
| upsert latency p99 (ms) | 155.667 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 129.869 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7699 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.273 s and recovered at t=12.326 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 551 | 215 | 336 | 3 | 0 | 34.759 | 105.718 |
| during | 2197 | 896 | 1301 | 19 | 0 | 35.812 | 110.057 |
| after | 1252 | 889 | 363 | 0 | 0 | 35.542 | 83.729 |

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
- Faults: proc-kill:leader:s0/storage, proc-kill:follower:s0/storage; status `recovered`.
- Applied as: proc-kill:n1/storage, proc-kill:n2/storage.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 1.478 | 275 |
| s1 | n5 | 0.234 | 286 |
| s2 | n1 | 1.17 | 303 |
| s3 | n4 | 0.095 | 308 |
| s4 | n5 | 0.136 | 289 |
| s5 | n1 | 1.177 | 275 |
| s6 | n1 | 1.232 | 280 |
| s7 | n5 | 0.232 | 267 |

Maximum: 1.478 s.

### Recovery

- Nodes hit: n1, n2; every replica ready 0.171 s after the recovery started (polled every 0.2 s).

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
- Writes: {'ok': 7699, 'timeout': 33}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6988, 'not_found': 20, 'failed': 0}.
