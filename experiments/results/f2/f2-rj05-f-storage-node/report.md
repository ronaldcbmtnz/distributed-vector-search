# Experiment f2-rj05-f-storage-node

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s1/storage, node-kill:follower:s1`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `669e9b6eb03b8bd495acce262f9a555bca3a6a73-dirty`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3985 |
| Errors | 15 (0.38%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 37.457 |
| search latency p95 (ms) | 88.857 |
| search latency p99 (ms) | 104.452 |
| upsert latency p50 (ms) | 24.698 |
| upsert latency p95 (ms) | 105.134 |
| upsert latency p99 (ms) | 150.683 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 144.082 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7766 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.244 s and recovered at t=12.421 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 578 | 231 | 347 | 3 | 0 | 33.842 | 86.561 |
| during | 1799 | 801 | 998 | 12 | 0 | 32.755 | 148.242 |
| after | 1623 | 968 | 655 | 0 | 0 | 34.895 | 106.436 |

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
- Faults: proc-kill:leader:s1/storage, node-kill:follower:s1; status `recovered`.
- Applied as: proc-kill:n1/storage, node-kill:n2.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 1.213 | 277 |
| s1 | n1 | 1.219 | 266 |
| s2 | n1 | 1.41 | 302 |
| s3 | n3 | 0.293 | 293 |
| s4 | n3 | 0.095 | 270 |
| s5 | n5 | 0.16 | 311 |
| s6 | n5 | 0.035 | 331 |
| s7 | n1 | 1.071 | 289 |

Maximum: 1.41 s.

### Recovery

- Nodes hit: n1, n2; every replica ready 0.234 s after the recovery started (polled every 0.2 s).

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
- Writes: {'ok': 7766, 'timeout': 26}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6994, 'not_found': 14, 'failed': 0}.
