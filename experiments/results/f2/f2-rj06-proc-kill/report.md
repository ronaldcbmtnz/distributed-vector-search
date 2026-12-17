# Experiment f2-rj06-proc-kill

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s0/storage`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `669e9b6eb03b8bd495acce262f9a555bca3a6a73-dirty`; seed: `20261125`.
- Workload: 3000 searches + 3000 upserts; clients=4, top-k=10; dataset=100000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 6000 |
| Successful operations | 5998 |
| Errors | 2 (0.03%) |
| Partial search responses | 707 (23.57%) |
| search latency p50 (ms) | 238.855 |
| search latency p95 (ms) | 304.193 |
| search latency p99 (ms) | 305.463 |
| upsert latency p50 (ms) | 8.573 |
| upsert latency p95 (ms) | 255.884 |
| upsert latency p99 (ms) | 501.036 |
| Recall@10 vs exact ground truth | 0.839 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 309.463 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 113018 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.431 s and recovered at t=35.544 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 179 | 49 | 130 | 0 | 5 | 136.097 | 463.565 |
| during | 1280 | 257 | 1023 | 2 | 50 | 11.677 | 460.096 |
| after | 4541 | 2694 | 1847 | 0 | 652 | 201.599 | 356.150 |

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
- Applied as: proc-kill:n5/storage.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n5 | 1.437 | 1544 |
| s1 | n1 | 0.644 | 1610 |
| s2 | n1 | 0.676 | 1575 |
| s3 | n2 | 0.285 | 1551 |
| s4 | n1 | 0.539 | 1605 |
| s5 | n3 | 0.278 | 1620 |
| s6 | n3 | 0.186 | 1579 |
| s7 | n3 | 0.093 | 1635 |

Maximum: 1.437 s.

### Recovery

- Nodes hit: n5; every replica ready 0.237 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 1 |
| `raft.leader_elected` | 1 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 8 |
| `replica.not_ready` | 8 |

Step-downs by reason: none. Elections counted by Status: 1.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 113018, 'timeout': 5}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 103008, 'final': 103008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 103008, 'found': 103006, 'not_found': 2, 'failed': 0}.
