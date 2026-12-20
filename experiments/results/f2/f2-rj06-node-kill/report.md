# Experiment f2-rj06-node-kill

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 3000 searches + 3000 upserts; clients=4, top-k=10; dataset=100000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 6000 |
| Successful operations | 5999 |
| Errors | 1 (0.02%) |
| Partial search responses | 724 (24.13%) |
| search latency p50 (ms) | 239.117 |
| search latency p95 (ms) | 304.345 |
| search latency p99 (ms) | 305.990 |
| upsert latency p50 (ms) | 16.614 |
| upsert latency p95 (ms) | 302.267 |
| upsert latency p99 (ms) | 503.257 |
| Recall@10 vs exact ground truth | 0.857 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 391.895 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 112555 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.468 s and recovered at t=35.598 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 226 | 48 | 178 | 0 | 11 | 41.918 | 368.419 |
| during | 840 | 231 | 609 | 1 | 107 | 114.275 | 494.265 |
| after | 4934 | 2721 | 2213 | 0 | 606 | 200.773 | 407.691 |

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
- Applied as: node-kill:n3.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n3 | 1.851 | 1483 |
| s1 | n5 | 0.131 | 1523 |
| s2 | n2 | 0.139 | 1502 |
| s3 | n4 | 0.36 | 1612 |
| s4 | n2 | 0.563 | 1488 |
| s5 | n3 | 1.473 | 1514 |
| s6 | n2 | 0.128 | 1516 |
| s7 | n3 | 1.334 | 1575 |

Maximum: 1.851 s.

### Recovery

- Nodes hit: n3; every replica ready 3.474 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 100 |
| `raft.leader_elected` | 59 |
| `raft.stepped_down` | 56 |
| `raft.truncated` | 21 |
| `replica.ready` | 8 |
| `replica.not_ready` | 8 |

Step-downs by reason: {'check_quorum': 49, 'higher_term': 7}. Elections counted by Status: 94.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 112555, 'timeout': 494}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 102893, 'final': 102893, 'failed': 115, 'unchecked': 0}.
- Final strong reads: {'ids': 103008, 'found': 102892, 'not_found': 1, 'failed': 115}.
