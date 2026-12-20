# Experiment f2-rj06-proc-kill

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s0/storage`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 3000 searches + 3000 upserts; clients=4, top-k=10; dataset=100000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 6000 |
| Successful operations | 5994 |
| Errors | 6 (0.10%) |
| Partial search responses | 599 (19.97%) |
| search latency p50 (ms) | 226.011 |
| search latency p95 (ms) | 304.138 |
| search latency p99 (ms) | 305.628 |
| upsert latency p50 (ms) | 13.350 |
| upsert latency p95 (ms) | 256.446 |
| upsert latency p99 (ms) | 503.334 |
| Recall@10 vs exact ground truth | 0.869 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 8 (slowest search 632.083 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 112923 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.561 s and recovered at t=35.614 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 218 | 51 | 167 | 0 | 8 | 71.737 | 331.787 |
| during | 829 | 256 | 573 | 6 | 59 | 137.712 | 491.977 |
| after | 4953 | 2693 | 2260 | 0 | 532 | 189.821 | 392.620 |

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
- Applied as: proc-kill:n1/storage.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 2.857 | 1546 |
| s1 | n2 | 0.639 | 1595 |
| s2 | n1 | 1.842 | 1557 |
| s3 | n3 | 0.141 | 1563 |
| s4 | n1 | 1.65 | 1559 |
| s5 | n1 | 1.668 | 1579 |
| s6 | n2 | 0.48 | 1583 |
| s7 | n4 | 0.212 | 1604 |

Maximum: 2.857 s.

### Recovery

- Nodes hit: n1; every replica ready 0.182 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 46 |
| `raft.leader_elected` | 35 |
| `raft.stepped_down` | 31 |
| `raft.truncated` | 13 |
| `replica.ready` | 8 |
| `replica.not_ready` | 8 |

Step-downs by reason: {'higher_term': 11, 'check_quorum': 20}. Elections counted by Status: 21.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 112923, 'timeout': 762}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 103008, 'final': 103008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 103008, 'found': 103002, 'not_found': 6, 'failed': 0}.
