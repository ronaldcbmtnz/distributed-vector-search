# Experiment f2-rj12-proc-pause-light

## Scope

- Scenario: `e1`.
- Fault: `proc-pause:leader:s0/storage`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:18081`.
- Commit: `12638f7aabff557bf72c3ffcffd1b4b19fd664ca-dirty`; seed: `20261125`.
- Workload: 1000 searches + 1000 upserts; clients=2, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 2000 |
| Successful operations | 2000 |
| Errors | 0 (0.00%) |
| Partial search responses | 783 (78.30%) |
| search latency p50 (ms) | 328.000 |
| search latency p95 (ms) | 406.000 |
| search latency p99 (ms) | 485.000 |
| upsert latency p50 (ms) | 125.000 |
| upsert latency p95 (ms) | 563.000 |
| upsert latency p99 (ms) | 828.000 |
| Recall@10 vs exact ground truth | 0.336 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 53 (slowest search 578.000 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 13044 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=11.453 s and recovered at t=22.906 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 100 | 34 | 66 | 0 | 28 | 172.000 | 672.460 |
| during | 92 | 34 | 58 | 0 | 31 | 258.000 | 649.900 |
| after | 1808 | 932 | 876 | 0 | 724 | 313.000 | 732.950 |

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

- Gateways: http://127.0.0.1:18081, http://127.0.0.1:18082, http://127.0.0.1:18083, http://127.0.0.1:18084, http://127.0.0.1:18085 (SDK failover, 3 retries).
- Faults: proc-pause:leader:s0/storage; status `recovered`.
- Applied as: proc-pause:n2/storage.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n2 | 2.593 | 929 |
| s1 | n3 | 0.578 | 947 |
| s2 | n3 | 1.015 | 955 |
| s3 | n4 | 0.125 | 978 |
| s4 | n1 | 0.25 | 972 |
| s5 | n4 | 0.187 | 985 |
| s6 | n3 | 0.937 | 944 |
| s7 | n1 | 0.109 | 1017 |

Maximum: 2.593 s.

### Recovery

- Nodes hit: n2; every replica ready 3.406 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 16 |
| `raft.leader_elected` | 14 |
| `raft.stepped_down` | 14 |
| `raft.truncated` | 1 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'higher_term': 13, 'check_quorum': 1}. Elections counted by Status: 16.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 13044, 'timeout': 676}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 6008, 'final': 6008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 6008, 'found': 6008, 'not_found': 0, 'failed': 0}.
