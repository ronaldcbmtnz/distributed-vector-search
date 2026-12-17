# Experiment f2-rj07-partition-a

## Scope

- Scenario: `e1`.
- Fault: `partition:n1,n2|n3,n4,n5`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `669e9b6eb03b8bd495acce262f9a555bca3a6a73-dirty`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3991 |
| Errors | 9 (0.23%) |
| Partial search responses | 7 (0.35%) |
| search latency p50 (ms) | 42.119 |
| search latency p95 (ms) | 91.611 |
| search latency p99 (ms) | 124.242 |
| upsert latency p50 (ms) | 22.225 |
| upsert latency p95 (ms) | 143.116 |
| upsert latency p99 (ms) | 201.417 |
| Recall@10 vs exact ground truth | 0.997 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 304.685 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7785 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.777 s and recovered at t=18.167 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 647 | 261 | 386 | 2 | 4 | 34.420 | 304.302 |
| during | 2115 | 1131 | 984 | 7 | 3 | 44.346 | 195.917 |
| after | 1238 | 608 | 630 | 0 | 0 | 34.158 | 114.468 |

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
- Faults: partition:n1,n2|n3,n4,n5; status `recovered`.
- Applied as: partition:n1,n2|n3,n4,n5.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 1.773 | 295 |
| s1 | n4 | 0.099 | 297 |
| s2 | n1 | 1.265 | 245 |
| s3 | n1 | 1.625 | 283 |
| s4 | n1 | 1.786 | 310 |
| s5 | n2 | 1.791 | 277 |
| s6 | n1 | 1.313 | 296 |
| s7 | n1 | 1.666 | 302 |

Maximum: 1.791 s.

### Recovery

- Nodes hit: n1, n2, n3, n4, n5; every replica ready 0.408 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 7 |
| `raft.leader_elected` | 7 |
| `raft.stepped_down` | 7 |
| `raft.truncated` | 6 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'check_quorum': 7}. Elections counted by Status: 7.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7785, 'timeout': 14}; reads: {'eventual': 152, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 152, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6999, 'not_found': 9, 'failed': 0}.
