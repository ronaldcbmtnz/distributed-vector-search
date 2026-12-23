# Experiment f2-rj07-partition-b

## Scope

- Scenario: `e1`.
- Fault: `partition:n4,n5|n1,n2,n3`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `5ee61151f6cb37ccb02511c2e0f4683cf508002d`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3997 |
| Errors | 3 (0.07%) |
| Partial search responses | 7 (0.35%) |
| search latency p50 (ms) | 42.708 |
| search latency p95 (ms) | 99.403 |
| search latency p99 (ms) | 123.779 |
| upsert latency p50 (ms) | 27.592 |
| upsert latency p95 (ms) | 145.443 |
| upsert latency p99 (ms) | 208.711 |
| Recall@10 vs exact ground truth | 0.997 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 304.725 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7812 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.782 s and recovered at t=18.199 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 652 | 263 | 389 | 1 | 3 | 35.491 | 225.075 |
| during | 1983 | 1057 | 926 | 2 | 4 | 47.217 | 209.485 |
| after | 1365 | 680 | 685 | 0 | 0 | 35.909 | 124.621 |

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
- Faults: partition:n4,n5|n1,n2,n3; status `recovered`.
- Applied as: partition:n4,n5|n1,n2,n3.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n4 | 1.487 | 286 |
| s1 | n1 | 0.045 | 284 |
| s2 | n2 | 1.432 | 306 |
| s3 | n1 | 1.525 | 288 |
| s4 | n4 | 1.772 | 302 |
| s5 | n1 | 0.056 | 284 |
| s6 | n5 | 1.521 | 291 |
| s7 | n4 | 1.852 | 282 |

Maximum: 1.852 s.

### Recovery

- Nodes hit: n1, n2, n3, n4, n5; every replica ready 0.475 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 4 |
| `raft.leader_elected` | 4 |
| `raft.stepped_down` | 4 |
| `raft.truncated` | 2 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'check_quorum': 4}. Elections counted by Status: 4.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7812, 'timeout': 6}; reads: {'eventual': 152, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 152, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7005, 'not_found': 3, 'failed': 0}.
