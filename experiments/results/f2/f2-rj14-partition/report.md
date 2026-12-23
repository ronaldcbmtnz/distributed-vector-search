# Experiment f2-rj14-partition

## Scope

- Scenario: `e1`.
- Fault: `partition:n1,n2|n3,n4,n5`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `5ee61151f6cb37ccb02511c2e0f4683cf508002d`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3991 |
| Errors | 9 (0.23%) |
| Partial search responses | 5 (0.25%) |
| search latency p50 (ms) | 42.512 |
| search latency p95 (ms) | 89.885 |
| search latency p99 (ms) | 128.362 |
| upsert latency p50 (ms) | 21.383 |
| upsert latency p95 (ms) | 135.830 |
| upsert latency p99 (ms) | 180.000 |
| Recall@10 vs exact ground truth | 0.998 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 304.359 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7770 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.774 s and recovered at t=18.195 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 644 | 228 | 416 | 3 | 3 | 33.536 | 235.970 |
| during | 2226 | 1174 | 1052 | 6 | 2 | 42.597 | 177.998 |
| after | 1130 | 598 | 532 | 0 | 0 | 31.106 | 96.972 |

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
| s0 | n1 | 1.525 | 277 |
| s1 | n4 | 0.113 | 299 |
| s2 | n1 | 2.136 | 242 |
| s3 | n2 | 1.744 | 285 |
| s4 | n2 | 1.857 | 305 |
| s5 | n1 | 1.712 | 281 |
| s6 | n2 | 1.516 | 281 |
| s7 | n5 | 0.129 | 289 |

Maximum: 2.136 s.

### Recovery

- Nodes hit: n1, n2, n3, n4, n5; every replica ready 0.442 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 6 |
| `raft.leader_elected` | 6 |
| `raft.stepped_down` | 6 |
| `raft.truncated` | 8 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'check_quorum': 6}. Elections counted by Status: 6.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7770, 'timeout': 14}; reads: {'eventual': 799, 'read_your_writes': 615, 'strong': 7592, 'final': 7009, 'failed': 402, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7000, 'not_found': 8, 'failed': 0}.

### Reads during the fault (G5-G7)

Reads by id that started and were answered with the fault active (15.001 s). Only the answered ones can be judged by the checker; every level answered where it matters: **True**. Shards that lost their leader: [0, 2, 3, 4, 5, 6]. Unmatched: answers whose version no confirmed write explains.

| Reads | Level | Answered | 503 | Other | Unmatched |
|---|---|---:|---:|---:|---:|
| all | `eventual` | 470 | 1 | 0 | 0 |
| all | `read_your_writes` | 292 | 179 | 0 | 0 |
| all | `strong` | 270 | 200 | 0 | 0 |
| leaderless | `eventual` | 353 | 0 | 0 | 0 |
| leaderless | `read_your_writes` | 220 | 133 | 0 | 0 |
| leaderless | `strong` | 198 | 153 | 0 | 0 |
| via_cut_off_gateways | `eventual` | 186 | 1 | 0 | 0 |
| via_cut_off_gateways | `read_your_writes` | 11 | 178 | 0 | 0 |
| via_cut_off_gateways | `strong` | 0 | 190 | 0 | 0 |
| via_other_gateways | `eventual` | 284 | 0 | 0 | 0 |
| via_other_gateways | `read_your_writes` | 281 | 1 | 0 | 0 |
| via_other_gateways | `strong` | 270 | 10 | 0 | 0 |
