# Experiment f2-rj14-partition

## Scope

- Scenario: `e1`.
- Fault: `partition:n1,n2|n3,n4,n5`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `6949041228b4eaa96707970ee5d55c4b5eea8d77`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3997 |
| Errors | 3 (0.07%) |
| Partial search responses | 7 (0.35%) |
| search latency p50 (ms) | 40.488 |
| search latency p95 (ms) | 85.197 |
| search latency p99 (ms) | 98.649 |
| upsert latency p50 (ms) | 21.936 |
| upsert latency p95 (ms) | 134.219 |
| upsert latency p99 (ms) | 177.013 |
| Recall@10 vs exact ground truth | 0.997 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 304.343 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7755 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.765 s and recovered at t=18.168 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 655 | 239 | 416 | 3 | 4 | 32.328 | 302.241 |
| during | 2293 | 1203 | 1090 | 0 | 3 | 40.697 | 170.801 |
| after | 1052 | 558 | 494 | 0 | 0 | 30.564 | 97.324 |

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
| s0 | n2 | 1.842 | 278 |
| s1 | n2 | 1.772 | 293 |
| s2 | n2 | 1.495 | 249 |
| s3 | n1 | 1.705 | 278 |
| s4 | n2 | 1.527 | 304 |
| s5 | n2 | 1.418 | 281 |
| s6 | n1 | 1.501 | 280 |
| s7 | n1 | 1.882 | 281 |

Maximum: 1.882 s.

### Recovery

- Nodes hit: n1, n2, n3, n4, n5; every replica ready 0.424 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 8 |
| `raft.leader_elected` | 8 |
| `raft.stepped_down` | 8 |
| `raft.truncated` | 6 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: {'check_quorum': 8}. Elections counted by Status: 8.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7755, 'timeout': 6}; reads: {'eventual': 786, 'read_your_writes': 602, 'strong': 7584, 'final': 7009, 'failed': 412, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7006, 'not_found': 2, 'failed': 0}.

### Reads during the fault (G5-G7)

Reads by id that started and were answered with the fault active (15.0 s). Only the answered ones can be judged by the checker; every level answered where it matters: **True**. Shards that lost their leader: [0, 1, 2, 3, 4, 5, 6, 7]. Unmatched: answers whose version no confirmed write explains.

| Reads | Level | Answered | 503 | Other | Unmatched |
|---|---|---:|---:|---:|---:|
| all | `eventual` | 482 | 0 | 0 | 0 |
| all | `read_your_writes` | 303 | 186 | 0 | 0 |
| all | `strong` | 278 | 211 | 0 | 0 |
| leaderless | `eventual` | 482 | 0 | 0 | 0 |
| leaderless | `read_your_writes` | 303 | 186 | 0 | 0 |
| leaderless | `strong` | 278 | 211 | 0 | 0 |
| via_cut_off_gateways | `eventual` | 195 | 0 | 0 | 0 |
| via_cut_off_gateways | `read_your_writes` | 16 | 186 | 0 | 0 |
| via_cut_off_gateways | `strong` | 0 | 202 | 0 | 0 |
| via_other_gateways | `eventual` | 287 | 0 | 0 | 0 |
| via_other_gateways | `read_your_writes` | 287 | 0 | 0 | 0 |
| via_other_gateways | `strong` | 278 | 9 | 0 | 0 |
