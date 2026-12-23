# Experiment f2-rj14-leader

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `6949041228b4eaa96707970ee5d55c4b5eea8d77`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3984 |
| Errors | 16 (0.40%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 41.397 |
| search latency p95 (ms) | 82.779 |
| search latency p99 (ms) | 103.184 |
| upsert latency p50 (ms) | 15.351 |
| upsert latency p95 (ms) | 60.009 |
| upsert latency p99 (ms) | 116.783 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 133.243 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7827 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.271 s and recovered at t=12.392 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 563 | 200 | 363 | 1 | 0 | 33.504 | 87.912 |
| during | 2397 | 760 | 1637 | 15 | 0 | 27.072 | 117.121 |
| after | 1040 | 1040 | 0 | 0 | 0 | 38.163 | 86.095 |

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
- Applied as: node-kill:n4.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n4 | 1.602 | 301 |
| s1 | n5 | 0.074 | 313 |
| s2 | n1 | 0.127 | 290 |
| s3 | n3 | 0.035 | 313 |
| s4 | n2 | 0.209 | 300 |
| s5 | n1 | 0.061 | 311 |
| s6 | n1 | 0.135 | 275 |
| s7 | n1 | 0.056 | 275 |

Maximum: 1.602 s.

### Recovery

- Nodes hit: n4; every replica ready 1.277 s after the recovery started (polled every 0.2 s).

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
- Writes: {'ok': 7827, 'timeout': 20}; reads: {'eventual': 774, 'read_your_writes': 774, 'strong': 7776, 'final': 7010, 'failed': 102, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6992, 'not_found': 16, 'failed': 0}.

### Reads during the fault (G5-G7)

Reads by id that started and were answered with the fault active (10.0 s). Only the answered ones can be judged by the checker; every level answered where it matters: **True**. Shards that lost their leader: [0]. Unmatched: answers whose version no confirmed write explains.

| Reads | Level | Answered | 503 | Other | Unmatched |
|---|---|---:|---:|---:|---:|
| all | `eventual` | 312 | 0 | 32 | 0 |
| all | `read_your_writes` | 314 | 0 | 32 | 0 |
| all | `strong` | 309 | 5 | 32 | 0 |
| leaderless | `eventual` | 39 | 0 | 4 | 0 |
| leaderless | `read_your_writes` | 39 | 0 | 4 | 0 |
| leaderless | `strong` | 34 | 5 | 4 | 0 |
