# Experiment f2-rj14-two-nodes

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0, node-kill:follower:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `5ee61151f6cb37ccb02511c2e0f4683cf508002d`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3978 |
| Errors | 22 (0.55%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 43.537 |
| search latency p95 (ms) | 96.442 |
| search latency p99 (ms) | 118.006 |
| upsert latency p50 (ms) | 25.511 |
| upsert latency p95 (ms) | 99.289 |
| upsert latency p99 (ms) | 170.819 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 181.942 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7828 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.3 s and recovered at t=12.461 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 515 | 196 | 319 | 4 | 0 | 34.903 | 126.954 |
| during | 1395 | 579 | 816 | 18 | 0 | 57.381 | 183.604 |
| after | 2090 | 1225 | 865 | 0 | 0 | 34.179 | 106.938 |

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
- Faults: node-kill:leader:s0, node-kill:follower:s0; status `recovered`.
- Applied as: node-kill:n1, node-kill:n2.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 1.22 | 313 |
| s1 | n1 | 1.317 | 317 |
| s2 | n3 | 0.403 | 337 |
| s3 | n2 | 1.31 | 298 |
| s4 | n3 | 0.262 | 305 |
| s5 | n1 | 1.3 | 289 |
| s6 | n1 | 1.24 | 287 |
| s7 | n1 | 1.287 | 286 |

Maximum: 1.317 s.

### Recovery

- Nodes hit: n1, n2; every replica ready 1.788 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 6 |
| `raft.leader_elected` | 6 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 16 |
| `replica.not_ready` | 16 |

Step-downs by reason: none. Elections counted by Status: 6.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7828, 'timeout': 41}; reads: {'eventual': 787, 'read_your_writes': 783, 'strong': 7770, 'final': 7008, 'failed': 221, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6987, 'not_found': 21, 'failed': 0}.

### Reads during the fault (G5-G7)

Reads by id that started and were answered with the fault active (10.0 s). Only the answered ones can be judged by the checker; every level answered where it matters: **True**. Shards that lost their leader: [0, 1, 3, 5, 6, 7]. Unmatched: answers whose version no confirmed write explains.

| Reads | Level | Answered | 503 | Other | Unmatched |
|---|---|---:|---:|---:|---:|
| all | `eventual` | 248 | 0 | 64 | 0 |
| all | `read_your_writes` | 247 | 3 | 64 | 0 |
| all | `strong` | 230 | 19 | 64 | 0 |
| leaderless | `eventual` | 192 | 0 | 48 | 0 |
| leaderless | `read_your_writes` | 189 | 3 | 48 | 0 |
| leaderless | `strong` | 173 | 19 | 48 | 0 |
