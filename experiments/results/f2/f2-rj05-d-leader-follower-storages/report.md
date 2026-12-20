# Experiment f2-rj05-d-leader-follower-storages

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s0/storage, proc-kill:follower:s0/storage`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3976 |
| Errors | 24 (0.60%) |
| Partial search responses | 41 (2.05%) |
| search latency p50 (ms) | 40.590 |
| search latency p95 (ms) | 99.659 |
| search latency p99 (ms) | 507.547 |
| upsert latency p50 (ms) | 26.858 |
| upsert latency p95 (ms) | 71.229 |
| upsert latency p99 (ms) | 231.003 |
| Recall@10 vs exact ground truth | 0.980 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 31 (slowest search 727.916 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7759 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=3.594 s and recovered at t=13.651 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 438 | 173 | 265 | 4 | 13 | 34.196 | 672.205 |
| during | 2197 | 890 | 1307 | 20 | 0 | 36.258 | 123.854 |
| after | 1365 | 937 | 428 | 0 | 28 | 39.257 | 528.541 |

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
- Faults: proc-kill:leader:s0/storage, proc-kill:follower:s0/storage; status `recovered`.
- Applied as: proc-kill:n5/storage, proc-kill:n1/storage.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n5 | 1.442 | 294 |
| s1 | n1 | 1.279 | 297 |
| s2 | n3 | 0.199 | 338 |
| s3 | n5 | 1.199 | 315 |
| s4 | n1 | 1.105 | 302 |
| s5 | n1 | 1.561 | 292 |
| s6 | n4 | 0.196 | 307 |
| s7 | n1 | 1.101 | 283 |

Maximum: 1.561 s.

### Recovery

- Nodes hit: n1, n5; every replica ready 0.137 s after the recovery started (polled every 0.2 s).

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
- Writes: {'ok': 7759, 'timeout': 41}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6987, 'not_found': 21, 'failed': 0}.
