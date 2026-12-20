# Experiment f2-rj05-f-storage-node

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s1/storage, node-kill:follower:s1`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `f70c4f41b7359e58aa5278ea1f91b53558dcd7f9`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3978 |
| Errors | 22 (0.55%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 34.854 |
| search latency p95 (ms) | 82.794 |
| search latency p99 (ms) | 94.823 |
| upsert latency p50 (ms) | 19.225 |
| upsert latency p95 (ms) | 88.008 |
| upsert latency p99 (ms) | 162.968 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 162.833 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7709 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.227 s and recovered at t=12.396 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 549 | 229 | 320 | 4 | 0 | 33.809 | 88.092 |
| during | 2197 | 817 | 1380 | 18 | 0 | 30.176 | 153.914 |
| after | 1254 | 954 | 300 | 0 | 0 | 33.010 | 98.803 |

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
- Faults: proc-kill:leader:s1/storage, node-kill:follower:s1; status `recovered`.
- Applied as: proc-kill:n1/storage, node-kill:n2.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n3 | 0.192 | 274 |
| s1 | n1 | 1.008 | 265 |
| s2 | n1 | 1.22 | 299 |
| s3 | n2 | 1.277 | 289 |
| s4 | n1 | 0.999 | 273 |
| s5 | n1 | 1.267 | 300 |
| s6 | n2 | 1.235 | 316 |
| s7 | n2 | 1.173 | 296 |

Maximum: 1.277 s.

### Recovery

- Nodes hit: n1, n2; every replica ready 0.237 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 7 |
| `raft.leader_elected` | 7 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 16 |
| `replica.not_ready` | 16 |

Step-downs by reason: none. Elections counted by Status: 7.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7709, 'timeout': 40}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6989, 'not_found': 19, 'failed': 0}.
