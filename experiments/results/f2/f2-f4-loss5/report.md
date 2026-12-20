# Experiment f2-f4-loss5

## Scope

- Scenario: `e1`.
- Fault: `netem:n2;loss_pct=5;scope=cluster`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 4000 |
| Errors | 0 (0.00%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 35.920 |
| search latency p95 (ms) | 61.332 |
| search latency p99 (ms) | 83.044 |
| upsert latency p50 (ms) | 21.747 |
| upsert latency p95 (ms) | 51.006 |
| upsert latency p99 (ms) | 86.114 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 191.954 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7699 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.244 s and recovered at t=12.345 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 584 | 233 | 351 | 0 | 0 | 33.080 | 71.981 |
| during | 2522 | 975 | 1547 | 0 | 0 | 33.889 | 96.894 |
| after | 894 | 792 | 102 | 0 | 0 | 33.433 | 70.759 |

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
- Faults: netem:n2;loss_pct=5;scope=cluster; status `recovered`.
- Applied as: netem:n2;loss_pct=5;scope=cluster.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 0.156 | 307 |
| s1 | n1 | 0.117 | 283 |
| s2 | n1 | 0.074 | 296 |
| s3 | n1 | 0.031 | 269 |
| s4 | n5 | 0.086 | 290 |
| s5 | n5 | 0.188 | 267 |
| s6 | n3 | 0.016 | 280 |
| s7 | n1 | 0.039 | 273 |

Maximum: 0.188 s.

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 0 |
| `raft.leader_elected` | 0 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 0 |
| `replica.not_ready` | 0 |

Step-downs by reason: none. Elections counted by Status: 0.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7699}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 7008, 'not_found': 0, 'failed': 0}.
