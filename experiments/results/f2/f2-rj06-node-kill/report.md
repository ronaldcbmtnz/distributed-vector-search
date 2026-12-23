# Experiment f2-rj06-node-kill

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `5ee61151f6cb37ccb02511c2e0f4683cf508002d`; seed: `20261125`.
- Workload: 3000 searches + 3000 upserts; clients=4, top-k=10; dataset=100000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 6000 |
| Successful operations | 5998 |
| Errors | 2 (0.03%) |
| Partial search responses | 616 (20.53%) |
| search latency p50 (ms) | 242.254 |
| search latency p95 (ms) | 303.920 |
| search latency p99 (ms) | 305.286 |
| upsert latency p50 (ms) | 30.194 |
| upsert latency p95 (ms) | 337.784 |
| upsert latency p99 (ms) | 551.352 |
| Recall@10 vs exact ground truth | 0.868 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 353.821 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 112433 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.469 s and recovered at t=35.627 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 179 | 45 | 134 | 0 | 12 | 98.359 | 527.387 |
| during | 735 | 237 | 498 | 2 | 84 | 164.192 | 518.001 |
| after | 5086 | 2718 | 2368 | 0 | 520 | 189.769 | 452.889 |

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
- Applied as: node-kill:n5.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n5 | 0.97 | 1500 |
| s1 | n3 | 0.239 | 1465 |
| s2 | n3 | 0.227 | 1520 |
| s3 | n3 | 0.231 | 1484 |
| s4 | n1 | 0.634 | 1537 |
| s5 | n4 | 0.409 | 1538 |
| s6 | n1 | 0.647 | 1567 |
| s7 | n1 | 0.647 | 1530 |

Maximum: 0.97 s.

### Recovery

- Nodes hit: n5; every replica ready 3.397 s after the recovery started (polled every 0.2 s).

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
- Writes: {'ok': 112433, 'timeout': 4}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 103008, 'final': 103008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 103008, 'found': 103006, 'not_found': 2, 'failed': 0}.
