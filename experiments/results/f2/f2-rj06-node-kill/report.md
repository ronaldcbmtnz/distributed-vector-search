# Experiment f2-rj06-node-kill

## Scope

- Scenario: `e1`.
- Fault: `node-kill:leader:s0`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `3c87585fef61b663e931f92e99e9f1f620434558-dirty`; seed: `20261125`.
- Workload: 3000 searches + 3000 upserts; clients=4, top-k=10; dataset=100000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 6000 |
| Successful operations | 5994 |
| Errors | 6 (0.10%) |
| Partial search responses | 503 (16.77%) |
| search latency p50 (ms) | 227.132 |
| search latency p95 (ms) | 304.060 |
| search latency p99 (ms) | 305.436 |
| upsert latency p50 (ms) | 48.135 |
| upsert latency p95 (ms) | 335.531 |
| upsert latency p99 (ms) | 533.153 |
| Recall@10 vs exact ground truth | 0.888 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 328.936 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 112585 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.569 s and recovered at t=35.81 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 147 | 50 | 97 | 2 | 6 | 164.294 | 563.252 |
| during | 716 | 252 | 464 | 4 | 59 | 184.780 | 463.869 |
| after | 5137 | 2698 | 2439 | 0 | 438 | 201.231 | 455.203 |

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
| s0 | n5 | 1.825 | 1499 |
| s1 | n1 | 0.433 | 1548 |
| s2 | n4 | 0.147 | 1529 |
| s3 | n1 | 0.253 | 1581 |
| s4 | n4 | 0.189 | 1505 |
| s5 | n5 | 1.983 | 1570 |
| s6 | n3 | 0.195 | 1561 |
| s7 | n2 | 0.233 | 1546 |

Maximum: 1.983 s.

### Recovery

- Nodes hit: n5; every replica ready 3.29 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 2 |
| `raft.leader_elected` | 2 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 2 |
| `replica.ready` | 8 |
| `replica.not_ready` | 8 |

Step-downs by reason: none. Elections counted by Status: 2.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 112585, 'timeout': 16}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 103008, 'final': 103008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 103008, 'found': 103002, 'not_found': 6, 'failed': 0}.
