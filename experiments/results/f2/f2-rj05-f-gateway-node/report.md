# Experiment f2-rj05-f-gateway-node

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:n1/gateway, node-kill:n3`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3990 |
| Errors | 10 (0.25%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 40.561 |
| search latency p95 (ms) | 81.113 |
| search latency p99 (ms) | 95.415 |
| upsert latency p50 (ms) | 18.346 |
| upsert latency p95 (ms) | 54.824 |
| upsert latency p99 (ms) | 87.042 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 139.535 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7807 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.213 s and recovered at t=12.388 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 571 | 227 | 344 | 0 | 0 | 33.616 | 81.586 |
| during | 2453 | 797 | 1656 | 10 | 0 | 29.875 | 97.271 |
| after | 976 | 976 | 0 | 0 | 0 | 40.005 | 92.759 |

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
- Faults: proc-kill:n1/gateway, node-kill:n3; status `recovered`.
- Applied as: proc-kill:n1/gateway, node-kill:n3.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 0.048 | 282 |
| s1 | n1 | 0.016 | 294 |
| s2 | n2 | 0.048 | 320 |
| s3 | n2 | 0.272 | 302 |
| s4 | n3 | 0.873 | 267 |
| s5 | n1 | 0.017 | 310 |
| s6 | n5 | 0.022 | 312 |
| s7 | n1 | 0.028 | 283 |

Maximum: 0.873 s.

### Recovery

- Nodes hit: n3; every replica ready 1.876 s after the recovery started (polled every 0.2 s).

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
- Writes: {'ok': 7807, 'timeout': 12}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6998, 'not_found': 10, 'failed': 0}.
