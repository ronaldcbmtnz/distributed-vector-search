# Experiment f2-rj05-e-two-nodes

## Scope

- Scenario: `e1`.
- Fault: `node-kill:n1, node-kill:n2`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `577212c82a492449e2d731627d30077d0d954256`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3969 |
| Errors | 31 (0.78%) |
| Partial search responses | 87 (4.35%) |
| search latency p50 (ms) | 52.348 |
| search latency p95 (ms) | 267.838 |
| search latency p99 (ms) | 515.952 |
| upsert latency p50 (ms) | 20.947 |
| upsert latency p95 (ms) | 131.594 |
| upsert latency p99 (ms) | 655.026 |
| Recall@10 vs exact ground truth | 0.961 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 51 (slowest search 855.225 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7929 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.817 s and recovered at t=13.315 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 544 | 216 | 328 | 4 | 4 | 35.432 | 556.555 |
| during | 1070 | 482 | 588 | 27 | 24 | 49.794 | 600.634 |
| after | 2386 | 1302 | 1084 | 0 | 59 | 42.586 | 550.151 |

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
- Faults: node-kill:n1, node-kill:n2; status `recovered`.
- Applied as: node-kill:n1, node-kill:n2.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n1 | 4.103 | 304 |
| s1 | n4 | 0.061 | 326 |
| s2 | n4 | 0.055 | 318 |
| s3 | n1 | 2.094 | 306 |
| s4 | n2 | 1.969 | 327 |
| s5 | n1 | 3.78 | 303 |
| s6 | n1 | 2.888 | 308 |
| s7 | n4 | 0.396 | 329 |

Maximum: 4.103 s.

### Recovery

- Nodes hit: n1, n2; every replica ready 3.997 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 13 |
| `raft.leader_elected` | 5 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 16 |
| `replica.not_ready` | 16 |

Step-downs by reason: none. Elections counted by Status: 13.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7929, 'timeout': 54}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6978, 'not_found': 30, 'failed': 0}.
