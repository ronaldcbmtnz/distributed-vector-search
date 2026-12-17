# Experiment f2-rj05-b-gateway-storage

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s1/storage, proc-kill:follower:s1/gateway`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `3c87585fef61b663e931f92e99e9f1f620434558-dirty`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3984 |
| Errors | 16 (0.40%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 38.883 |
| search latency p95 (ms) | 71.363 |
| search latency p99 (ms) | 87.286 |
| upsert latency p50 (ms) | 19.928 |
| upsert latency p95 (ms) | 62.478 |
| upsert latency p99 (ms) | 101.015 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 117.735 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7750 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.265 s and recovered at t=12.316 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 601 | 228 | 373 | 3 | 0 | 32.732 | 79.858 |
| during | 2404 | 869 | 1535 | 13 | 0 | 33.227 | 98.205 |
| after | 995 | 903 | 92 | 0 | 0 | 34.694 | 79.080 |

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
- Faults: proc-kill:leader:s1/storage, proc-kill:follower:s1/gateway; status `recovered`.
- Applied as: proc-kill:n1/storage, proc-kill:n2/gateway.

### Failover per shard

From the moment every fault was in place to the first write that started after it and was confirmed, as a client sees it (a write probe per shard; a stuck gateway costs its timeout). With few writes per shard the value is an upper bound.

| Shard | Leader at the fault | Failover (s) | Writes after the fault |
|---|---|---:|---:|
| s0 | n2 | 0.083 | 306 |
| s1 | n1 | 1.289 | 254 |
| s2 | n4 | 0.024 | 320 |
| s3 | n5 | 0.056 | 279 |
| s4 | n4 | 0.043 | 286 |
| s5 | n3 | 0.058 | 279 |
| s6 | n1 | 1.18 | 266 |
| s7 | n3 | 0.072 | 308 |

Maximum: 1.289 s.

### Recovery

- Nodes hit: n1; every replica ready 0.129 s after the recovery started (polled every 0.2 s).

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
- Writes: {'ok': 7750, 'timeout': 21}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6992, 'not_found': 16, 'failed': 0}.
