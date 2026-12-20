# Experiment f2-rj05-b-gateway-storage

## Scope

- Scenario: `e1`.
- Fault: `proc-kill:leader:s1/storage, proc-kill:follower:s1/gateway`; status: `recovered`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `212347be7fc47f0e44a6c9659383df9a1e5a23d3`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3974 |
| Errors | 26 (0.65%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 37.134 |
| search latency p95 (ms) | 65.796 |
| search latency p99 (ms) | 85.193 |
| upsert latency p50 (ms) | 21.479 |
| upsert latency p95 (ms) | 59.271 |
| upsert latency p99 (ms) | 107.855 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 122.505 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 7687 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.266 s and recovered at t=12.315 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 587 | 236 | 351 | 0 | 0 | 33.791 | 74.408 |
| during | 2377 | 933 | 1444 | 26 | 0 | 33.545 | 102.377 |
| after | 1036 | 831 | 205 | 0 | 0 | 34.038 | 76.112 |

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
| s0 | n1 | 1.512 | 290 |
| s1 | n1 | 1.198 | 254 |
| s2 | n1 | 1.399 | 305 |
| s3 | n5 | 0.091 | 278 |
| s4 | n2 | 0.228 | 280 |
| s5 | n3 | 0.067 | 274 |
| s6 | n5 | 0.13 | 277 |
| s7 | n1 | 1.067 | 295 |

Maximum: 1.512 s.

### Recovery

- Nodes hit: n1; every replica ready 0.158 s after the recovery started (polled every 0.2 s).

### Raft and replica events

| Event | Count |
|---|---:|
| `raft.election_started` | 4 |
| `raft.leader_elected` | 4 |
| `raft.stepped_down` | 0 |
| `raft.truncated` | 0 |
| `replica.ready` | 8 |
| `replica.not_ready` | 8 |

Step-downs by reason: none. Elections counted by Status: 4.

### History check (G1-G7)

- ok: **True**, violations: 0, invalid: 0.
- Writes: {'ok': 7687, 'timeout': 37}; reads: {'eventual': 0, 'read_your_writes': 0, 'strong': 7008, 'final': 7008, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 7008, 'found': 6982, 'not_found': 26, 'failed': 0}.
