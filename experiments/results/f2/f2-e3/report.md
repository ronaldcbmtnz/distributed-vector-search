# Experiment f2-e3

## Scope

- Scenario: `e3`.
- Fault: `none (baseline)`; status: `not requested`.
- Target kind: `native` (declared by the operator).
- Target URL: `http://127.0.0.1:8081`.
- Commit: `5ee61151f6cb37ccb02511c2e0f4683cf508002d`; seed: `20261125`.
- Workload: 4 writers + 4 readers over shared IDs; 2000 operations per role; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 4000 |
| Errors | 0 (0.00%) |
| Partial search responses | n/a (no searches) |
| get latency p50 (ms) | 4.635 |
| get latency p95 (ms) | 6.747 |
| get latency p99 (ms) | 7.996 |
| upsert latency p50 (ms) | 7.640 |
| upsert latency p95 (ms) | 11.436 |
| upsert latency p99 (ms) | 13.504 |
| Recall@10 vs exact ground truth | n/a |
| Confirmed writes lost (vs surviving replicas) | 0 of 7016 (unverifiable, shard without survivor: 0) |
| E3 snapshots checked | 2000 |
| E3 mixed versions | 0 |
| E3 invalid snapshots | 0 |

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
- Faults: none; status `not requested`.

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
- Writes: {'ok': 7016}; reads: {'eventual': 2000, 'read_your_writes': 0, 'strong': 5016, 'final': 5016, 'failed': 0, 'unchecked': 0}.
- Final strong reads: {'ids': 5016, 'found': 5016, 'not_found': 0, 'failed': 0}.
