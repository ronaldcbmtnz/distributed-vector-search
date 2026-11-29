# Experiment f1-e2-shard-down

## Scope

- Scenario: `e2`.
- Fault: `{'kind': 'ray-kill-shard', 'target': 's0', 'delay_ms': None}`; status: `recovered`.
- Target kind: `ray` (declared by the operator).
- Target URL: `http://127.0.0.1:8080`.
- Commit: `050ed9f4cf2f41b9a3d06b44f39895b91e13568e`; seed: `20261125`.
- Workload: 2000 searches over 5000 vectors; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 2000 |
| Successful operations | 2000 |
| Errors | 0 (0.00%) |
| Partial search responses | 811 (40.55%) |
| search latency p50 (ms) | 42.580 |
| search latency p95 (ms) | 75.866 |
| search latency p99 (ms) | 99.073 |
| Recall@10 vs exact ground truth | 0.898 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 166.446 ms) |

## Before / during / after the fault

Fault applied at t=7.546 s and recovered at t=9.472 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 1274 | 1274 | 0 | 0 | 85 | 42.502 | 107.617 |
| during | 343 | 343 | 0 | 0 | 343 | 44.123 | 91.845 |
| after | 383 | 383 | 0 | 0 | 383 | 40.851 | 79.526 |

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
