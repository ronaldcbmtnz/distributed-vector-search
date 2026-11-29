# Experiment f1-e2-slow-shard

## Scope

- Scenario: `e2`.
- Fault: `{'kind': 'ray-delay', 'target': 's1', 'delay_ms': 500.0}`; status: `recovered`.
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
| Partial search responses | 280 (14.00%) |
| search latency p50 (ms) | 40.981 |
| search latency p95 (ms) | 304.502 |
| search latency p99 (ms) | 318.239 |
| Recall@10 vs exact ground truth | 0.964 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 344.911 ms) |

## Before / during / after the fault

Fault applied at t=8.092 s and recovered at t=19.936 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 1315 | 1315 | 0 | 0 | 16 | 40.340 | 303.952 |
| during | 530 | 530 | 0 | 0 | 264 | 162.417 | 331.657 |
| after | 155 | 155 | 0 | 0 | 0 | 31.680 | 65.785 |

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
