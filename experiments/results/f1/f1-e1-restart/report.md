# Experiment f1-e1-restart

## Scope

- Scenario: `e1`.
- Fault: `{'kind': 'kill-pid', 'target': 's0/r0', 'delay_ms': None}`; status: `recovered`.
- Target kind: `ray` (declared by the operator).
- Target URL: `http://127.0.0.1:8080`.
- Commit: `050ed9f4cf2f41b9a3d06b44f39895b91e13568e`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3704 |
| Errors | 296 (7.40%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 28.833 |
| search latency p95 (ms) | 51.905 |
| search latency p99 (ms) | 74.198 |
| upsert latency p50 (ms) | 26.314 |
| upsert latency p95 (ms) | 44.115 |
| upsert latency p99 (ms) | 64.828 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 139.864 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 6704 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=5.498 s and recovered at t=11.698 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 1477 | 677 | 800 | 1 | 0 | 27.134 | 68.822 |
| during | 1473 | 776 | 697 | 163 | 0 | 28.260 | 67.606 |
| after | 1050 | 547 | 503 | 132 | 0 | 27.246 | 67.259 |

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
