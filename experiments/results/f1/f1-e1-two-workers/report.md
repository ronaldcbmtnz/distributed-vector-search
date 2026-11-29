# Experiment f1-e1-two-workers

## Scope

- Scenario: `e1`.
- Fault: `{'kind': 'docker-kill', 'target': 'ray-worker-1', 'delay_ms': None}`; status: `recovered`.
- Target kind: `ray` (declared by the operator).
- Target URL: `http://127.0.0.1:8080`.
- Commit: `050ed9f4cf2f41b9a3d06b44f39895b91e13568e`; seed: `20261125`.
- Workload: 3000 searches + 3000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The contract stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 6000 |
| Successful operations | 3337 |
| Errors | 2663 (44.38%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 19.843 |
| search latency p95 (ms) | 129.611 |
| search latency p99 (ms) | 142.705 |
| upsert latency p50 (ms) | 26.774 |
| upsert latency p95 (ms) | 2011.732 |
| upsert latency p99 (ms) | 2015.962 |
| Recall@10 vs exact ground truth | 1.000 |
| Searches over deadline + margin (G8: 300 + 100 ms) | 0 (slowest search 177.063 ms) |
| Confirmed writes lost (vs surviving replicas) | 0 of 5337 (unverifiable, shard without survivor: 0) |

## Before / during / after the fault

Fault applied at t=2.222 s and recovered at t=32.735 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 621 | 280 | 341 | 4 | 0 | 26.787 | 133.037 |
| during | 2789 | 2720 | 69 | 69 | 0 | 18.827 | 2007.324 |
| after | 2590 | 0 | 2590 | 2590 | 0 | 2004.306 | 2015.210 |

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
