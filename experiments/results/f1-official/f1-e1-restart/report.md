# Experiment f1-e1-restart

## Scope

- Scenario: `e1`.
- Fault: `{'kind': 'kill-pid', 'target': 's0/r0', 'delay_ms': None}`; status: `recovered`.
- Target kind: `ray` (declared by the operator).
- Target URL: `http://127.0.0.1:8080`.
- Commit: `86069bbd434b44e2a1ef3940a4322214f85bf4c5`; seed: `20261125`.
- Workload: 2000 searches + 2000 upserts; clients=8, top-k=10; dataset=5000 vectors × 128 dimensions.

The target kind is an operator declaration. The T119b stub is a single in-memory process and cannot demonstrate shard failures or partial-result resilience.

## Results

| Metric | Result |
|---|---:|
| Requests | 4000 |
| Successful operations | 3703 |
| Errors | 297 (7.42%) |
| Partial search responses | 0 (0.00%) |
| search latency p50 (ms) | 29.687 |
| search latency p95 (ms) | 53.122 |
| search latency p99 (ms) | 73.270 |
| upsert latency p50 (ms) | 26.834 |
| upsert latency p95 (ms) | 48.338 |
| upsert latency p99 (ms) | 71.624 |
| Recall@10 vs exact ground truth | 1.000 |

## Before / during / after the fault

Fault applied at t=5.497 s and recovered at t=11.645 s (from the first operation; by invocation time). An operation invoked just before `fault_applied` may already be affected: the event is written when the injection command returns.

| Window | Ops | Searches | Writes | Errors | Partial | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 1473 | 675 | 798 | 2 | 0 | 27.200 | 77.209 |
| during | 1407 | 770 | 637 | 147 | 0 | 29.195 | 69.165 |
| after | 1120 | 555 | 565 | 148 | 0 | 29.396 | 70.360 |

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
