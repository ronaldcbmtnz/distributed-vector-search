"""Reads through ONE gateway during a partition (RJ-07): what a client of the minority sees.

Every `--interval` seconds, until `--duration` passes, through `--gateway` only (no failover, no
retries, so each answer is that gateway's):
- a `get` with `strong` of every write-probe id of the runner (`runner_native.probe_ids`): from
  the minority it must fail (503) or time out, never return data that misses a confirmed write;
- a `get` with `eventual` of the same ids: from the minority it may be behind, never invented;
- a `search` with `eventual`: served by the minority's ready replicas (C4-2), with its coverage.

The SDK histories go to `<run>/client/history-minority-<gateway port>.jsonl`, so the history
checker judges them with the rest of the run (`stale_strong_read`, `phantom`, ...).

    python -m experiments.partition_probe --run-dir runs/<run> --run-id <run> \\
        --gateway http://127.0.0.1:8081 --duration 12
"""

from __future__ import annotations

import argparse
import json
import random
import time
from collections import Counter
from pathlib import Path

from dvs.client import DVSClient
from dvs.client.errors import ClientError
from experiments.runner_native import probe_ids


def run_probe(
    run_dir: Path,
    run_id: str,
    gateway: str,
    duration_s: float,
    *,
    interval_s: float = 0.5,
    shards: int = 8,
    collection: str = "demo",
    dim: int = 128,
    api_key: str = "dev-key-rw",
) -> dict[str, Counter[str]]:
    ids = probe_ids(run_id, shards, collection)
    port = gateway.rstrip("/").rsplit(":", 1)[-1]
    outcomes: dict[str, Counter[str]] = {
        "strong": Counter(),
        "eventual": Counter(),
        "search": Counter(),
    }
    rng = random.Random(7)
    deadline = time.monotonic() + duration_s
    with DVSClient(
        base_url=gateway,
        api_key=api_key,
        timeout=3.0,
        max_retries=0,
        history_path=str(run_dir / "client" / f"history-minority-{port}.jsonl"),
        client_id=f"{run_id}-minority-{port}",
    ) as client:
        while time.monotonic() < deadline:
            for vid in ids:
                for level in ("strong", "eventual"):
                    try:
                        client.get(collection, vid, consistency=level)
                        outcomes[level]["ok"] += 1
                    except ClientError as e:
                        outcomes[level][str(e.status_code or type(e).__name__)] += 1
            try:
                body = client.search(collection, [rng.uniform(-1, 1) for _ in range(dim)], k=5)
                key = "complete" if not body.get("partial") else f"partial {body.get('coverage')}"
                outcomes["search"][key] += 1
            except ClientError as e:
                outcomes["search"][str(e.status_code or type(e).__name__)] += 1
            time.sleep(interval_s)
    return outcomes


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--run-dir", type=Path, required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--gateway", required=True)
    p.add_argument("--duration", type=float, required=True)
    p.add_argument("--interval", type=float, default=0.5)
    args = p.parse_args(argv)
    result = run_probe(
        args.run_dir, args.run_id, args.gateway, args.duration, interval_s=args.interval
    )
    print(json.dumps({k: dict(v) for k, v in result.items()}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
