"""SDK writers with gateway failover, then a final strong read of every id (RJ-01).

A durability workload for the history checker (``experiments.history_checker``, J-15):

1. ``--clients`` threads, each with its own ``DVSClient`` over every gateway (``--base-url`` is a
   comma-separated list: the SDK fails over between them with the same ``request_id``, J-12).
   Client ``i`` owns the ids ``<run>-c<i>-<j>`` (``j < --ids``): it upserts them over and over and
   sometimes deletes one, so overwrites and deletes are exercised and "the last confirmed write
   of an id" is never ambiguous between clients.
2. They write until ``--duration`` seconds pass or ``--stop-file`` appears (a fault script can end
   the load phase that way).
3. Only when **every** writer has finished, each id any client touched is read back with
   ``consistency=strong``. The checker counts a strong read that starts after the last write
   answered as *final*: a confirmed write it misses is a ``lost_write`` (G1).

Histories go to ``<out>/history-<client>.jsonl`` (one per client, the SDK's format). Writes keep
the SDK's retries (``--max-retries``) and final reads retry a few times more, so a failover window
(503) or a gateway that just died does not leave an id unread.

Usage::

    python -m experiments.sdk_writers --base-url http://127.0.0.1:8081,...,http://127.0.0.1:8085 \\
        --out runs/<run>/client --clients 4 --duration 60 --stop-file runs/<run>/stop

Prints a JSON summary (writes by outcome, final reads) and exits 0, or 2 on bad arguments.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dvs.client import DVSClient
from dvs.client.errors import ClientError


@dataclass(frozen=True, slots=True)
class WritersConfig:
    base_urls: tuple[str, ...]
    api_key: str
    out: Path
    run_id: str
    collection: str = "demo"
    dim: int = 128
    clients: int = 4
    ids: int = 100
    duration_s: float = 60.0
    delete_ratio: float = 0.05
    seed: int = 1
    timeout_s: float = 5.0
    max_retries: int = 3
    final_attempts: int = 5
    stop_file: Path | None = None


@dataclass
class WritersSummary:
    writes: Counter[str] = field(default_factory=Counter)  # outcome -> count
    final_reads: Counter[str] = field(default_factory=Counter)  # ok / not_found / failed
    ids_touched: int = 0
    load_s: float = 0.0
    final_s: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "writes": dict(self.writes),
            "final_reads": dict(self.final_reads),
            "ids_touched": self.ids_touched,
            "load_s": round(self.load_s, 3),
            "final_s": round(self.final_s, 3),
        }


def _client(cfg: WritersConfig, index: int, **kw: Any) -> DVSClient:
    return DVSClient(
        base_url=cfg.base_urls,
        api_key=cfg.api_key,
        timeout=cfg.timeout_s,
        max_retries=cfg.max_retries,
        history_path=str(cfg.out / f"history-c{index:02d}.jsonl"),
        client_id=f"{cfg.run_id}-c{index:02d}",
        **kw,
    )


def _stop_requested(cfg: WritersConfig, deadline: float) -> bool:
    return time.monotonic() >= deadline or (cfg.stop_file is not None and cfg.stop_file.exists())


def _write_loop(
    cfg: WritersConfig, index: int, deadline: float, touched: set[str], outcomes: Counter[str]
) -> None:
    rng = random.Random(cfg.seed * 1000 + index)
    ids = [f"{cfg.run_id}-c{index:02d}-{j:04d}" for j in range(cfg.ids)]
    n = 0
    with _client(cfg, index) as client:
        while not _stop_requested(cfg, deadline):
            vid = rng.choice(ids)
            n += 1
            try:
                if vid in touched and rng.random() < cfg.delete_ratio:
                    client.delete(cfg.collection, vid)
                else:
                    vector = [rng.uniform(-1.0, 1.0) for _ in range(cfg.dim)]
                    client.upsert(cfg.collection, vid, vector, {"client": index, "n": n})
                touched.add(vid)
                outcomes["ok"] += 1
            except ClientError as e:  # the history already holds the outcome (error / timeout)
                touched.add(vid)  # an unknown outcome may have been applied: read it back too
                outcomes[type(e).__name__] += 1


def _final_reads(cfg: WritersConfig, index: int, ids: list[str], outcomes: Counter[str]) -> None:
    with _client(cfg, index) as client:
        for vid in sorted(ids):
            for attempt in range(cfg.final_attempts):
                try:
                    client.get(cfg.collection, vid, consistency="strong")
                    outcomes["ok"] += 1
                    break
                except ClientError as e:
                    if e.error_code == "not_found":
                        outcomes["not_found"] += 1
                        break
                    if attempt == cfg.final_attempts - 1:
                        outcomes["failed"] += 1
                    else:
                        time.sleep(0.5 * (attempt + 1))


def run_writers(cfg: WritersConfig) -> WritersSummary:
    """Write phase on every client, then (after all of them) the final strong reads."""
    cfg.out.mkdir(parents=True, exist_ok=True)
    summary = WritersSummary()
    touched: list[set[str]] = [set() for _ in range(cfg.clients)]
    write_outcomes: list[Counter[str]] = [Counter() for _ in range(cfg.clients)]
    start = time.monotonic()
    deadline = start + cfg.duration_s
    threads = [
        threading.Thread(
            target=_write_loop,
            args=(cfg, i, deadline, touched[i], write_outcomes[i]),
            name=f"writer-{i}",
        )
        for i in range(cfg.clients)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    summary.load_s = time.monotonic() - start

    final_start = time.monotonic()  # strictly after every write answered: "final" reads (G1)
    read_outcomes: list[Counter[str]] = [Counter() for _ in range(cfg.clients)]
    readers = [
        threading.Thread(
            target=_final_reads,
            args=(cfg, i, list(touched[i]), read_outcomes[i]),
            name=f"reader-{i}",
        )
        for i in range(cfg.clients)
    ]
    for t in readers:
        t.start()
    for t in readers:
        t.join()
    summary.final_s = time.monotonic() - final_start
    for c in write_outcomes:
        summary.writes.update(c)
    for c in read_outcomes:
        summary.final_reads.update(c)
    summary.ids_touched = sum(len(t) for t in touched)
    return summary


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--base-url", default=os.environ.get("DVS_BASE_URL", ""))
    p.add_argument("--api-key", default=os.environ.get("DVS_API_KEY", "dev-key-rw"))
    p.add_argument("--out", required=True, type=Path, help="directory for history-*.jsonl")
    p.add_argument(
        "--run-id", default=None, help="prefix of the ids (default: the out dir's parent)"
    )
    p.add_argument("--collection", default="demo")
    p.add_argument("--dim", type=int, default=128)
    p.add_argument("--clients", type=int, default=4)
    p.add_argument("--ids", type=int, default=100, help="ids per client")
    p.add_argument("--duration", type=float, default=60.0, help="seconds of writes at most")
    p.add_argument("--delete-ratio", type=float, default=0.05)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--timeout", type=float, default=5.0, help="per HTTP request, seconds")
    p.add_argument("--max-retries", type=int, default=3)
    p.add_argument("--stop-file", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    urls = tuple(u.strip() for u in args.base_url.split(",") if u.strip())
    if not urls or args.clients < 1 or args.ids < 1 or args.duration <= 0:
        print("sdk_writers: need --base-url, clients >= 1, ids >= 1, duration > 0", file=sys.stderr)
        return 2
    if not 0.0 <= args.delete_ratio < 1.0:
        print("sdk_writers: --delete-ratio must be in [0, 1)", file=sys.stderr)
        return 2
    run_id = args.run_id or args.out.resolve().parent.name
    cfg = WritersConfig(
        base_urls=urls,
        api_key=args.api_key,
        out=args.out,
        run_id=run_id,
        collection=args.collection,
        dim=args.dim,
        clients=args.clients,
        ids=args.ids,
        duration_s=args.duration,
        delete_ratio=args.delete_ratio,
        seed=args.seed,
        timeout_s=args.timeout,
        max_retries=args.max_retries,
        stop_file=args.stop_file,
    )
    summary = run_writers(cfg)
    print(json.dumps(summary.as_dict(), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
