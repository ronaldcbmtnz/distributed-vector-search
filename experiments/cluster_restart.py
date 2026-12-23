"""Restart of the whole cluster (or of some nodes) under searches: does any answer hide what is
missing?

A replica that restarts rebuilds its state from its log and must not serve reads until it has
caught up (report §3.5). This experiment loads a dataset, waits until it is applied everywhere and
then, `--rounds` times, kills the chosen nodes at once and starts them again while one client per
gateway repeats the same `eventual` search. Nothing is written meanwhile, so the right answer never
changes and every answer is one of:
- complete and right: the same ids as before the restart;
- marked: `partial: true` (or an HTTP error): the client knows that something is missing;
- **unmarked and incomplete**: `partial: false` with other ids. There must be none.

It also counts, in the storage logs, the replicas that said they were ready before applying the
log they had just recovered. Writes `runs/<run>/run.json`.

    DVS_RUN_ID=x make up-native && python -m experiments.cluster_restart --run-id x
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

import numpy as np

from dvs.client import DVSClient
from dvs.client.errors import ClientError
from experiments.faults_native import GATEWAYS, NODES, PROJECT
from experiments.runner import _git_commit, _utc_now, _write_json

ROOT = Path(__file__).resolve().parents[1]
COLLECTION, DIM, K = "demo", 128, 10


def classify(answers: Iterable[dict[str, Any]], truth: Sequence[str]) -> dict[str, Any]:
    """Count the answers of one round. `ids` is None for an answer that is an error."""
    counts = {"complete_and_right": 0, "marked_partial": 0, "errors": 0}
    unmarked: list[dict[str, Any]] = []
    for a in answers:
        if a["ids"] is None:
            counts["errors"] += 1
        elif a["partial"]:
            counts["marked_partial"] += 1
        elif list(a["ids"]) == list(truth):
            counts["complete_and_right"] += 1
        else:
            unmarked.append(a)
    return {
        **counts,
        "unmarked_incomplete": len(unmarked),
        "unmarked_from_s": min((a["at_s"] for a in unmarked), default=None),
        "unmarked_to_s": max((a["at_s"] for a in unmarked), default=None),
        "examples": unmarked[:3],
    }


def ready_too_early(events: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Restarted replicas that were ready before applying the entries read from their own disk.

    Every entry was committed long before the restart (nothing is written after the load), so a
    caught-up replica has applied at least all of them."""
    events = list(events)
    recovered = {
        (e["incarnation"], e["replica_id"]): int(e.get("recovered_entries") or 0)
        for e in events
        if e.get("event") == "replica.not_ready"
    }
    restarted = early = 0
    examples: list[dict[str, Any]] = []
    for e in events:
        entries = recovered.get((e.get("incarnation"), e.get("replica_id")), 0)
        if e.get("event") != "replica.ready" or entries == 0:
            continue
        restarted += 1
        if e["applied_seq"] < entries:
            early += 1
            if len(examples) < 3:
                examples.append(
                    {
                        "replica_id": e["replica_id"],
                        "role": e.get("role"),
                        "applied_when_ready": e["applied_seq"],
                        "entries_in_its_log": entries,
                    }
                )
    return {"replicas_restarted": restarted, "ready_too_early": early, "examples": examples}


def _load(client: DVSClient, vectors: np.ndarray, batch: int = 500) -> None:
    for start in range(0, len(vectors), batch):
        items = [
            {
                "id": f"v{i}",
                "vector": vectors[i].tolist(),
                "metadata": {"i": i},
                "request_id": f"load-{i}",
            }
            for i in range(start, min(start + batch, len(vectors)))
        ]
        for attempt in range(6):
            results = client.batch(COLLECTION, items)["results"]
            items = [item for item, r in zip(items, results, strict=True) if not r.get("ok")]
            if not items:
                break
            time.sleep(0.5 * (attempt + 1))
        if items:
            raise RuntimeError(f"{len(items)} vectors not confirmed")


def _round(nodes: Sequence[str], query: list[float], watch_s: float) -> list[dict[str, Any]]:
    containers = [f"{PROJECT}-{n}-1" for n in nodes]
    subprocess.run(["docker", "kill", *containers], check=True, capture_output=True, timeout=60)
    time.sleep(2.0)
    answers: list[dict[str, Any]] = []
    stop = threading.Event()
    started = time.monotonic()

    def client_of(node: str, url: str) -> None:
        with DVSClient(url, "dev-key-rw", timeout=2.0, max_retries=0) as client:
            while not stop.is_set():
                answer: dict[str, Any] = {
                    "at_s": round(time.monotonic() - started, 3),
                    "gateway": node,
                }
                try:
                    r = client.search(COLLECTION, query, k=K)
                    answer |= {
                        "partial": r["partial"],
                        "coverage": r["coverage"],
                        "ids": [hit["id"] for hit in r["results"]],
                    }
                except ClientError as e:
                    answer |= {"status": e.status_code or type(e).__name__, "ids": None}
                answers.append(answer)
                # any HTTP answer clears the suspicion of a gateway that refused a connection
                stop.wait(0.01)

    threads = [threading.Thread(target=client_of, args=item) for item in GATEWAYS.items()]
    for thread in threads:
        thread.start()
    try:
        subprocess.run(
            ["docker", "start", *containers], check=True, capture_output=True, timeout=60
        )
        time.sleep(watch_s)
    finally:
        stop.set()
        for thread in threads:
            thread.join(timeout=10)
    return answers


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    p.add_argument("--run-id", required=True, help="also the DVS_RUN_ID of the cluster (its logs)")
    p.add_argument("--nodes", default=",".join(NODES), help="killed and started at once")
    p.add_argument("--vectors", type=int, default=20_000)
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--watch", type=float, default=12.0, help="seconds after each start")
    args = p.parse_args(argv)
    run_dir = ROOT / "runs" / args.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    nodes = [n for n in args.nodes.split(",") if n]
    run: dict[str, Any] = {
        "run_id": args.run_id,
        "command": "python -m experiments.cluster_restart",
        "git_commit": _git_commit(),
        "started_at": _utc_now(),
        "vectors": args.vectors,
        "nodes_restarted": nodes,
        "status": "failed",
        "rounds": [],
    }
    try:
        vectors = np.random.default_rng(7).normal(size=(args.vectors, DIM)).astype(np.float32)
        query = vectors[3].tolist()
        with DVSClient(list(GATEWAYS.values()), "dev-key-rw", timeout=20.0) as client:
            _load(client, vectors)
            time.sleep(2.0)  # the followers apply the last entries
            before = client.search(COLLECTION, query, k=K, deadline_ms=5000)
            if before["partial"]:
                raise RuntimeError("the search was partial before any restart")
            truth = [hit["id"] for hit in before["results"]]
        for number in range(1, args.rounds + 1):
            answers = _round(nodes, query, args.watch)
            result = {"round": number, "answers": len(answers), **classify(answers, truth)}
            run["rounds"].append(result)
            print({k: v for k, v in result.items() if k != "examples"})
        logs = sorted((run_dir / "logs").glob("storage-*.jsonl"))
        events = [json.loads(x) for f in logs for x in f.read_text(encoding="utf-8").splitlines()]
        run["replicas"] = ready_too_early(events)
        run["unmarked_incomplete"] = sum(r["unmarked_incomplete"] for r in run["rounds"])
        run["status"] = "completed"
        print(run["replicas"])
    finally:
        run["finished_at"] = _utc_now()
        _write_json(run_dir / "run.json", run)
    ok = run["unmarked_incomplete"] == 0 and run["replicas"]["ready_too_early"] == 0
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
