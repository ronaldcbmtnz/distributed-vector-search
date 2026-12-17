"""Measurements for the calibration of timeouts and capacity (RJ-04), on the native Compose.

The phase 2 runner (`runner_native.py`) loads its dataset on every run and stops after a fixed
number of operations; RJ-04 needs the opposite: load once, then measure for a fixed time. Every
command writes a JSON result (and prints it) with the monotonic window it measured, so the
storage and gateway logs of the same window can be counted (containers share the host's
monotonic clock).

    config   a variant of deploy/native/config.native.yaml (``--set key=value``) and a Compose
             override that mounts it on the 5 nodes, for ``make up-native COMPOSE_NATIVE=...``
    load     generate (once, cached) and load a dataset of N vectors
    search   N closed-loop search clients for D seconds: searches/s, latency, partial results,
             deadline (G8), hedges and elections in the window          (RNF-2, `attempt`)
    soak     SDK writers (experiments/sdk_writers.py, final strong reads, history checker) plus
             search clients for D seconds: elections, write latency and write timeouts in the
             window                                                     (0 spurious elections,
                                                                         `write`)
    cpu      mean CPU of every dvs-f2 container over S seconds (docker stats)  (`status_poll_ms`)

The orchestration (fresh cluster per measurement) is experiments/rj04_calibration.sh.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

import numpy as np
import yaml

from dvs.client import DVSClient
from dvs.client.errors import ClientError
from experiments.analysis import DEFAULT_DEADLINE_MS, G8_MARGIN_MS, percentile
from experiments.data_gen import DatasetParams, generate_and_write
from experiments.history_checker import check_histories
from experiments.native_status import fetch
from experiments.runner_native import load_with_retries
from experiments.sdk_writers import WritersConfig, run_writers

ROOT = Path(__file__).resolve().parents[1]
DEPLOYED = ROOT / "deploy" / "native" / "config.native.yaml"
NODES = ("n1", "n2", "n3", "n4", "n5")
GATEWAYS = ",".join(f"http://127.0.0.1:{8080 + i}" for i in range(1, 6))
#: Events counted in every measured window (agreement A8).
EVENTS = (
    "raft.pre_vote_started",
    "raft.election_started",
    "raft.leader_elected",
    "raft.stepped_down",
    "search.hedge",
    "write.timeout",
    "write.leadership_lost",
)


# ── configuration variants ───────────────────────────────────────────────────────────────────


def set_dotted(raw: dict[str, Any], key: str, value: Any) -> None:
    """`raw[a][b] = value` for key "a.b"; the sections must exist (no typo creates one)."""
    *path, last = key.split(".")
    node = raw
    for part in path:
        if not isinstance(node.get(part), dict):
            raise KeyError(f"no section {part!r} in {key!r}")
        node = node[part]
    if last not in node:
        raise KeyError(f"no key {last!r} in {key!r}")
    node[last] = value


def write_variant(out: Path, sets: Sequence[str], base: Path = DEPLOYED) -> dict[str, Path]:
    """`out/config.native.yaml` (the deployed file with `sets` applied, each "key=YAML value")
    and `out/compose.override.yml`, which mounts it on the 5 nodes instead of the deployed one."""
    raw = yaml.safe_load(base.read_text(encoding="utf-8"))
    for item in sets:
        key, eq, value = item.partition("=")
        if not eq:
            raise ValueError(f"expected key=value, got {item!r}")
        set_dotted(raw, key.strip(), yaml.safe_load(value))
    out.mkdir(parents=True, exist_ok=True)
    config = (out / "config.native.yaml").resolve()
    config.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    mount = f"{config}:/workspace/deploy/native/config.native.yaml:ro"
    override = {
        "services": {
            node: {
                "volumes": [
                    f"{node}-data:/data",
                    f"{(ROOT / 'runs').resolve()}:/runs",
                    mount,
                ]
            }
            for node in NODES
        }
    }
    compose = out / "compose.override.yml"
    compose.write_text(yaml.safe_dump(override, sort_keys=False), encoding="utf-8")
    return {"config": config, "compose": compose.resolve()}


# ── windows: logs and status ─────────────────────────────────────────────────────────────────


def count_events(
    log_dir: Path, start: float, end: float, names: Iterable[str] = EVENTS
) -> dict[str, Any]:
    """Events of `names` with `mono` in [start, end], in total and by process."""
    wanted = set(names)
    total: Counter[str] = Counter()
    by_process: dict[str, Counter[str]] = {}
    for path in sorted(log_dir.glob("*.jsonl")):
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if '"event"' not in line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            name, mono = event.get("event"), event.get("mono")
            if name in wanted and isinstance(mono, int | float) and start <= mono <= end:
                total[name] += 1
                by_process.setdefault(path.stem.rsplit("-", 1)[0], Counter())[name] += 1
    return {
        "total": {name: total.get(name, 0) for name in sorted(wanted)},
        "by_process": {p: dict(c) for p, c in sorted(by_process.items())},
    }


def elections_by_status(gateways: str, admin_key: str) -> dict[str, int]:
    """The `elections` counter of every replica (it only grows while its process lives)."""
    status = fetch(gateways.split(","), admin_key)
    return {
        r["replica_id"]: int(r.get("elections", 0)) for r in status["replicas"] if "error" not in r
    }


def elections_between(before: dict[str, int], after: dict[str, int]) -> int:
    return sum(max(0, after.get(rid, 0) - n) for rid, n in before.items())


# ── statistics ───────────────────────────────────────────────────────────────────────────────


def latency_stats(latencies_ms: Sequence[float]) -> dict[str, float | None]:
    values = list(latencies_ms)

    def p(q: float) -> float | None:
        v = percentile(values, q)
        return None if v is None else round(v, 2)

    return {
        "p50_ms": p(50),
        "p95_ms": p(95),
        "p99_ms": p(99),
        "p999_ms": p(99.9),
        "max_ms": round(max(values), 2) if values else None,
    }


def search_stats(rows: Sequence[dict[str, Any]], duration_s: float) -> dict[str, Any]:
    """Rows of the search loop: {"latency_ms", "outcome": ok|partial|error:<code>, "coverage"}.

    `full_per_second` counts the work done (shards answered / all shards): closed-loop clients
    that wait the whole deadline answer about clients / deadline per second, complete or not."""
    outcomes = Counter(r["outcome"] for r in rows)
    answered = [r for r in rows if not r["outcome"].startswith("error")]
    bound = DEFAULT_DEADLINE_MS + G8_MARGIN_MS
    return {
        "searches": len(rows),
        "per_second": round(len(answered) / duration_s, 2) if duration_s > 0 else None,
        "full_per_second": round(sum(r.get("coverage", 1.0) for r in answered) / duration_s, 2)
        if duration_s > 0
        else None,
        "outcomes": dict(outcomes),
        "partial_pct": round(100 * outcomes["partial"] / len(answered), 2) if answered else None,
        "over_deadline_g8": sum(r["latency_ms"] > bound for r in answered),
        **latency_stats([r["latency_ms"] for r in answered]),
    }


def write_stats(histories: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Writes of the SDK histories (client view, SDK retries included)."""
    outcomes: Counter[str] = Counter()
    latencies = []
    for h in histories:
        if h.get("op") not in ("upsert", "delete", "insert", "update"):
            continue
        outcomes[str(h.get("outcome"))] += 1
        if h.get("outcome") == "ok" and h.get("t_resp_mono") is not None:
            latencies.append(1000 * (h["t_resp_mono"] - h["t_inv_mono"]))
    return {"writes": dict(outcomes), **latency_stats(latencies)}


def read_histories(client_dir: Path) -> list[dict[str, Any]]:
    out = []
    for path in sorted(client_dir.glob("history-*.jsonl")):
        out.extend(json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x)
    return out


# ── workloads ────────────────────────────────────────────────────────────────────────────────


def dataset(vectors: int, seed: int, cache: Path) -> Path:
    """The dataset of `vectors` vectors (generated once into `cache`)."""
    target = cache / f"demo-{vectors}-{seed}"
    if not (target / "demo" / "ids.txt").exists():
        generate_and_write(
            DatasetParams(
                name="demo",
                seed=seed,
                n=vectors,
                dim=128,
                n_clusters=32,
                metric="L2",
                n_queries=1000,
                k_gt=10,
                output_dir=target,
            )
        )
    return target / "demo"


def search_loop(
    gateways: str,
    api_key: str,
    queries: np.ndarray,
    clients: int,
    duration_s: float,
    k: int = 10,
) -> list[dict[str, Any]]:
    """`clients` closed-loop clients (no retries: a capacity measure), each over the 5 gateways."""
    rows: list[dict[str, Any]] = []
    lock = threading.Lock()
    deadline = time.monotonic() + duration_s

    def one(index: int) -> None:
        rng = random.Random(index)
        local = []
        with DVSClient(base_url=gateways, api_key=api_key, timeout=5.0, max_retries=0) as c:
            while time.monotonic() < deadline:
                q = queries[rng.randrange(len(queries))].tolist()
                t0 = time.monotonic()
                coverage = 0.0
                try:
                    reply = c.search("demo", q, k=k)
                    outcome = "partial" if reply.get("partial") else "ok"
                    coverage = float(reply.get("coverage", 1.0))
                except ClientError as e:
                    outcome = f"error:{e.error_code or e.status_code or type(e).__name__}"
                elapsed_ms = 1000 * (time.monotonic() - t0)
                local.append({"latency_ms": elapsed_ms, "outcome": outcome, "coverage": coverage})
        with lock:
            rows.extend(local)

    threads = [threading.Thread(target=one, args=(i,), name=f"search-{i}") for i in range(clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return rows


# ── commands ─────────────────────────────────────────────────────────────────────────────────


def _window(args: argparse.Namespace, start: float, end: float) -> dict[str, Any]:
    out: dict[str, Any] = {"mono_start": start, "mono_end": end}
    if args.logs:
        out["events"] = count_events(Path(args.logs), start, end)
    return out


def cmd_search(args: argparse.Namespace) -> dict[str, Any]:
    data = dataset(args.vectors, args.seed, Path(args.cache))
    queries = np.load(data / "queries.npy", allow_pickle=False)
    before = elections_by_status(args.gateways, args.admin_key)
    start = time.monotonic()
    rows = search_loop(args.gateways, args.api_key, queries, args.clients, args.duration)
    end = time.monotonic()
    after = elections_by_status(args.gateways, args.admin_key)
    stats = search_stats(rows, end - start)
    result = {"command": "search", "clients": args.clients, "vectors": args.vectors, **stats}
    result.update(_window(args, start, end))
    if "events" in result and stats["searches"]:
        hedges = result["events"]["total"]["search.hedge"]
        result["hedges_per_search"] = round(hedges / stats["searches"], 4)
    result["elections_by_status"] = elections_between(before, after)
    return result


def cmd_soak(args: argparse.Namespace) -> dict[str, Any]:
    data = dataset(args.vectors, args.seed, Path(args.cache))
    queries = np.load(data / "queries.npy", allow_pickle=False)
    client_dir = Path(args.out).parent / "client"
    writers = WritersConfig(
        base_urls=tuple(args.gateways.split(",")),
        api_key=args.api_key,
        out=client_dir,
        run_id=Path(args.out).parent.name,
        clients=args.writers,
        duration_s=args.duration,
    )
    before = elections_by_status(args.gateways, args.admin_key)
    start = time.monotonic()
    rows: list[dict[str, Any]] = []
    searcher = threading.Thread(
        target=lambda: rows.extend(
            search_loop(args.gateways, args.api_key, queries, args.searchers, args.duration)
        ),
        name="searchers",
    )
    if args.searchers:
        searcher.start()
    summary = run_writers(writers)  # writes for `duration`, then the final strong reads
    if args.searchers:
        searcher.join()
    end = time.monotonic()
    after = elections_by_status(args.gateways, args.admin_key)
    result: dict[str, Any] = {
        "command": "soak",
        "vectors": args.vectors,
        "writers": args.writers,
        "searchers": args.searchers,
        "duration_s": args.duration,
        "search": search_stats(rows, args.duration) if rows else None,
        **write_stats(read_histories(client_dir)),
        "writers_summary": summary.as_dict(),
        "elections_by_status": elections_between(before, after),
    }
    result.update(_window(args, start, end))
    check = check_histories([client_dir])
    result["checker"] = {
        "ok": check["ok"],
        "violations": check["total_violations"],
        "writes": check["writes"],
        "final_reads": check["reads"]["final"],
    }
    return result


def cmd_cpu(args: argparse.Namespace) -> dict[str, Any]:
    samples: dict[str, list[float]] = {}
    deadline = time.monotonic() + args.seconds
    while time.monotonic() < deadline:
        out = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        ).stdout
        for line in out.splitlines():
            row = json.loads(line)
            if "dvs-f2" in row["Name"]:
                samples.setdefault(row["Name"], []).append(float(row["CPUPerc"].rstrip("%")))
    return {
        "command": "cpu",
        "seconds": args.seconds,
        "cpu_pct_mean": {n: round(sum(v) / len(v), 2) for n, v in sorted(samples.items())},
        "samples": {n: len(v) for n, v in sorted(samples.items())},
    }


def cmd_load(args: argparse.Namespace) -> dict[str, Any]:
    data = dataset(args.vectors, args.seed, Path(args.cache))
    start = time.monotonic()
    with DVSClient(base_url=args.gateways, api_key=args.api_key, timeout=30.0, max_retries=3) as c:
        load = load_with_retries(c, "demo", data, "rj04", 500)
    return {"command": "load", "vectors": args.vectors, "seconds": time.monotonic() - start, **load}


def cmd_config(args: argparse.Namespace) -> dict[str, Any]:
    paths = write_variant(Path(args.out), args.set or [])
    return {"command": "config", "set": args.set or [], **{k: str(v) for k, v in paths.items()}}


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--gateways", default=GATEWAYS)
    common.add_argument("--api-key", default=os.getenv("EXP_API_KEY", "dev-key-rw"))
    common.add_argument("--admin-key", default=os.getenv("EXP_ADMIN_API_KEY", "dev-admin"))
    common.add_argument("--vectors", type=int, default=5000)
    common.add_argument("--seed", type=int, default=20261125)
    common.add_argument("--cache", default=str(ROOT / "runs" / "rj04-datasets"))
    common.add_argument("--logs", help="runs/<DVS_RUN_ID>/logs: count events in the window")
    common.add_argument("--out", help="result JSON (also printed)")
    c = sub.add_parser("config", help="config variant + Compose override")
    c.add_argument("--out", required=True, help="directory")
    c.add_argument("--set", action="append", help="key.path=YAML value (repeat)")
    sub.add_parser("load", parents=[common])
    s = sub.add_parser("search", parents=[common])
    s.add_argument("--clients", type=int, required=True)
    s.add_argument("--duration", type=float, default=60.0)
    k = sub.add_parser("soak", parents=[common])
    k.add_argument("--writers", type=int, default=4)
    k.add_argument("--searchers", type=int, default=4)
    k.add_argument("--duration", type=float, default=600.0)
    u = sub.add_parser("cpu", parents=[common])
    u.add_argument("--seconds", type=float, default=60.0)
    return p


COMMANDS = {
    "config": cmd_config,
    "load": cmd_load,
    "search": cmd_search,
    "soak": cmd_soak,
    "cpu": cmd_cpu,
}


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    result = COMMANDS[args.command](args)
    text = json.dumps(result, indent=2, default=str)
    if args.command != "config" and args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
