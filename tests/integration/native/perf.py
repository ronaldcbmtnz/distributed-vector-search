"""R-16a: performance of the native storage nodes (spec 004 RNF-1 to RNF-5, numbers for RJ-04).

    python -m tests.integration.native.perf [--vectors 100000] [--mixed-s 300] ...
    make perf-native

Five real `python -m dvs.native.node` processes on localhost (tests/integration/native/cluster.py)
with the PRODUCTION Raft timing of deploy/native/config.local.yaml (tick 50 ms, heartbeat 100 ms,
election 1-2 s), S = 8 and fsync on. The client is the gateway's coordinator without HTTP, with
the gateway's own timeouts (attempt 120 ms, search deadline 300 ms, write 2 s). Phases:

1. idle: CPU of each node with no load (the cost of the heartbeats);
2. load: `--vectors` vectors of dim 128 in batches (throughput);
3. writes: 8 clients, one upsert at a time (RNF-1: p99 ≤ 200 ms);
4. searches: 16 clients, k = 10, eventual, end to end; plus direct searches on replicas, whose
   reply carries the time spent searching inside the replica (RNF-2: p99 ≤ 50 ms);
5. mixed: 12 searchers + 4 writers for `--mixed-s` seconds; elections must not happen (RNF-3);
6. RSS of every node (RNF-5: ≤ 1 GiB);
7. recovery: `kill -9` of one node and restart; time until its 8 replicas are ready (RNF-4).

Results go to runs/perf-native-<time>/perf.json (and the nodes' logs to run/logs/). The client is
one Python process: its CPU is reported, because if it saturates the latencies are the client's.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import resource
import shutil
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import numpy as np

from dvs.coordinator.backend import CoordinatorBackend
from dvs.coordinator.types import SearchRequest
from dvs.core.model import ShardSearchRequest, WriteOp, WriteResult
from dvs.core.validation import make_write_op
from tests.integration.native.cluster import DEMO, LIMITS, NODES, SHARDS, LocalCluster, until

ROOT = Path(__file__).resolve().parents[3]
CLK = os.sysconf("SC_CLK_TCK")


# ───────────────────────────── measurement helpers ─────────────────────────────


def summary(samples: list[float]) -> dict[str, float | int]:
    if not samples:
        return {"count": 0}
    arr = np.asarray(samples, dtype=np.float64)
    p50, p95, p99 = np.percentile(arr, [50, 95, 99])
    return {
        "count": len(samples),
        "p50_ms": round(float(p50), 2),
        "p95_ms": round(float(p95), 2),
        "p99_ms": round(float(p99), 2),
        "max_ms": round(float(arr.max()), 2),
    }


def cpu_s(pid: int) -> float:
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / CLK  # utime + stime


def rss_mb(pid: int) -> float:
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return round(int(line.split()[1]) / 1024, 1)
    return 0.0


def client_cpu_s() -> float:
    ru = resource.getrusage(resource.RUSAGE_SELF)
    return ru.ru_utime + ru.ru_stime


class Window:
    """CPU of every node and of this client over a phase."""

    def __init__(self, c: LocalCluster) -> None:
        self.c = c
        self.t0 = time.monotonic()
        self.nodes0 = {n: cpu_s(node.proc.pid) for n, node in c.nodes.items()}
        self.client0 = client_cpu_s()

    def close(self) -> dict[str, Any]:
        dt = time.monotonic() - self.t0
        nodes = {
            n: round(100 * (cpu_s(node.proc.pid) - self.nodes0[n]) / dt, 1)
            for n, node in self.c.nodes.items()
            if n in self.nodes0
        }
        return {
            "seconds": round(dt, 1),
            "node_cpu_pct": nodes,
            "client_cpu_pct": round(100 * (client_cpu_s() - self.client0) / dt, 1),
            "raft_events": log_events(self.c, self.t0, time.monotonic()),
        }


WATCHED = (
    "raft.pre_vote_started",  # a follower missed its leader for an election timeout
    "raft.election_started",
    "raft.leader_elected",
    "raft.stepped_down",
    "raft.peer_unreachable",
    "raft.peer_backlog",
)


def log_events(c: LocalCluster, t0: float, t1: float) -> dict[str, int]:
    """How many of the WATCHED events the nodes logged in [t0, t1]. Every process on this host
    reads the same monotonic clock, so their `mono` field is comparable with ours."""
    counts = dict.fromkeys(WATCHED, 0)
    for path in (c.root / "run" / "logs").glob("storage-*.jsonl"):
        with path.open(encoding="utf-8") as f:
            for line in f:
                if '"raft.' not in line:
                    continue
                doc = json.loads(line)
                if doc.get("event") in counts and t0 <= doc.get("mono", 0) <= t1:
                    counts[doc["event"]] += 1
    return counts


async def raft_counters(c: LocalCluster) -> dict[str, Any]:
    """Elections started (per incarnation) and the term of every shard."""
    states = await c.statuses()
    elections = sum(r.elections for st in states.values() for r in st.replicas)
    terms = {
        s: max(r.term for st in states.values() for r in st.replicas if r.shard == s)
        for s in range(SHARDS)
    }
    return {"elections": elections, "terms": terms}


def spurious(before: dict[str, Any], after: dict[str, Any]) -> dict[str, int]:
    return {
        "elections_started": after["elections"] - before["elections"],
        "term_changes": sum(after["terms"][s] - before["terms"][s] for s in range(SHARDS)),
    }


# ───────────────────────────── workload ─────────────────────────────


class Workload:
    def __init__(self, c: LocalCluster, seed: int, attempt_ms: int | None = None) -> None:
        self.c = c
        self.rng = np.random.default_rng(seed)
        t = c.config.timeouts_ms
        self.backend = CoordinatorBackend(  # the gateway's own timeouts (A2, timeouts_ms)
            c.transport,
            attempt_s=(attempt_ms or t.attempt) / 1000,
            write_timeout_s=t.write / 1000,
            suspect_ttl_s=t.suspect_ttl / 1000,
            map_ttl_s=t.map_cache_ttl / 1000,
            leader_retries=c.config.gateway.leader_retry,
        )
        self.deadline_s = t.search_deadline_default / 1000
        self.queries = self.rng.standard_normal((256, 128)).astype(np.float32)
        self._next = 0

    def op(self, prefix: str) -> WriteOp:
        self._next += 1
        vid = f"{prefix}{self._next}"
        vec = self.rng.standard_normal(128).astype(np.float32)
        return make_write_op(
            "upsert", DEMO, vid, f"r-{vid}", LIMITS, vec, {"cat": f"c{self._next % 10}"}
        )

    async def write_all(self, ops: list[WriteOp]) -> tuple[int, int]:
        """Write until confirmed (same request_id on retry). Returns (confirmed, retries)."""
        pending, done, retries = ops, 0, 0
        while pending:
            outcomes = await self.backend.write(pending)
            retry = [
                op
                for op, o in zip(pending, outcomes, strict=True)
                if not isinstance(o, WriteResult)
            ]
            done += len(pending) - len(retry)
            retries += len(retry)
            pending = retry
            if pending:
                await asyncio.sleep(0.05)
        return done, retries

    def search_request(self) -> SearchRequest:
        q = self.queries[random.randrange(len(self.queries))]
        return SearchRequest("q", "demo", q, 10, None, "eventual", self.deadline_s)


async def clients(n: int, seconds: float, body: Callable[[int], Awaitable[None]]) -> None:
    end = time.monotonic() + seconds

    async def one(i: int) -> None:
        while time.monotonic() < end:
            await body(i)

    await asyncio.gather(*(one(i) for i in range(n)))


# ───────────────────────────── phases ─────────────────────────────


async def run(args: argparse.Namespace, root: Path) -> dict[str, Any]:
    out: dict[str, Any] = {"args": vars(args)}

    def checkpoint() -> None:  # results survive a later failure
        (root / "perf.json").write_text(json.dumps(out, indent=2), encoding="utf-8")

    t0 = time.monotonic()
    async with LocalCluster(root, production_timing=True) as c:
        await c.stable_leaders(timeout_s=60)
        out["config"] = {"raft": c.config.raft.model_dump(), "shards": SHARDS, "nodes": len(NODES)}
        out["startup_s"] = round(time.monotonic() - t0, 2)
        hb_s = c.config.raft.heartbeat_ms / 1000
        out["heartbeats_per_s"] = {  # each leader → its 4 followers, every heartbeat, per shard
            "cluster": round(SHARDS * (len(NODES) - 1) / hb_s),
            "per_node_received": round(SHARDS * (len(NODES) - 1) / hb_s / len(NODES)),
        }
        w = Workload(c, args.seed, args.attempt_ms)
        start_counters = await raft_counters(c)

        print("idle ...", flush=True)
        win = Window(c)
        await asyncio.sleep(args.idle_s)
        out["idle"] = win.close()

        checkpoint()
        print(f"load {args.vectors} vectors ...", flush=True)
        win = Window(c)
        before = await raft_counters(c)
        sem = asyncio.Semaphore(4)
        retries = 0

        async def batch(n: int) -> None:
            nonlocal retries
            async with sem:
                _, r = await w.write_all([w.op("p") for _ in range(n)])
                retries += r

        sizes = [args.batch] * (args.vectors // args.batch) + [args.vectors % args.batch]
        await asyncio.gather(*(batch(n) for n in sizes if n))
        out["load"] = {**win.close(), "vectors": args.vectors, "retries": retries}
        out["load"]["vectors_per_s"] = round(args.vectors / out["load"]["seconds"])
        out["load"]["spurious"] = spurious(before, await raft_counters(c))
        out["rss_mb_after_load"] = {n: rss_mb(node.proc.pid) for n, node in c.nodes.items()}

        checkpoint()
        print("writes ...", flush=True)
        lat: list[float] = []
        errors = 0

        async def writer(_: int) -> None:
            nonlocal errors
            op = w.op("w")
            t = time.perf_counter()
            (o,) = await w.backend.write([op])
            if isinstance(o, WriteResult):
                lat.append((time.perf_counter() - t) * 1000)
            else:
                errors += 1

        win = Window(c)
        await clients(8, args.writes_s, writer)
        out["writes_8_clients"] = {**summary(lat), "errors": errors, **win.close()}
        out["writes_8_clients"]["per_s"] = round(len(lat) / out["writes_8_clients"]["seconds"])

        checkpoint()
        print("searches ...", flush=True)
        e2e: list[float] = []
        partial = 0

        async def searcher(_: int) -> None:
            nonlocal partial
            t = time.perf_counter()
            res = await w.backend.search(w.search_request())
            e2e.append((time.perf_counter() - t) * 1000)
            partial += res.partial

        win = Window(c)
        await clients(args.search_clients, args.searches_s, searcher)
        out["searches"] = {**summary(e2e), "partial": partial, **win.close()}
        out["searches"]["per_s"] = round(len(e2e) / out["searches"]["seconds"])

        local: list[float] = []
        rpc: list[float] = []
        for _ in range(args.replica_searches):
            shard, node = random.randrange(SHARDS), random.choice(list(c.nodes))
            q = w.queries[random.randrange(len(w.queries))]
            t = time.perf_counter()
            res = await c.transport.search(
                f"s{shard}/{node}", ShardSearchRequest("q", shard, "demo", q, 10), 1.0
            )
            rpc.append((time.perf_counter() - t) * 1000)
            local.append(res.latency_ms)
        out["replica_search"] = {"inside_replica": summary(local), "one_rpc": summary(rpc)}

        checkpoint()
        print(f"mixed {args.mixed_s}s ...", flush=True)
        before = await raft_counters(c)
        m_search: list[float] = []
        m_write: list[float] = []
        m_partial = m_errors = 0

        async def mixed(i: int) -> None:
            nonlocal m_partial, m_errors
            t = time.perf_counter()
            if i < 4:
                (o,) = await w.backend.write([w.op("m")])
                if isinstance(o, WriteResult):
                    m_write.append((time.perf_counter() - t) * 1000)
                else:
                    m_errors += 1
            else:
                res = await w.backend.search(w.search_request())
                m_search.append((time.perf_counter() - t) * 1000)
                m_partial += res.partial

        win = Window(c)
        await clients(16, args.mixed_s, mixed)
        out["mixed_16_clients"] = {
            "search": {**summary(m_search), "partial": m_partial},
            "write": {**summary(m_write), "errors": m_errors},
            **win.close(),
            "spurious": spurious(before, await raft_counters(c)),
        }
        out["rss_mb_end"] = {n: rss_mb(node.proc.pid) for n, node in c.nodes.items()}
        out["whole_run_spurious"] = spurious(start_counters, await raft_counters(c))

        checkpoint()
        victim = "n3"
        print(f"recovery of {victim} ...", flush=True)
        c.kill(victim)
        t = time.monotonic()
        c.start(victim)

        async def victim_ready() -> bool:
            st = await c.status(victim)
            return st is not None and all(r.ready for r in st.replicas)

        try:
            await until(victim_ready, args.recovery_timeout_s, f"{victim} ready again")
            all_ready = True
        except AssertionError:
            all_ready = False
        started = c.events(victim, "storage.started")[-1]
        inc = started["incarnation"]
        ready = {
            e["shard"]: e["recovery_ms"]
            for e in c.events(victim, "replica.ready")
            if e["incarnation"] == inc
        }
        st = await c.status(victim)
        out["recovery"] = {
            "node": victim,
            "all_ready": all_ready,
            "restart_to_all_ready_s": round(time.monotonic() - t, 2) if all_ready else None,
            "recovered_entries": started["recovered_entries"],
            "load_from_disk_ms": started["recovery_ms"],
            "replica_ready_ms": ready,
            "not_ready": [r.replica_id for r in st.replicas if not r.ready] if st else None,
            "raft_events": log_events(c, t, time.monotonic()),
        }
        checkpoint()
    return out


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--vectors", type=int, default=100_000)
    p.add_argument("--batch", type=int, default=400)
    p.add_argument("--idle-s", type=float, default=10)
    p.add_argument("--writes-s", type=float, default=30)
    p.add_argument("--searches-s", type=float, default=30)
    p.add_argument("--replica-searches", type=int, default=2000)
    p.add_argument("--mixed-s", type=float, default=300)
    p.add_argument("--seed", type=int, default=20261216)
    p.add_argument("--recovery-timeout-s", type=float, default=300)
    p.add_argument("--search-clients", type=int, default=16)
    p.add_argument("--attempt-ms", type=int, help="override timeouts_ms.attempt (hedge after)")
    p.add_argument("--keep-data", action="store_true", help="keep the nodes' data directories")
    args = p.parse_args()
    root = ROOT / "runs" / f"perf-native-{time.strftime('%Y%m%d-%H%M%S')}"
    root.mkdir(parents=True)
    random.seed(args.seed)
    result = asyncio.run(run(args, root))
    if not args.keep_data:
        for d in root.glob("data-*"):
            shutil.rmtree(d)
    print(json.dumps(result, indent=2))
    print(f"\nresults: {root / 'perf.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
