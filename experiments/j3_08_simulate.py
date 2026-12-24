"""J3-08: the side effect of the read order in the first seconds of a 2|3 partition, seen by the
5 gateways and simulated with the real coordinator code (the change itself is about capacity).

    python -m experiments.j3_08_simulate [--seeds 8]

The real ScatterGather (hedge after 120 ms, deadline 300 ms) and SuspicionTracker (2 s) of
every gateway, over the FakeTransport of the unit tests. Searches arrive at 100/s, the rate of
the RJ-07 load (2000 searches in ~20 s), each through a random gateway. At the cut, each gateway
reaches only the replicas on its side: the others never answer (iptables DROP keeps the open
HTTP/2 connection, so calls just wait) until the keepalive closes that connection, ~2 s later,
and calls fail at once. Variants:

  before      the read order of v2-native: the turns of all the shards in step
  after       J3-08: start = (turn + shard) % n
  after+node  J3-08 plus suspicion per node instead of per replica (a prototype that only exists
              here)
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import random
import statistics
from collections import defaultdict
from typing import Any

import numpy as np

from dvs.coordinator.routing import ReplicaRouter, SuspicionTracker
from dvs.coordinator.scatter_gather import ScatterGather
from dvs.coordinator.types import SearchRequest
from dvs.core.model import Consistency, Hit, ShardInfo, ShardMap
from tests.unit.coordinator.fakes import FakeTransport

NODES = ("n1", "n2", "n3", "n4", "n5")
SHARDS = 8
ATTEMPT_S, DEADLINE_S, SUSPECT_S = 0.12, 0.30, 2.0  # deploy/native/config.native.yaml
RATE = 100.0  # searches/s over the 5 gateways
WARMUP_S, HOLD_S = 1.0, 3.0  # before the cut; measured after it
KEEPALIVE_S = 2.0  # a connection left dead by the partition closes after ~2 s (§3.2)
PARTITIONS = {"n1,n2|n3,n4,n5": {"n1", "n2"}, "n4,n5|n1,n2,n3": {"n4", "n5"}}
VARIANTS = ("before", "after", "after+node")


class InStepRouter(ReplicaRouter):
    """The read order of v2-native (before J3-08): every shard's turn starts at its replica 0."""

    def read_order(self, info: ShardInfo, consistency: Consistency) -> list[str]:
        if consistency == "strong":
            return [info.primary]
        counter = self._rr.setdefault(info.shard, itertools.count())
        n = len(info.replicas)
        start = next(counter) % n if n else 0
        rotated = list(info.replicas[start:]) + list(info.replicas[:start])
        healthy = [r for r in rotated if not self.suspicion.is_suspect(r)]
        suspect = [r for r in rotated if self.suspicion.is_suspect(r)]
        return healthy + suspect


class NodeSuspicion(SuspicionTracker):
    """Suspect the node (its storage process) instead of the replica: s3/n1 slow -> s*/n1."""

    @staticmethod
    def _node(replica_id: str) -> str:
        return replica_id.split("/")[1]

    def suspect(self, replica_id: str) -> None:
        super().suspect(self._node(replica_id))

    def clear(self, replica_id: str) -> None:
        super().clear(self._node(replica_id))

    def is_suspect(self, replica_id: str) -> bool:
        return super().is_suspect(self._node(replica_id))


def gateway(variant: str, rng: random.Random) -> tuple[FakeTransport, ScatterGather]:
    smap = ShardMap(
        1, tuple(ShardInfo(s, f"s{s}/n1", tuple(f"s{s}/{n}" for n in NODES)) for s in range(SHARDS))
    )
    t = FakeTransport(smap)
    for rep in t.replicas.values():
        rep.hits = [Hit(f"{rep.replica_id}-v", dist=1.0, metadata={}, version=1)]
        rep.delay_s = rng.uniform(0.005, 0.030)
    suspicion = NodeSuspicion(SUSPECT_S) if variant == "after+node" else SuspicionTracker(SUSPECT_S)
    router = InStepRouter(suspicion) if variant == "before" else ReplicaRouter(suspicion)
    return t, ScatterGather(t, router, ATTEMPT_S)


async def one_run(variant: str, minority: set[str], seed: int) -> dict[str, Any]:
    rng = random.Random(seed)
    gws = {n: gateway(variant, rng) for n in NODES}
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    rows: list[tuple[float, float]] = []  # (start, seconds from the cut; coverage)

    async def search(i: int, node: str) -> None:
        t, sg = gws[node]
        started = loop.time() - t0 - WARMUP_S
        req = SearchRequest(
            query_id=f"q{i}",
            collection="demo",
            vector=np.zeros(2, np.float32),
            k=10,
            filter=None,
            consistency="eventual",
            deadline_s=DEADLINE_S,
            allow_partial=True,
            tokens={},
        )
        rows.append((started, (await sg.search(t.smap, req)).coverage))

    async def cut() -> None:
        await asyncio.sleep(WARMUP_S)
        cut_off = []
        for node, (t, _) in gws.items():
            side = minority if node in minority else set(NODES) - minority
            for rid, rep in t.replicas.items():
                if rid.split("/")[1] not in side:
                    rep.mode = "never"
                    cut_off.append(rep)
        await asyncio.sleep(KEEPALIVE_S)
        for rep in cut_off:
            rep.mode = "unreachable"

    tasks = [asyncio.create_task(cut())]
    i = 0
    next_at = t0  # arrivals on an absolute schedule: a coarse timer does not change the rate
    while next_at - t0 < WARMUP_S + HOLD_S:
        next_at += rng.expovariate(RATE)
        await asyncio.sleep(max(0.0, next_at - loop.time()))
        tasks.append(asyncio.create_task(search(i, rng.choice(NODES))))
        i += 1
    await asyncio.gather(*tasks)
    window = [(s, c) for s, c in rows if -DEADLINE_S <= s <= HOLD_S]
    partial = [(s, c) for s, c in window if c < 1.0]
    return {
        "searches": len(window),
        "partial": len(partial),
        "coverage_0": sum(1 for _, c in partial if c == 0.0),
        "lost_shard_answers": round(sum((1 - c) * SHARDS for _, c in partial)),
        "min_coverage": min((c for _, c in partial), default=1.0),
        "last_partial_s": max((s for s, _ in partial), default=None),
    }


async def simulate(seeds: int) -> dict[tuple[str, str], list[dict[str, Any]]]:
    results: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    keys = [(v, p) for v in VARIANTS for p in PARTITIONS]
    for seed in range(seeds):  # the variants of one seed run side by side
        runs = [one_run(v, PARTITIONS[p], seed * 100 + k) for k, (v, p) in enumerate(keys)]
        for key, res in zip(keys, await asyncio.gather(*runs), strict=True):
            results[key].append(res)
    return results


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--seeds", type=int, default=8)
    args = p.parse_args(argv)
    results = asyncio.run(simulate(args.seeds))
    print(f"{args.seeds} runs per row; searches started from -0.3 s to +{HOLD_S:g} s of the cut")
    print(
        "| Variant | Partition | Searches | Partial | Coverage 0 | Shard answers lost |"
        " Min coverage | Last partial (s) |"
    )
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    for (v, part), rs in results.items():

        def spread(key: str, rs: list[dict[str, Any]] = rs) -> str:
            vals = [r[key] for r in rs]
            return f"{statistics.fmean(vals):.1f} ({min(vals)}–{max(vals)})"

        last = [r["last_partial_s"] for r in rs if r["last_partial_s"] is not None]
        print(
            f"| {v} | {part.replace('|', chr(92) + '|')} | "
            f"{statistics.fmean(r['searches'] for r in rs):.0f} | {spread('partial')} | "
            f"{spread('coverage_0')} | {spread('lost_shard_answers')} | "
            f"{min(r['min_coverage'] for r in rs):g} | {f'{max(last):.2f}' if last else '—'} |"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
