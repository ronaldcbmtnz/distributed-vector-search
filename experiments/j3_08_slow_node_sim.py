"""J3-08: searches while one node is slow, simulated with the real coordinator code in virtual time.
The basis of the prediction in experiments/results/f3/j3-08-slow-node/record.md.

    python -m experiments.j3_08_slow_node_sim [--seeds 8] [--clients 2,8] [--service-ms 3,3.5]

The real ScatterGather (hedge after 120 ms, deadline 300 ms) and SuspicionTracker (2 s) of every
gateway, and the load of f2-rj12-netem-cluster: closed-loop clients that take the 5 gateways in
turn; from 2 s to 12 s, everything n2 sends to another node takes 200 ms more. Each storage process
serves its shard searches one by one. Two numbers are chosen, not measured here: the service time
of a shard search (RJ-04h: 2 to 3.5 ms) and what a search spends outside the coordinator (SDK and
HTTP, 8 to 26 ms), so that `before` gives the latencies of f2-rj12-netem-cluster.

The variants are those of j3_08_simulate: before, after and after+node.
"""

from __future__ import annotations

import argparse
import asyncio
import random
import selectors
from concurrent.futures import ProcessPoolExecutor
from typing import Any

import numpy as np

from dvs.coordinator.routing import ReplicaRouter, SuspicionTracker
from dvs.coordinator.scatter_gather import ScatterGather
from dvs.coordinator.transport import ShardSearchResult, TransportTimeout
from dvs.coordinator.types import SearchRequest
from dvs.core.model import Hit, ShardInfo, ShardMap
from experiments.j3_08_simulate import (
    ATTEMPT_S,
    DEADLINE_S,
    NODES,
    SHARDS,
    SUSPECT_S,
    VARIANTS,
    InStepRouter,
    NodeSuspicion,
)

SLOW_NODE, DELAY_S = "n2", 0.2
FAULT_FROM_S, FAULT_TO_S, END_S = 2.0, 12.0, 14.0
ONE_WAY_S = 0.0005  # the network between two containers of the same machine
CLIENT_S = (0.008, 0.026)  # SDK, HTTP and gateway, per search


class VirtualLoop(asyncio.SelectorEventLoop):
    """Nobody waits: when the loop would sleep, its clock jumps to the next timer."""

    def __init__(self) -> None:
        self.now = 0.0
        loop = self

        class NoWait(selectors.SelectSelector):
            def select(self, timeout: float | None = None) -> list[Any]:
                if timeout and timeout > 0:
                    loop.now += max(timeout, 1e-6)  # a tiny wait must still move the clock
                return []

        super().__init__(NoWait())
        self._clock_resolution = 1e-9

    def time(self) -> float:
        return self.now


class SlowNodeTransport:
    """The calls of one gateway to the storage processes, whose queues all the gateways share."""

    def __init__(self, node: str, free_at: dict[str, float], rng: random.Random, service_s: float):
        self.node, self.free_at, self.rng, self.service_s = node, free_at, rng, service_s

    def _delay(self, source: str, dest: str) -> float:
        now = asyncio.get_running_loop().time()
        slow = source == SLOW_NODE != dest and FAULT_FROM_S <= now < FAULT_TO_S
        return ONE_WAY_S + (DELAY_S if slow else 0.0)

    async def search(self, replica_id: str, req: Any, timeout_s: float) -> ShardSearchResult:
        loop = asyncio.get_running_loop()
        shard, node = replica_id.split("/")
        started = loop.time()
        await asyncio.sleep(self._delay(self.node, node))
        begin = max(loop.time(), self.free_at[node])
        self.free_at[node] = begin + self.service_s * self.rng.uniform(0.7, 1.3)
        await asyncio.sleep(self.free_at[node] - loop.time())
        await asyncio.sleep(self._delay(node, self.node))
        if loop.time() - started > timeout_s:
            raise TransportTimeout(replica_id)
        hit = Hit(replica_id, dist=1.0, metadata={}, version=1)
        return ShardSearchResult("ok", int(shard[1:]), replica_id, 1, (hit,), 1.0)


def one_run(variant: str, clients: int, service_s: float, seed: int) -> list[tuple[bool, float]]:
    """(through the slow gateway?, latency in ms) of the searches started during the fault."""
    loop, rng = VirtualLoop(), random.Random(seed)
    smap = ShardMap(
        1, tuple(ShardInfo(s, f"s{s}/n1", tuple(f"s{s}/{n}" for n in NODES)) for s in range(SHARDS))
    )
    free_at = dict.fromkeys(NODES, 0.0)
    gateways: dict[str, ScatterGather] = {}
    for node in NODES:
        tracker = NodeSuspicion if variant == "after+node" else SuspicionTracker
        suspicion = tracker(SUSPECT_S, loop.time)
        router = InStepRouter(suspicion) if variant == "before" else ReplicaRouter(suspicion)
        transport: Any = SlowNodeTransport(node, free_at, rng, service_s)
        gateways[node] = ScatterGather(transport, router, ATTEMPT_S)
    rows: list[tuple[bool, float]] = []

    async def client(c: int) -> None:
        turn = rng.randrange(len(NODES))
        await asyncio.sleep(rng.uniform(0, 0.05))
        while (started := loop.time()) < END_S:
            node, turn = NODES[turn % len(NODES)], turn + 1
            outside = rng.uniform(*CLIENT_S)
            req = SearchRequest(
                query_id=f"{c}-{turn}",
                collection="demo",
                vector=np.zeros(2, np.float32),
                k=10,
                filter=None,
                consistency="eventual",
                deadline_s=DEADLINE_S,
                allow_partial=True,
                tokens={},
            )
            await asyncio.sleep(outside / 2)
            await gateways[node].search(smap, req)
            await asyncio.sleep(outside / 2)
            if FAULT_FROM_S <= started < FAULT_TO_S:
                rows.append((node == SLOW_NODE, 1000 * (loop.time() - started)))

    async def load() -> None:
        await asyncio.gather(*(client(c) for c in range(clients)))

    loop.run_until_complete(load())
    loop.close()
    return rows


def row(job: tuple[int, str, float, int]) -> str:
    clients, variant, service_ms, seeds = job
    cells: dict[str, list[float]] = {"n": [], "slow": [], "p50": [], "p99": [], "bad": []}
    for seed in range(seeds):
        rows = one_run(variant, clients, service_ms / 1000, seed)
        healthy = np.array([ms for slow, ms in rows if not slow])
        bad = np.array([ms for slow, ms in rows if slow])
        limit = 1000 * ATTEMPT_S
        cells["n"].append(len(healthy))
        cells["slow"].append(100 * float((healthy >= limit).mean()))
        cells["p50"].append(float(np.percentile(healthy, 50)))
        cells["p99"].append(float(np.percentile(healthy, 99)))
        cells["bad"].append(100 * float((bad >= limit).mean()))
    spread = [f"{np.mean(v):.0f} ({min(v):.0f}–{max(v):.0f})" for v in cells.values()]
    return f"| {clients} | {variant} | {service_ms:g} | " + " | ".join(spread) + " |"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--seeds", type=int, default=8)
    p.add_argument("--clients", default="2,8")
    p.add_argument("--service-ms", default="3,3.5")
    args = p.parse_args(argv)
    jobs = [
        (int(clients), variant, float(service), args.seeds)
        for clients in args.clients.split(",")
        for variant in VARIANTS
        for service in args.service_ms.split(",")
    ]
    print(f"Mean (range) of {args.seeds} runs; searches started in the 10 s of the slow node")
    print(
        "| Clients | Variant | Service (ms) | Healthy gateways: searches | of 120 ms or more (%) |"
        " p50 (ms) | p99 (ms) | Slow gateway: of 120 ms or more (%) |"
    )
    print("|---:|---|---:|---:|---:|---:|---:|---:|")
    with ProcessPoolExecutor(max_workers=6) as pool:
        for line in pool.map(row, jobs):
            print(line, flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
