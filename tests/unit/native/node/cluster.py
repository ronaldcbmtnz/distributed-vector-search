"""In-process cluster for feature 004 tests: 5 nodes × S shards of ShardReplica in one event loop.

The replicas run their real drivers (disk thread, state-machine thread, Ready contract) and talk
through `InMemoryBus`. Time is driven by hand: `await cluster.tick(n)` ticks every running
replica and then waits until the cluster is idle (no queued events, no driver mid-Ready, no
message in flight), so tests read as the scenario they check.
"""

from __future__ import annotations

import asyncio
import pickle
import random
import uuid
from collections.abc import Iterable

import numpy as np

from dvs.core.hashing import shard_for
from dvs.core.model import CollectionSpec, Limits, WriteOp
from dvs.core.validation import make_write_op
from dvs.native.node.bus import InMemoryBus
from dvs.native.node.faults import FaultState
from dvs.native.raft.memory_store import MemoryLogStore
from dvs.native.replica import ShardReplica
from tests.unit.native.raft.helpers import MEMBERS, cfg

DEMO = CollectionSpec("demo", 4, "l2")
LIMITS = Limits()


def encode(op: WriteOp) -> bytes:
    return pickle.dumps(op)  # tests only: the node uses the codec of agreement A3 (J-03)


def decode(data: bytes) -> WriteOp:
    op = pickle.loads(data)
    assert isinstance(op, WriteOp)
    return op


def upsert(vid: str, x: float, request_id: str | None = None, **meta: object) -> WriteOp:
    return make_write_op(
        "upsert",
        DEMO,
        vid,
        request_id or f"r-{vid}-{x}",
        LIMITS,
        [x, 0.0, 0.0, 0.0],
        {"x": x, **meta},
    )


def ids_in_shard(shard: int, num_shards: int, n: int, prefix: str = "v") -> list[str]:
    out, i = [], 0
    while len(out) < n:
        vid = f"{prefix}{i}"
        if shard_for("demo", vid, num_shards) == shard:
            out.append(vid)
        i += 1
    return out


class Cluster:
    def __init__(
        self,
        members: Iterable[str] = MEMBERS,
        *,
        shards: int = 1,
        seed: int = 0,
        loss: float = 0.0,
        fault_injection: bool = True,
        write_timeout_s: float = 1.0,
        queue_size: int = 1000,
        **raft: object,
    ) -> None:
        self.members = tuple(members)
        self.shards = shards
        self.seed = seed
        self.raft = {"election_ticks": (10, 20), **raft}
        self.bus = InMemoryBus(seed=seed, loss=loss)
        self.stores = {(m, s): MemoryLogStore() for m in self.members for s in range(shards)}
        self.faults = {m: FaultState(fault_injection) for m in self.members}
        self.replicas: dict[tuple[str, int], ShardReplica] = {}
        self.fatal: list[tuple[str, int, str]] = []
        self.write_timeout_s = write_timeout_s
        self.queue_size = queue_size
        self._rng = random.Random(seed)

    # ── lifecycle ──
    async def start(self) -> Cluster:
        for m in self.members:
            await self.start_node(m)
        return self

    async def start_node(self, m: str) -> None:
        for s in range(self.shards):
            replica = ShardReplica(
                shard=s,
                num_shards=self.shards,
                raft=cfg(m, self.members, **self.raft),
                store=self.stores[(m, s)],
                collections=[DEMO],
                bus=self.bus,
                encode=encode,
                decode=decode,
                rng=random.Random(self._rng.getrandbits(64)),
                on_fatal=lambda reason, _e, m=m, s=s: self.fatal.append((m, s, reason)),
                faults=self.faults[m],
                write_timeout_s=self.write_timeout_s,
                queue_size=self.queue_size,
                incarnation=uuid.uuid4().hex[:8],
            )
            self.replicas[(m, s)] = replica
            self.bus.register(replica)
            await replica.start()

    async def stop_node(self, m: str) -> None:
        for s in range(self.shards):
            await self.replicas[(m, s)].stop()

    async def restart_node(self, m: str) -> None:
        await self.stop_node(m)
        await self.start_node(m)

    async def close(self) -> None:
        for r in self.replicas.values():
            if r._driver is not None:
                await r.stop()

    # ── time ──
    async def settle(self, timeout_s: float = 5.0) -> None:
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout_s
        quiet = 0
        while quiet < 3:
            await asyncio.sleep(0.001)
            busy = self.bus.in_flight or not all(
                r.idle() for r in self.replicas.values() if r._running()
            )
            quiet = 0 if busy else quiet + 1
            if loop.time() > end:
                raise AssertionError("cluster did not settle")

    async def tick(self, n: int = 1) -> None:
        for _ in range(n):
            for r in self.replicas.values():
                r.tick()
            await self.settle()

    # ── views ──
    def replica(self, m: str, shard: int = 0) -> ShardReplica:
        return self.replicas[(m, shard)]

    def running(self, shard: int = 0) -> list[ShardReplica]:
        return [
            self.replicas[(m, shard)] for m in self.members if self.replicas[(m, shard)]._running()
        ]

    def leader(self, shard: int = 0) -> str | None:
        leaders = [r for r in self.running(shard) if r.raft is not None and r.raft.role == "leader"]
        if not leaders:
            return None
        return max(leaders, key=lambda r: r.raft.term if r.raft else 0).node_id

    async def elect(self, shard: int = 0, max_ticks: int = 400) -> str:
        """Tick until the shard has a READY leader and every running replica is ready."""
        for _ in range(max_ticks):
            await self.tick()
            m = self.leader(shard)
            if m is not None and all(r.ready for r in self.running(shard)):
                return m
        raise AssertionError(f"shard {shard}: no ready leader after {max_ticks} ticks")

    async def elect_all(self) -> dict[int, str]:
        return {s: await self.elect(s) for s in range(self.shards)}

    def vector(self, x: float) -> np.ndarray:
        return np.asarray([x, 0.0, 0.0, 0.0], dtype=np.float32)
