"""How a replica sends Raft requests to its peers (plan 004).

`ShardReplica` only knows `PeerBus.send`. The node process provides a gRPC implementation
(feature 004, R-11); tests use `InMemoryBus`, which connects replicas in one event loop.

A send is fire-and-forget with a deadline: the reply, if any, comes back through
`ShardReplica.on_raft_reply`. A lost request or reply is just a lost message, which Raft
tolerates (it retransmits on the next heartbeat).
"""

from __future__ import annotations

import asyncio
import random
from typing import TYPE_CHECKING, Protocol

from dvs.native.raft.messages import AppendRequest, Message, VoteRequest

if TYPE_CHECKING:
    from dvs.native.replica import ShardReplica


class PeerBus(Protocol):
    def send(self, shard: int, msg: Message) -> None: ...


class InMemoryBus:
    """Connects the replicas of several in-process nodes (tests). Supports loss and partitions.

    Every request is delivered as a task: `await dst.on_raft(...)`, then the reply goes back to
    the sender's `on_raft_reply`. A cut link or a stopped replica drops the message.
    """

    def __init__(self, *, seed: int = 0, loss: float = 0.0, timeout_s: float = 1.0) -> None:
        self.replicas: dict[tuple[str, int], ShardReplica] = {}  # (node_id, shard) → replica
        self.blocked: set[frozenset[str]] = set()
        self.loss = loss
        self.timeout_s = timeout_s
        self._rng = random.Random(seed)
        self._tasks: set[asyncio.Task[None]] = set()
        self.sent = 0

    def register(self, replica: ShardReplica) -> None:
        self.replicas[(replica.node_id, replica.shard)] = replica

    def partition(self, *groups: set[str]) -> None:
        self.blocked.clear()
        sets = [set(g) for g in groups]
        for i, a in enumerate(sets):
            for b in sets[i + 1 :]:
                self.blocked.update(frozenset((x, y)) for x in a for y in b)

    def heal(self) -> None:
        self.blocked.clear()

    def _link_up(self, a: str, b: str) -> bool:
        return frozenset((a, b)) not in self.blocked and self._rng.random() >= self.loss

    def send(self, shard: int, msg: Message) -> None:
        self.sent += 1
        if not isinstance(msg.body, VoteRequest | AppendRequest):
            return  # replies never travel through the bus (see ShardReplica.on_raft)
        task = asyncio.get_running_loop().create_task(self._deliver(shard, msg))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _deliver(self, shard: int, msg: Message) -> None:
        dst = self.replicas.get((msg.dst, shard))
        src = self.replicas.get((msg.src, shard))
        if dst is None or src is None or not self._link_up(msg.src, msg.dst):
            return
        body = msg.body
        assert isinstance(body, VoteRequest | AppendRequest)
        try:
            reply = await dst.on_raft(msg.src, body, self.timeout_s)
        except Exception:
            return  # stopped, overloaded, dropped or timed out: a lost message
        if self._link_up(msg.dst, msg.src):
            src.on_raft_reply(msg.dst, reply)

    @property
    def in_flight(self) -> int:
        return len(self._tasks)
