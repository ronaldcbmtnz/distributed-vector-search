"""Who leads each shard, as one gateway sees it (task J-10, decision D11).

Every node hosts a replica of every shard (A1), so the replicas come from the static
configuration; only the leader of each shard changes, and nobody central announces it. Each
gateway learns it on its own from two sources:
- hints: a replica that answers `not_leader` names the leader (the gRPC transport, J-09);
- polling: every `gateway.status_poll_ms` the gateway asks every node for its Status, where each
  replica tells its role, its term and the leader it knows (followers know the leader of their
  term too).
The highest term wins: Raft has at most one leader per term, so a higher term is newer news, and
an old leader that was cut off (a "zombie", still claiming an old term) is ignored. `map_version`
goes up on every leader change (agreement A7).

Decisions of J-10 (2026-12-14):
- a hint without a term (A3's GetReply has none) is a weak hint: the leader changes but the term
  does not, so any later information that carries a term overrides it;
- while no leader is known (at start, or once its term is over), writes and strong reads go to
  the default node of the shard (`s mod N`): if it is not the leader it names it, and the
  coordinator retries there.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from typing import Protocol

from dvs.core.model import ShardInfo, ShardMap
from dvs.native.codec import NodeStatus
from dvs.native.transport import replica_id

log = logging.getLogger("dvs.gateway")


class LeaderTracker:
    """Implements the transport's LeaderView: `shard_map()` and `observe()`."""

    def __init__(self, node_ids: Sequence[str], num_shards: int) -> None:
        if not node_ids or num_shards < 1:
            raise ValueError("a leader tracker needs nodes and at least one shard")
        self._nodes = tuple(node_ids)
        self._leaders: list[str | None] = [None] * num_shards
        self._terms = [0] * num_shards
        self.version = 1

    @property
    def node_ids(self) -> tuple[str, ...]:
        return self._nodes

    @property
    def num_shards(self) -> int:
        return len(self._leaders)

    def leader(self, shard: int) -> str | None:
        """The known leader of `shard`, or None."""
        return self._leaders[shard]

    def term(self, shard: int) -> int:
        return self._terms[shard]

    def default_leader(self, shard: int) -> str:
        return self._nodes[shard % len(self._nodes)]

    def observe(self, shard: int, node_id: str, term: int) -> None:
        """`node_id` leads `shard` in `term` (0: the source gave no term, a weak hint)."""
        if node_id not in self._nodes or not 0 <= shard < self.num_shards:
            return
        if term == 0:
            self._set(shard, node_id, self._terms[shard])
        elif term >= self._terms[shard]:
            self._set(shard, node_id, term)

    def observe_no_leader(self, shard: int, term: int) -> None:
        """A replica is in `term` and knows no leader: any leader of a lower term is over."""
        if 0 <= shard < self.num_shards and term > self._terms[shard]:
            self._set(shard, None, term)

    def apply_status(self, status: NodeStatus) -> None:
        """What one node's Status says about the leaders of its replicas."""
        for r in status.replicas:
            if r.role == "leader":
                self.observe(r.shard, status.node_id, r.term)
            elif r.leader_hint:
                self.observe(r.shard, r.leader_hint, r.term)
            else:
                self.observe_no_leader(r.shard, r.term)

    def shard_map(self) -> ShardMap:
        shards = tuple(
            ShardInfo(
                shard=s,
                primary=replica_id(s, leader if leader is not None else self.default_leader(s)),
                replicas=tuple(replica_id(s, n) for n in self._nodes),
                nodes=self._nodes,
            )
            for s, leader in enumerate(self._leaders)
        )
        return ShardMap(self.version, shards)

    def _set(self, shard: int, leader: str | None, term: int) -> None:
        old = self._leaders[shard]
        self._leaders[shard] = leader
        self._terms[shard] = term
        if leader != old:
            self.version += 1
            log.info(
                "leader changed",
                extra={
                    "event": "leader.changed",  # agreement A8
                    "shard": shard,
                    "old": old,
                    "new": leader,
                    "term": term,
                    "map_version": self.version,
                },
            )


class StatusSource(Protocol):
    async def node_status(self, node_id: str, timeout_s: float) -> NodeStatus: ...


class LeaderPoller:
    """Polls every node's Status and feeds the tracker. `last` keeps the latest Status of each
    node (None: it did not answer), for /v1/health and /v1/admin/status (J-11)."""

    def __init__(
        self,
        tracker: LeaderTracker,
        source: StatusSource,
        *,
        interval_s: float,
        timeout_s: float | None = None,
    ) -> None:
        self.tracker = tracker
        self._source = source
        self.interval_s = interval_s
        self.timeout_s = min(interval_s, 1.0) if timeout_s is None else timeout_s
        self.last: dict[str, NodeStatus | None] = {n: None for n in tracker.node_ids}

    async def poll_once(self) -> None:
        nodes = self.tracker.node_ids
        results = await asyncio.gather(
            *(self._source.node_status(n, self.timeout_s) for n in nodes),
            return_exceptions=True,
        )
        for node, result in zip(nodes, results, strict=True):
            if isinstance(result, NodeStatus):
                self.tracker.apply_status(result)
                self.last[node] = result
            elif isinstance(result, (Exception, asyncio.CancelledError)):
                # Unreachable or slow, or its call was cancelled under us (the transport closed
                # that node's channel): unknown until the next poll. A cancellation of THIS task
                # never lands here: gather then raises instead of returning results.
                self.last[node] = None
            else:  # KeyboardInterrupt, SystemExit: not ours to swallow
                raise result

    async def run(self) -> None:
        """Poll forever, every `interval_s`. Only cancelling this task stops it: a failed or
        cancelled call to one node must not end the polling (the gateway would stop learning
        leaders for good, and live on `not_leader` hints only)."""
        while True:
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                task = asyncio.current_task()
                if task is not None and task.cancelling():
                    raise  # the gateway is stopping this poller
            except Exception:  # the next poll tries again
                pass
            await asyncio.sleep(self.interval_s)

    def every_shard_has_a_ready_replica(self) -> bool:
        """Health rule of A6, from the latest poll."""
        ready = {
            r.shard for status in self.last.values() if status for r in status.replicas if r.ready
        }
        return ready >= set(range(self.tracker.num_shards))
