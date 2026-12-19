"""J-10: leader tracking (hints + Status polling, highest term wins) and the coordinator on top."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass

import numpy as np
import pytest

from dvs.coordinator.backend import CoordinatorBackend
from dvs.coordinator.types import SearchRequest
from dvs.core.model import CollectionSpec, Limits, ReplicaStatus, WriteOp, WriteResult
from dvs.core.validation import make_write_op
from dvs.native.codec import NodeStatus
from dvs.native.leaders import LeaderPoller, LeaderTracker
from dvs.native.transport import GrpcShardTransport
from tools.fake_cluster import FakeCluster

NODES = ("n1", "n2", "n3")
SPEC = CollectionSpec("demo", 4, "l2")


# ───────────────────────────── the rules, without a network ─────────────────────────────


def test_unknown_leaders_fall_back_to_the_default_node() -> None:
    tracker = LeaderTracker(NODES, 4)
    smap = tracker.shard_map()
    assert smap.version == 1 and [tracker.leader(s) for s in range(4)] == [None] * 4
    assert [info.primary for info in smap.shards] == ["s0/n1", "s1/n2", "s2/n3", "s3/n1"]
    assert smap.shard(2).replicas == ("s2/n1", "s2/n2", "s2/n3") and smap.shard(2).nodes == NODES


def test_the_highest_term_wins() -> None:
    tracker = LeaderTracker(NODES, 1)
    tracker.observe(0, "n2", 3)
    assert (tracker.leader(0), tracker.term(0), tracker.version) == ("n2", 3, 2)
    tracker.observe(0, "n1", 2)  # an old leader cut off by a partition (a zombie): ignored
    assert (tracker.leader(0), tracker.version) == ("n2", 2)
    tracker.observe(0, "n3", 4)
    assert (tracker.leader(0), tracker.term(0), tracker.version) == ("n3", 4, 3)
    tracker.observe(0, "n3", 4)  # nothing new: the version does not move
    assert tracker.version == 3
    assert tracker.shard_map().shard(0).primary == "s0/n3"


def test_a_hint_without_term_is_weak() -> None:
    tracker = LeaderTracker(NODES, 1)
    tracker.observe(0, "n2", 3)
    tracker.observe(0, "n3", 0)  # e.g. from a GetReply: adopted, but the term stays
    assert (tracker.leader(0), tracker.term(0)) == ("n3", 3)
    tracker.observe(0, "n2", 3)  # information with a term overrides it
    assert tracker.leader(0) == "n2"


def test_a_new_term_without_leader_ends_the_old_one() -> None:
    tracker = LeaderTracker(NODES, 2)
    tracker.observe(1, "n1", 5)
    tracker.observe_no_leader(1, 5)  # same term: nothing learnt
    assert tracker.leader(1) == "n1"
    tracker.observe_no_leader(1, 6)  # an election started: n1's term is over
    assert (tracker.leader(1), tracker.term(1)) == (None, 6)
    assert tracker.shard_map().shard(1).primary == "s1/n2"  # the default node meanwhile


def test_unknown_nodes_or_shards_are_ignored() -> None:
    tracker = LeaderTracker(NODES, 1)
    tracker.observe(0, "n9", 7)
    tracker.observe(5, "n1", 7)
    assert (tracker.leader(0), tracker.version) == (None, 1)


def test_status_of_a_node_reports_leaders_hints_and_elections() -> None:
    def replica(shard: int, role: str, hint: str, term: int) -> ReplicaStatus:
        return ReplicaStatus(
            f"s{shard}/n1", shard, role, True, "n1", 1, "i", 0, 0, 0, 0, term, hint
        )  # type: ignore[arg-type]

    tracker = LeaderTracker(NODES, 3)
    tracker.observe(2, "n3", 1)
    status = NodeStatus(
        "n1",
        1,
        "i",
        (
            replica(0, "leader", "n1", 2),  # n1 itself leads shard 0
            replica(1, "follower", "n2", 4),  # a follower knows its term's leader
            replica(2, "candidate", "", 2),  # an election in a newer term
        ),
    )
    tracker.apply_status(status)
    assert [tracker.leader(s) for s in range(3)] == ["n1", "n2", None]


class _CancelledOnce:
    """n2's first Status call is cancelled under the poller: its channel was closed by the
    transport (a misaddressed call), not the poller's task."""

    def __init__(self) -> None:
        self.calls = {n: 0 for n in NODES}

    async def node_status(self, node_id: str, timeout_s: float) -> NodeStatus:
        self.calls[node_id] += 1
        if node_id == "n2" and self.calls[node_id] == 1:
            raise asyncio.CancelledError
        leader = ReplicaStatus("s0/n2", 0, "leader", True, "n2", 1, "i", 0, 0, 0, 0, 3, "n2")  # type: ignore[arg-type]
        follower = ReplicaStatus(
            f"s0/{node_id}", 0, "follower", True, node_id, 1, "i", 0, 0, 0, 0, 3, "n2"
        )  # type: ignore[arg-type]
        replica = leader if node_id == "n2" else follower
        return NodeStatus(node_id, 1, "i", (replica,))


async def test_a_call_cancelled_under_the_poller_does_not_end_the_polling() -> None:
    """RJ-09: a gateway's poller died on such a cancellation and stopped learning leaders for
    good (it kept a dead leader until a `not_leader` hint, ~10 s). Now that node is only
    unknown until the next poll, and only cancelling the poller's own task stops it."""
    tracker = LeaderTracker(NODES, 1)
    source = _CancelledOnce()
    poller = LeaderPoller(tracker, source, interval_s=0.01)
    await poller.poll_once()  # does not raise
    assert poller.last["n2"] is None and poller.last["n1"] is not None
    assert tracker.leader(0) == "n2"  # the followers' hints still taught it
    task = asyncio.create_task(poller.run())
    await asyncio.sleep(0.1)
    assert not task.done() and source.calls["n2"] > 2  # it kept polling
    assert poller.last["n2"] is not None
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# ───────────────────────────── against the fake cluster ─────────────────────────────


@dataclass
class Env:
    fake: FakeCluster
    tracker: LeaderTracker
    transport: GrpcShardTransport
    backend: CoordinatorBackend


@pytest.fixture
async def env() -> AsyncIterator[Env]:
    fake = FakeCluster({n: "127.0.0.1:0" for n in NODES}, 2, [SPEC])
    await fake.start()
    tracker = LeaderTracker(NODES, 2)
    transport = GrpcShardTransport(
        {n: fake.address(n) for n in NODES}, tracker, write_timeout_s=1.0
    )
    backend = CoordinatorBackend(
        transport,
        attempt_s=0.5,
        write_timeout_s=1.0,
        suspect_ttl_s=1.0,
        map_ttl_s=2.0,
        leader_retries=1,
    )
    try:
        yield Env(fake, tracker, transport, backend)
    finally:
        await transport.close()
        await fake.stop()


def upsert(i: int) -> WriteOp:
    return make_write_op("upsert", SPEC, f"v{i}", f"r{i}", Limits(), [1, i, 0, 0], {"i": i})


def strong_search() -> SearchRequest:
    vector = np.array([1, 0, 0, 0], dtype=np.float32)
    return SearchRequest("q", "demo", vector, 100, None, "strong", deadline_s=2.0)


async def test_polling_learns_every_leader(env: Env) -> None:
    poller = LeaderPoller(env.tracker, env.transport, interval_s=1.0)
    await poller.poll_once()
    assert [env.tracker.leader(s) for s in (0, 1)] == ["n1", "n2"]
    env.fake.set_leader(0, "n3")  # an election: term 2
    await poller.poll_once()
    assert (env.tracker.leader(0), env.tracker.term(0)) == ("n3", 2)
    assert poller.every_shard_has_a_ready_replica()
    await env.fake.stop_node("n2")
    env.fake.set_mode("n1", "unserved", [1])
    env.fake.set_mode("n3", "unserved", [1])
    await poller.poll_once()
    assert poller.last["n2"] is None  # did not answer
    assert not poller.every_shard_has_a_ready_replica()  # shard 1: nobody ready


async def test_a_leader_change_in_the_middle_of_a_load_goes_unnoticed(env: Env) -> None:
    env.fake.set_leader(0, "n2")  # before any poll: the gateway still believes the default (n1)
    outcomes: list[object] = []
    for wave in range(4):
        if wave == 2:
            env.fake.set_leader(1, "n3")  # a leader change in the middle of the load
        batch = [upsert(i) for i in range(wave * 10, wave * 10 + 10)]
        outcomes += await asyncio.gather(*(env.backend.write([op]) for op in batch))
    results = [o[0] for o in outcomes]  # type: ignore[index]
    assert all(isinstance(r, WriteResult) and r.status == "ok" for r in results), results
    assert (env.tracker.leader(0), env.tracker.leader(1)) == ("n2", "n3")  # learnt from hints
    assert env.tracker.version > 1

    env.fake.set_leader(0, "n1")  # one more change, now for strong reads
    found = await env.backend.search(strong_search())
    assert not found.partial and len(found.hits) == 40  # retried on the leader each shard named
    assert env.tracker.leader(0) == "n1"
    for i in (0, 25, 39):
        item = await env.backend.get("demo", f"v{i}", "strong", 0, 2.0)
        assert item.status == "ok" and item.item is not None and item.item.metadata == {"i": i}
