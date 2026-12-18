"""J-09: GrpcShardTransport against the fake cluster, one test per row of table A4 (and more).

Real gRPC on 127.0.0.1 (decision of J-08: these tests belong to the normal suite).
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import grpc
import numpy as np
import pytest

from dvs.coordinator.transport import (
    NotPrimary,
    ReplicaOverloaded,
    ReplicaUnreachable,
    TransportTimeout,
)
from dvs.core.errors import DeadlineExceeded, IdempotencyConflict
from dvs.core.model import (
    CollectionSpec,
    Consistency,
    Limits,
    ShardMap,
    ShardSearchRequest,
    WriteOp,
    WriteResult,
)
from dvs.core.validation import make_write_op
from dvs.native.transport import (
    CHANNEL_OPTIONS,
    RETIRE_GRACE_S,
    GrpcShardTransport,
    parse_replica_id,
)
from tools.fake_cluster import FakeCluster

SPEC = CollectionSpec("demo", 4, "l2")


def upsert(vid: str, request_id: str = "r1", x: float = 1.0) -> WriteOp:
    return make_write_op("upsert", SPEC, vid, request_id, Limits(), [x, 0, 0, 0], {"cat": "c1"})


def query(
    shard: int, consistency: Consistency = "eventual", min_seq: int = 0
) -> ShardSearchRequest:
    vector = np.array([1, 0, 0, 0], dtype=np.float32)
    return ShardSearchRequest("q", shard, "demo", vector, 5, None, min_seq, consistency)


@dataclass
class Leaders:
    """The leader view the transport reports hints to (the real one is J-10's tracker)."""

    hints: list[tuple[int, str, int]] = field(default_factory=list)

    def shard_map(self) -> ShardMap:
        return ShardMap(7, ())

    def observe(self, shard: int, node_id: str, term: int) -> None:
        self.hints.append((shard, node_id, term))


@dataclass
class Env:
    fake: FakeCluster
    transport: GrpcShardTransport
    leaders: Leaders


@pytest.fixture
async def env() -> AsyncIterator[Env]:
    fake = FakeCluster({n: "127.0.0.1:0" for n in ("n1", "n2", "n3")}, 2, [SPEC])
    await fake.start()
    leaders = Leaders()
    nodes = {n: fake.address(n) for n in fake.node_ids}
    transport = GrpcShardTransport(nodes, leaders, write_timeout_s=1.0)
    try:
        yield Env(fake, transport, leaders)
    finally:
        await transport.close()
        await fake.stop()


# ───────────────────────────── normal paths ─────────────────────────────


async def test_writes_reads_and_status_go_through(env: Env) -> None:
    t = env.transport
    (result,) = await t.write("s0/n1", [upsert("a")], 2)  # n1 leads shard 0
    assert result == WriteResult("ok", 0, 1, "a", created=True)
    found = await t.search("s0/n2", query(0), 2)
    assert (found.status, [h.id for h in found.hits]) == ("ok", ["a"])
    item = await t.get("s0/n3", 0, "demo", "a", 0, 2)
    assert item.status == "ok" and item.item is not None and item.item.id == "a"
    assert (await t.get("s0/n3", 0, "demo", "zzz", 0, 2)).status == "not_found"
    replica = await t.status("s0/n2", 2)
    assert (replica.role, replica.leader_hint, replica.applied_seq) == ("follower", "n1", 1)
    assert len((await t.node_status("n1", 2)).replicas) == 2
    assert (await t.shard_map()).version == 7  # it comes from the leader view


# ───────────────────────────── table A4, row by row ─────────────────────────────


async def test_a4_process_down_is_unreachable(env: Env) -> None:
    env.fake.set_mode("n1", "down", [0])
    with pytest.raises(ReplicaUnreachable):
        await env.transport.search("s0/n1", query(0), 2)
    with pytest.raises(ReplicaUnreachable):
        await env.transport.write("s0/n1", [upsert("a")], 2)


async def test_a4_deadline_is_a_timeout_and_an_unknown_write(env: Env) -> None:
    env.fake.faults("n1").set_delay([0], ["search", "write"], 500, "async")
    with pytest.raises(TransportTimeout):
        await env.transport.search("s0/n1", query(0), 0.1)
    with pytest.raises(TransportTimeout):  # the coordinator answers 504: outcome unknown
        await env.transport.write("s0/n1", [upsert("a")], 0.1)


async def test_a4_full_queue_is_overloaded(env: Env) -> None:
    env.fake.set_mode("n1", "overloaded", [0])
    with pytest.raises(ReplicaOverloaded):
        await env.transport.write("s0/n1", [upsert("a")], 2)


async def test_a4_write_on_a_follower_points_to_the_leader(env: Env) -> None:
    with pytest.raises(NotPrimary):
        await env.transport.write("s0/n2", [upsert("a")], 2)
    assert env.leaders.hints == [(0, "n1", 1)]  # the hint reached the leader view


async def test_a4_strong_read_on_a_follower_points_to_the_leader(env: Env) -> None:
    with pytest.raises(NotPrimary):
        await env.transport.search("s0/n2", query(0, "strong"), 2)
    with pytest.raises(NotPrimary):
        await env.transport.get("s0/n3", 0, "demo", "a", 0, 2, consistency="strong")
    assert env.leaders.hints == [(0, "n1", 1), (0, "n1", 0)]  # A3's GetReply has no term


async def test_a4_replica_not_ready(env: Env) -> None:
    env.fake.set_mode("n1", "unserved", [0])
    assert (await env.transport.search("s0/n1", query(0), 2)).status == "unserved"
    with pytest.raises(ReplicaUnreachable, match="not ready"):
        await env.transport.write("s0/n1", [upsert("a")], 2)


async def test_a4_lagging_replica_is_stale(env: Env) -> None:
    await env.transport.write("s0/n1", [upsert("a")], 2)
    env.fake.set_mode("n2", "stale", [0])
    stale = await env.transport.search("s0/n2", query(0, "read_your_writes", 1), 2)
    assert stale.status == "stale"  # the coordinator redirects it to the leader, as in F1


async def test_a4_per_op_error(env: Env) -> None:
    await env.transport.write("s0/n1", [upsert("a")], 2)
    (outcome,) = await env.transport.write("s0/n1", [upsert("a", x=2.0)], 2)  # same request_id
    assert isinstance(outcome, IdempotencyConflict)


async def test_a4_proposed_but_not_confirmed(env: Env) -> None:
    env.fake.set_mode("n1", "unknown_outcome", [0])
    (outcome,) = await env.transport.write("s0/n1", [upsert("a")], 2)
    assert isinstance(outcome, DeadlineExceeded)


async def test_a4_no_leader_during_an_election(env: Env) -> None:
    env.fake.set_mode("n1", "electing", [0])
    with pytest.raises(ReplicaUnreachable, match="no leader"):
        await env.transport.write("s0/n1", [upsert("a")], 2)
    with pytest.raises(NotPrimary, match="no leader"):  # read: missing as `unserved` (A4)
        await env.transport.search("s0/n1", query(0, "strong"), 2)
    assert env.leaders.hints == []  # nothing to learn


# ───────────────────────────── decisions of J-09 ─────────────────────────────


async def test_outside_a4_a_read_is_unreachable_and_a_write_unknown(env: Env) -> None:
    env.fake.set_mode("n1", "internal", [0])
    with pytest.raises(ReplicaUnreachable, match="INTERNAL"):
        await env.transport.search("s0/n1", query(0), 2)
    with pytest.raises(TransportTimeout, match="INTERNAL"):  # 504: it may have been applied
        await env.transport.write("s0/n1", [upsert("a")], 2)


def test_reconnection_backoff_is_fast() -> None:
    options = dict(CHANNEL_OPTIONS)
    assert options["grpc.min_reconnect_backoff_ms"] == 100
    assert options["grpc.max_reconnect_backoff_ms"] == 1000
    # a node that comes back with another IP is looked up again within a second (gRPC: 30 s)
    assert options["grpc.dns_min_time_between_resolutions_ms"] == 1000


class _SlowChannel:
    """A channel whose graceful close lasts until `release` is set (calls still running)."""

    def __init__(self) -> None:
        self.release = asyncio.Event()
        self.grace: float | None = None

    async def close(self, grace: float | None = None) -> None:
        self.grace = grace
        await self.release.wait()


class _MisaddressedStub:
    async def Status(self, *args: object, **kwargs: object) -> object:
        raise grpc.aio.AioRpcError(
            grpc.StatusCode.FAILED_PRECONDITION,
            grpc.aio.Metadata(),
            grpc.aio.Metadata(),
            details="misaddressed: the call is for n2, this is n3",
        )


async def test_a_misaddressed_call_retires_the_channel_without_cancelling_other_calls() -> None:
    """RJ-09: closing the channel at once cancelled every call on it, the leader poller's Status
    too, whose task then died. The old channel now ends in the background, with a grace."""
    transport = GrpcShardTransport({"n2": "127.0.0.1:1"}, Leaders(), write_timeout_s=1)
    old = _SlowChannel()
    transport._channels["n2"] = old  # type: ignore[assignment]
    transport._stubs["n2"] = _MisaddressedStub()
    with pytest.raises(ReplicaUnreachable, match="misaddressed"):
        await asyncio.wait_for(transport.node_status("n2", 1.0), 1.0)  # returns at once
    assert "n2" not in transport._channels and "n2" not in transport._stubs  # resolve again
    await asyncio.sleep(0)
    assert old.grace == RETIRE_GRACE_S  # graceful: the calls on it finish by their deadline
    closing = asyncio.create_task(transport.close())  # close() waits for the retired channel
    await asyncio.sleep(0.05)
    assert not closing.done()
    old.release.set()
    await asyncio.wait_for(closing, 1.0)


async def test_a_restarted_node_is_used_again_on_the_same_channel(env: Env) -> None:
    await env.transport.write("s0/n1", [upsert("a")], 2)
    await env.fake.stop_node("n3")
    with pytest.raises(ReplicaUnreachable):  # Windows takes ~2 s to report the refusal
        await env.transport.search("s0/n3", query(0), 5)
    await env.fake.start_node("n3")
    started = time.monotonic()
    while True:  # same transport, same channel: it reconnects by itself
        try:
            found = await env.transport.search("s0/n3", query(0), 1)
            break
        except (ReplicaUnreachable, TransportTimeout):
            assert time.monotonic() - started < 5, "the restarted node was not used again"
            await asyncio.sleep(0.1)
    assert [h.id for h in found.hits] == ["a"]


async def test_cancelling_the_wait_cancels_the_rpc_on_the_server(env: Env) -> None:
    env.fake.faults("n2").set_delay([0], ["search"], 3000, "async")
    call = asyncio.create_task(env.transport.search("s0/n2", query(0), 10))
    await asyncio.sleep(0.3)  # the request is now waiting inside the node
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    for _ in range(50):  # the server notices the cancellation shortly after
        if env.fake.cancelled_calls:
            break
        await asyncio.sleep(0.05)
    assert env.fake.cancelled_calls == 1


async def test_unknown_or_malformed_replicas_are_unreachable(env: Env) -> None:
    with pytest.raises(ReplicaUnreachable, match="unknown node"):
        await env.transport.search("s0/n9", query(0), 1)
    with pytest.raises(ReplicaUnreachable, match="malformed"):
        await env.transport.search("n1", query(0), 1)


def test_replica_ids_follow_a1() -> None:
    assert parse_replica_id("s3/n2") == (3, "n2")
    for bad in ("3/n2", "s/n2", "sx/n2", "s3", "s3/"):
        with pytest.raises(ValueError):
            parse_replica_id(bad)
