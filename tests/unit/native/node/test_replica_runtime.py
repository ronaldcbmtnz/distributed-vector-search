"""R-10h, R-12a, R-13a, R-14a: concurrency, the A4 replies, evidence (logs, status) and faults."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator

import pytest

from dvs.core.errors import NotFound
from dvs.core.model import CollectionSpec, Limits, ShardSearchRequest, WriteResult
from dvs.core.validation import make_write_op
from dvs.native.node.faults import FaultsDisabled, FaultState
from dvs.native.raft.messages import AppendRequest
from dvs.native.replica import PeerDropped
from tests.unit.native.node.cluster import Cluster, ids_in_shard, upsert


@pytest.fixture
async def cluster() -> AsyncIterator[Cluster]:
    c = await Cluster().start()
    yield c
    await c.close()


def elections(c: Cluster) -> int:
    return sum(r.raft.elections for r in c.replicas.values() if r.raft is not None)


# ───────────────────────────── R-10h: concurrency ─────────────────────────────


async def test_concurrent_reads_never_see_vector_and_metadata_of_different_versions(
    cluster: Cluster,
) -> None:
    leader = cluster.replica(await cluster.elect())
    readers = [r for r in cluster.running()]
    mixes = 0

    async def writer() -> None:
        for v in range(1, 150):
            await leader.write([upsert("hot", float(v), request_id=f"w{v}")])

    async def reader(r: object) -> None:
        nonlocal mixes
        for _ in range(150):
            got = await r.get("demo", "hot", "eventual", 0, 1.0)  # type: ignore[attr-defined]
            item = got.get.item if got.get is not None else None
            if item is not None and float(item.vector[0]) != item.metadata["x"]:
                mixes += 1
            await asyncio.sleep(0)

    await asyncio.gather(writer(), *(reader(r) for r in readers))
    assert mixes == 0  # REQ-2.6 (G3)


async def test_slow_search_on_one_shard_does_not_stall_the_node() -> None:
    c = await Cluster(shards=2).start()
    try:
        leaders = await c.elect_all()
        node = leaders[0]
        before = elections(c)
        c.faults[node].set_delay([0], ["search"], 600, "block")  # CPU busy on shard 0 only
        req = ShardSearchRequest("q", 0, "demo", c.vector(1.0), 3)
        slow = asyncio.create_task(c.replica(node, 0).search(req, "eventual", 2.0))
        await asyncio.sleep(0.05)  # the search is now blocking shard 0's state machine
        start = time.monotonic()
        await c.tick(10)  # the event loop is free: ticks and heartbeats keep flowing
        tick_s = time.monotonic() - start
        vid = ids_in_shard(1, 2, 1)[0]
        other = await c.replica(leaders[1], 1).write([upsert(vid, 1.0)])  # shard 1 unaffected
        assert isinstance(other.outcomes[0], WriteResult)
        assert not slow.done() and tick_s < 0.5  # REQ-4.3
        assert (await slow).status == "ok"
        assert elections(c) == before  # no election anywhere (REQ-4.3)
    finally:
        await c.close()


async def test_a_read_whose_caller_left_is_skipped_not_computed(cluster: Cluster) -> None:
    """D13 / R-16: searches that timed out (or were cancelled) while queued behind a slow one
    are never computed, so abandoned work cannot pile up on the state-machine thread."""
    node = await cluster.elect()
    replica = cluster.replica(node)
    computed = 0
    real = replica.core.search

    def counting(*args: object, **kw: object) -> object:
        nonlocal computed
        computed += 1
        return real(*args, **kw)  # type: ignore[arg-type]

    replica.core.search = counting  # type: ignore[method-assign]
    cluster.faults[node].set_delay([0], ["search"], 300, "block")
    req = ShardSearchRequest("q", 0, "demo", cluster.vector(1.0), 3)
    slow = asyncio.create_task(replica.search(req, "eventual", 2.0))
    await asyncio.sleep(0.05)  # the state machine is now busy with `slow`
    late = await asyncio.gather(*(replica.search(req, "eventual", 0.05) for _ in range(5)))
    assert [r.status for r in late] == ["unserved"] * 5  # their deadline passed in the queue
    cancelled = asyncio.create_task(replica.search(req, "eventual", 2.0))
    await asyncio.sleep(0.01)
    cancelled.cancel()  # a hedge that lost: the gateway cancels the RPC
    assert (await slow).status == "ok"
    await asyncio.sleep(0.4)  # let the queue drain
    assert computed == 1 and replica.abandoned_reads == 6


# ───────────────────────────── R-12a: the A4 table ─────────────────────────────


async def test_a4_no_leader_known_is_not_leader_without_hint(cluster: Cluster) -> None:
    reply = await cluster.replica("n1").write([upsert("a", 1.0)])
    assert (reply.status, reply.leader_hint) == ("not_leader", None)


async def test_a4_leader_not_ready_answers_not_ready(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    leader.ready = False  # e.g. just elected, its no-op not applied yet
    reply = await leader.write([upsert("a", 1.0)])
    assert reply.status == "not_ready" and reply.leader_hint == leader.node_id


async def test_a4_unknown_collection_is_a_per_op_not_found(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    other = CollectionSpec("other", 4, "l2")
    op = make_write_op("upsert", other, "a", "r1", Limits(), [1, 0, 0, 0], {})
    reply = await leader.write([op, upsert("b", 2.0)])
    assert isinstance(reply.outcomes[0], NotFound)
    assert isinstance(reply.outcomes[1], WriteResult)  # per op: the rest is unaffected


async def test_a4_replies_carry_replica_term_and_position(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    w = await leader.write([upsert("a", 1.0)])
    assert leader.raft is not None and w.term == leader.raft.term
    r = await leader.search(ShardSearchRequest("q", 0, "demo", cluster.vector(1), 1), "eventual", 1)
    assert (r.replica_id, r.term, r.applied_seq) == (
        leader.replica_id,
        leader.raft.term,
        leader.core.applied_seq,
    )  # REQ-5.3


# ───────────────────────────── R-13a: evidence ─────────────────────────────


async def test_logs_carry_the_agreed_events_and_ids(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="dvs.storage")
    leader = cluster.replica(await cluster.elect())
    await leader.write([upsert("a", 1.0, request_id="rid-1")])
    await leader.write([upsert("a", 1.0, request_id="rid-1")])
    victim = next(m for m in cluster.members if m != leader.node_id)
    await cluster.restart_node(victim)
    await cluster.tick(5)
    by_event: dict[str, list[logging.LogRecord]] = {}
    for rec in caplog.records:
        by_event.setdefault(getattr(rec, "event", ""), []).append(rec)
    for name in (
        "replica.not_ready",
        "raft.election_started",
        "raft.leader_elected",
        "replica.ready",
        "write.committed",
        "write.dedup_hit",
    ):
        assert name in by_event, f"missing {name}"
    committed = by_event["write.committed"][0]
    assert committed.request_id == "rid-1" and committed.seq >= 2  # type: ignore[attr-defined]
    for rec in caplog.records:  # A8 common fields
        for f in ("node_id", "incarnation", "shard", "term"):
            assert hasattr(rec, f), f"{rec.event} lacks {f}"  # type: ignore[attr-defined]
    restarted_ready = [r for r in by_event["replica.ready"] if r.node_id == victim]  # type: ignore[attr-defined]
    assert restarted_ready and restarted_ready[-1].recovery_ms >= 0  # type: ignore[attr-defined]
    assert "vector" not in caplog.text  # REQ-6.2: no vector is ever logged


def served(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if getattr(r, "event", "") == "read.served"]


async def test_every_read_is_traced_at_debug_with_its_query_id(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    """A8 (RJ-08): one `read.served` per read that reaches a replica, whatever its outcome, with
    the search's `query_id` (REQ-10.1), and never the vector or the filter (REQ-9.3)."""
    caplog.set_level(logging.DEBUG, logger="dvs.storage")
    leader = cluster.replica(await cluster.elect())
    token = (await leader.write([upsert("a", 1.0)])).outcomes[0].seq  # type: ignore[union-attr]
    follower = next(r for r in cluster.running() if r is not leader)
    cluster.bus.partition({follower.node_id}, {m for m in cluster.members if m != follower.node_id})
    await leader.write([upsert("b", 2.0)])
    caplog.clear()

    def req(qid: str, min_seq: int = 0) -> ShardSearchRequest:
        return ShardSearchRequest(qid, 0, "demo", cluster.vector(1.0), 3, None, min_seq)

    await leader.search(req("q-ok", token), "read_your_writes", 1.0)
    await follower.search(req("q-stale", token + 1), "read_your_writes", 1.0)
    await follower.search(req("q-strong"), "strong", 1.0)
    await leader.get("demo", "a", "strong", 0, 1.0)
    await leader.get("demo", "nope", "eventual", 0, 1.0)
    got = {(r.op, getattr(r, "query_id", None), r.status) for r in served(caplog)}  # type: ignore[attr-defined]
    assert got == {
        ("search", "q-ok", "ok"),
        ("search", "q-stale", "stale"),
        ("search", "q-strong", "not_leader"),
        ("get", None, "ok"),
        ("get", None, "not_found"),
    }
    by_qid = {getattr(r, "query_id", None): r for r in served(caplog)}
    ok, stale = by_qid["q-ok"], by_qid["q-stale"]
    assert (ok.min_seq, ok.hits, ok.filtered) == (token, 2, False)  # type: ignore[attr-defined]
    assert ok.applied_seq >= token and ok.replica_id == leader.replica_id  # type: ignore[attr-defined]
    assert stale.applied_seq < stale.min_seq  # type: ignore[attr-defined]  # the token check
    for rec in served(caplog):
        assert rec.levelno == logging.DEBUG and rec.latency_ms >= 0  # type: ignore[attr-defined]
        for f in ("node_id", "incarnation", "shard", "term", "consistency"):
            assert hasattr(rec, f)
    assert "vector" not in caplog.text


async def test_a_read_whose_caller_left_is_traced_as_abandoned(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="dvs.storage")
    node = await cluster.elect()
    replica = cluster.replica(node)
    cluster.faults[node].set_delay([0], ["search"], 300, "block")
    req = ShardSearchRequest("q-slow", 0, "demo", cluster.vector(1.0), 3)
    slow = asyncio.create_task(replica.search(req, "eventual", 2.0))
    await asyncio.sleep(0.05)
    lost = asyncio.create_task(
        replica.search(
            ShardSearchRequest("q-lost", 0, "demo", cluster.vector(1.0), 3), "eventual", 2.0
        )
    )
    await asyncio.sleep(0.01)
    lost.cancel()  # a hedge that lost
    with pytest.raises(asyncio.CancelledError):
        await lost
    assert (await slow).status == "ok"
    status = {r.query_id: r.status for r in served(caplog)}  # type: ignore[attr-defined]
    assert status == {"q-lost": "abandoned", "q-slow": "ok"}


async def test_reads_are_not_traced_at_info(
    cluster: Cluster, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="dvs.storage")
    leader = cluster.replica(await cluster.elect())
    await leader.search(ShardSearchRequest("q", 0, "demo", cluster.vector(1.0), 3), "eventual", 1.0)
    assert served(caplog) == []


async def test_status_reports_the_agreed_fields(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    await leader.write([upsert("a", 1.0)])
    st = leader.status()
    assert (st.role, st.ready, st.replica_id, st.shard) == (
        "leader",
        True,
        "s0/" + leader.node_id,
        0,
    )
    assert st.last_index == st.commit_seq == st.applied_seq >= 2
    assert st.term >= 1 and st.leader_hint == leader.node_id and st.elections >= 1
    assert st.queue_depth == 0


# ───────────────────────────── R-14a: faults ─────────────────────────────


def test_disabled_fault_injection_refuses_and_changes_nothing() -> None:
    faults = FaultState(enabled=False)
    for call in (
        lambda: faults.set_delay([0], ["search"], 100, "async"),
        lambda: faults.drop_peers(["n2"]),
        faults.clear,
    ):
        with pytest.raises(FaultsDisabled):
            call()
    assert faults.delay_for(0, "search") is None and not faults.dropped


def test_fault_validation() -> None:
    faults = FaultState(enabled=True)
    with pytest.raises(ValueError):
        faults.set_delay([0], ["nope"], 1, "async")
    with pytest.raises(ValueError):
        faults.set_delay([0], ["search"], 1, "sideways")
    faults.set_delay([], [], 5, "async")  # every shard, every op
    assert faults.delay_for(7, "vote") is not None


async def test_async_delay_slows_that_shard_only(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    cluster.faults[leader.node_id].set_delay([0], ["search"], 150, "async")
    start = time.monotonic()
    res = await leader.search(
        ShardSearchRequest("q", 0, "demo", cluster.vector(1), 1), "eventual", 1
    )
    assert res.status == "ok" and time.monotonic() - start >= 0.15
    cluster.faults[leader.node_id].clear()


async def test_dropped_peers_make_a_partition_and_clear_heals_it(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    minority = {leader.node_id, next(m for m in cluster.members if m != leader.node_id)}
    majority = set(cluster.members) - minority
    for m in minority:
        cluster.faults[m].drop_peers(majority)
    for m in majority:
        cluster.faults[m].drop_peers(minority)
    with pytest.raises(PeerDropped):
        await cluster.replica(next(iter(majority))).on_raft(
            leader.node_id, AppendRequest(99, leader.node_id, 0, 0, (), 0), 0.2
        )
    stuck = await leader.write([upsert("a", 1.0)], timeout_s=0.3)
    assert not isinstance(stuck.outcomes[0], WriteResult)  # the minority confirms nothing
    await cluster.tick(80)
    new = cluster.leader()
    assert new in majority
    ok = await cluster.replica(new).write([upsert("b", 2.0)])  # type: ignore[arg-type]
    assert isinstance(ok.outcomes[0], WriteResult)
    for m in cluster.members:
        cluster.faults[m].clear()
    await cluster.tick(60)
    counts = {r.core.count("demo") for r in cluster.running()}
    assert counts == {1}  # converged: only the majority's write survived
