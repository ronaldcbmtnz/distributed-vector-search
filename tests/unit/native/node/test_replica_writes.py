"""R-10c/d/e: the replica's driver and its write path (spec 004 HU-1, REQ-3.5, 3.6).

Runs 5 real `ShardReplica`s (drivers, disk and state-machine threads) in one event loop.
"""

from __future__ import annotations

import random
from collections.abc import AsyncIterator, Callable

import pytest

from dvs.core.errors import DeadlineExceeded, IdempotencyConflict, InvalidArgument, Overloaded
from dvs.core.model import WriteResult
from dvs.native.persistence.api import RaftEntry
from dvs.native.raft.messages import AppendRequest, VoteReply, VoteRequest
from dvs.native.raft.node import RaftNode
from dvs.native.replica import ReplicaQueueFull, _Tick
from tests.unit.native.node.cluster import Cluster, ids_in_shard, upsert
from tests.unit.native.raft.helpers import cfg


@pytest.fixture
async def cluster() -> AsyncIterator[Cluster]:
    c = await Cluster().start()
    yield c
    await c.close()


async def test_five_replicas_elect_a_ready_leader(cluster: Cluster) -> None:
    leader = await cluster.elect()
    assert all(r.ready for r in cluster.running())
    assert {r.raft.leader_id for r in cluster.running() if r.raft} == {leader}


async def test_a_write_succeeds_only_once_committed_and_applied(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    reply = await leader.write([upsert("a", 1.0)])
    assert reply.status == "ok"
    (res,) = reply.outcomes
    assert isinstance(res, WriteResult) and res.status == "ok" and res.created
    assert res.seq == leader.core.applied_seq  # token = Raft index, applied on the leader
    await cluster.settle()
    stored = [cluster.stores[(m, 0)].load()[1] for m in cluster.members]
    assert sum(any(e.index == res.seq for e in log) for log in stored) >= 3  # a majority holds it


async def test_follower_rejects_writes_with_the_leader_hint(cluster: Cluster) -> None:
    leader = await cluster.elect()
    follower = next(m for m in cluster.members if m != leader)
    reply = await cluster.replica(follower).write([upsert("a", 1.0)])
    assert (reply.status, reply.leader_hint, reply.outcomes) == ("not_leader", leader, ())


async def test_retry_of_an_applied_write_returns_the_original_token(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    first = (await leader.write([upsert("a", 1.0, request_id="r1")])).outcomes[0]
    again = (await leader.write([upsert("a", 1.0, request_id="r1")])).outcomes[0]
    assert first == again  # same token, nothing proposed (REQ-1.2)
    conflict = (await leader.write([upsert("a", 2.0, request_id="r1")])).outcomes[0]
    assert isinstance(conflict, IdempotencyConflict)


async def test_same_request_in_flight_twice_gets_one_result(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    reply = await leader.write(
        [upsert("a", 1.0, request_id="r1"), upsert("a", 1.0, request_id="r1")]
    )
    assert reply.outcomes[0] == reply.outcomes[1]  # the second waited for the first (REQ-1.3)
    log_ops = [e for e in cluster.stores[(leader.node_id, 0)].load()[1] if e.command]
    assert len(log_ops) == 1


async def test_conditional_results_come_from_the_application(cluster: Cluster) -> None:
    from dvs.core.validation import make_write_op
    from tests.unit.native.node.cluster import DEMO, LIMITS

    leader = cluster.replica(await cluster.elect())
    ins = make_write_op("insert", DEMO, "b", "ins1", LIMITS, [1, 0, 0, 0], {})
    ins_again = make_write_op("insert", DEMO, "b", "ins2", LIMITS, [1, 0, 0, 0], {})
    upd_missing = make_write_op("update", DEMO, "zz", "upd1", LIMITS, None, {"k": 1})
    reply = await leader.write([ins, ins_again, upd_missing])
    statuses = [o.status for o in reply.outcomes if isinstance(o, WriteResult)]
    assert statuses == ["ok", "already_exists", "not_found"]  # REQ-1.4, in order (REQ-1.8)


async def test_op_of_another_shard_is_rejected_without_proposing() -> None:
    c = await Cluster(shards=2).start()
    try:
        leaders = await c.elect_all()
        other = ids_in_shard(1, 2, 1)[0]
        reply = await c.replica(leaders[0], 0).write([upsert(other, 1.0)])
        assert isinstance(reply.outcomes[0], InvalidArgument)
    finally:
        await c.close()


async def test_duplicate_that_reaches_the_log_twice_is_applied_once() -> None:
    # The leader commits a write but its reply is lost; a new leader receives the retry before
    # applying the original. Both entries reach the log; the second one is a deterministic no-op
    # that returns the FIRST token (REQ-1.5).
    c = await Cluster().start()
    try:
        old = c.replica(await c.elect())
        first = (await old.write([upsert("a", 1.0, request_id="r1")])).outcomes[0]
        assert isinstance(first, WriteResult)
        await c.stop_node(old.node_id)
        new_leader = c.replica(await c.elect())
        again = (await new_leader.write([upsert("a", 1.0, request_id="r1")])).outcomes[0]
        assert again == first
        assert new_leader.core.count("demo") == 1
    finally:
        await c.close()


async def test_leader_losing_leadership_reports_unknown(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    others = {m for m in cluster.members if m != leader.node_id}
    cluster.bus.partition({leader.node_id}, others)
    reply = await leader.write([upsert("a", 1.0)], timeout_s=0.3)
    assert isinstance(reply.outcomes[0], DeadlineExceeded)  # REQ-1.6: never ok nor failed
    await cluster.tick(60)  # check quorum: it steps down; the pending write resolves unknown
    assert leader.raft is not None and leader.raft.role != "leader"
    assert not leader._waiters


async def test_too_many_uncommitted_writes_are_overloaded() -> None:
    c = await Cluster(max_uncommitted=2).start()
    try:
        leader = c.replica(await c.elect())
        others = {m for m in c.members if m != leader.node_id}
        c.bus.partition({leader.node_id}, others)
        reply = await leader.write([upsert(f"v{i}", float(i)) for i in range(3)], timeout_s=0.2)
        assert isinstance(reply.outcomes[2], Overloaded)
    finally:
        await c.close()


async def test_full_queue_rejects_at_once() -> None:
    c = await Cluster(queue_size=1).start()
    try:
        leader = c.replica(await c.elect())
        leader._queue.put_nowait(_Tick())  # the only slot is taken (the driver has not run yet)
        with pytest.raises(ReplicaQueueFull):
            await leader.write([upsert("a", 1.0)])
    finally:
        await c.close()


async def test_vote_reply_is_sent_only_after_the_vote_is_persisted(cluster: Cluster) -> None:
    await cluster.elect()
    follower = cluster.replica("n5")
    store = cluster.stores[("n5", 0)]
    term = follower.raft.term + 5  # type: ignore[union-attr]
    reply = await follower.on_raft("n4", VoteRequest(term, "n4", 10**6, term), 1.0)
    assert isinstance(reply, VoteReply) and reply.vote_granted
    hard, _ = store.load()
    assert (hard.term, hard.voted_for) == (term, "n4")  # durable before the reply left (REQ-3.5)


async def test_storage_error_halts_the_replica_without_answering(cluster: Cluster) -> None:
    await cluster.elect()
    follower = cluster.replica("n5")
    store = cluster.stores[("n5", 0)]

    def broken(*_: object) -> None:
        raise OSError(5, "Input/output error")

    store.save_hard_state = broken  # type: ignore[method-assign]
    term = follower.raft.term + 5  # type: ignore[union-attr]
    with pytest.raises(TimeoutError):
        await follower.on_raft("n4", VoteRequest(term, "n4", 10**6, term), 0.3)
    assert cluster.fatal == [("n5", 0, "storage")]  # C4-1: stops like a crash
    assert follower.halted and not follower.ready


async def test_a_crash_between_the_writes_of_one_ready_leaves_a_store_that_restarts(
    cluster: Cluster,
) -> None:
    """A Ready with a new term AND entries of that term takes two durable calls. If the process
    dies after the first one, the store must still load into a RaftNode: the hard state goes
    first, so the log never holds entries of a term the persisted hard state does not reach."""
    await cluster.elect()
    follower = cluster.replica("n5")
    store = cluster.stores[("n5", 0)]
    raft = follower.raft
    assert raft is not None
    term, last = raft.term + 5, raft.log.last_index
    calls: list[str] = []

    def crash_on_second_call(name: str, real: Callable[..., None]) -> Callable[..., None]:
        def call(*args: object) -> None:
            calls.append(name)
            if len(calls) == 2:
                raise OSError(5, "killed between two durable writes")
            real(*args)

        return call

    originals = (store.save_hard_state, store.append, store.truncate_from)
    store.save_hard_state = crash_on_second_call("hard_state", store.save_hard_state)  # type: ignore[method-assign]
    store.append = crash_on_second_call("append", store.append)  # type: ignore[method-assign]
    store.truncate_from = crash_on_second_call("truncate", store.truncate_from)  # type: ignore[method-assign]
    request = AppendRequest(
        term, "n4", last, raft.log.last_term, (RaftEntry(last + 1, term, b""),), raft.commit_index
    )
    with pytest.raises(TimeoutError):
        await follower.on_raft("n4", request, 0.3)
    assert calls == ["hard_state", "append"]
    assert cluster.fatal == [("n5", 0, "storage")]

    store.save_hard_state, store.append, store.truncate_from = originals  # type: ignore[method-assign]
    hard, entries = store.load()
    restarted = RaftNode(cfg("n5", cluster.members), random.Random(0), hard, entries)
    assert restarted.term == term and restarted.log.last_index == last
