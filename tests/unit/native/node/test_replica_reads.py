"""R-10f/R-10g: reads per consistency level and the "ready" state (spec 004 HU-2, HU-3)."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from dvs.core.model import ShardSearchRequest, WriteResult
from dvs.native.replica import ReplicaRead, ShardReplica
from tests.unit.native.node.cluster import Cluster, upsert


@pytest.fixture
async def cluster() -> AsyncIterator[Cluster]:
    c = await Cluster().start()
    yield c
    await c.close()


def query(c: Cluster, x: float, *, k: int = 5, min_seq: int = 0) -> ShardSearchRequest:
    return ShardSearchRequest("q", 0, "demo", c.vector(x), k, None, min_seq)


async def search(r: ShardReplica, c: Cluster, consistency: str, **kw: object) -> ReplicaRead:
    return await r.search(query(c, 1.0, **kw), consistency, 1.0)  # type: ignore[arg-type]


async def write_n(leader: ShardReplica, n: int, prefix: str = "v") -> list[WriteResult]:
    reply = await leader.write([upsert(f"{prefix}{i}", float(i)) for i in range(n)])
    return [o for o in reply.outcomes if isinstance(o, WriteResult)]


async def test_eventual_read_returns_the_applied_prefix_with_its_position(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    await write_n(leader, 5)
    await cluster.tick(3)  # followers learn the commit and apply
    follower = next(r for r in cluster.running() if r is not leader)
    res = await search(follower, cluster, "eventual")
    assert res.status == "ok" and res.search is not None
    assert res.applied_seq == res.search.applied_seq == follower.core.applied_seq
    assert len(res.search.hits) == 5


async def test_read_your_writes_on_a_lagging_replica_is_stale_at_once(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    lagging = next(r for r in cluster.running() if r is not leader)
    cluster.bus.partition({lagging.node_id}, {m for m in cluster.members if m != lagging.node_id})
    token = (await write_n(leader, 1))[0].seq
    res = await search(lagging, cluster, "read_your_writes", min_seq=token)
    assert res.status == "stale" and res.applied_seq < token  # REQ-2.3: no wait
    ok = await search(leader, cluster, "read_your_writes", min_seq=token)
    assert ok.status == "ok"


async def test_strong_read_on_the_leader_sees_every_confirmed_write(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    results = await write_n(leader, 4)
    res = await search(leader, cluster, "strong")
    assert res.status == "ok" and res.search is not None
    assert res.applied_seq >= max(r.seq for r in results)
    assert len(res.search.hits) == 4


async def test_strong_read_on_a_follower_is_not_leader_with_hint(cluster: Cluster) -> None:
    leader = await cluster.elect()
    follower = cluster.replica(next(m for m in cluster.members if m != leader))
    res = await search(follower, cluster, "strong")
    assert (res.status, res.leader_hint, res.search) == ("not_leader", leader, None)


async def test_strong_read_on_an_isolated_leader_never_returns_data(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    cluster.bus.partition({leader.node_id}, {m for m in cluster.members if m != leader.node_id})
    res = await leader.search(query(cluster, 1.0), "strong", 0.2)
    assert res.status == "unserved" and res.search is None  # REQ-2.5: no majority in time


async def test_isolated_ready_replica_keeps_serving_eventual(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    await write_n(leader, 3)
    await cluster.tick(3)
    loner = next(r for r in cluster.running() if r is not leader)
    cluster.bus.partition({loner.node_id}, {m for m in cluster.members if m != loner.node_id})
    await write_n(leader, 3, prefix="w")
    await cluster.tick(100)  # a long partition
    res = await search(loner, cluster, "eventual")
    assert res.status == "ok" and loner.ready  # C4-2: older state, but served and marked
    assert res.search is not None and len(res.search.hits) == 3


async def test_get_follows_the_same_rules(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    token = (await write_n(leader, 1))[0].seq
    got = await leader.get("demo", "v0", "strong", 0, 1.0)
    assert got.status == "ok" and got.get is not None and got.get.status == "ok"
    missing = await leader.get("demo", "nope", "eventual", 0, 1.0)
    assert missing.get is not None and missing.get.status == "not_found"
    follower = next(r for r in cluster.running() if r is not leader)
    cluster.bus.partition({follower.node_id}, {m for m in cluster.members if m != follower.node_id})
    await write_n(leader, 1, prefix="z")
    stale = await follower.get("demo", "z0", "read_your_writes", token + 1, 1.0)
    assert stale.status == "stale"


# ───────────────────────────── ready (HU-3) ─────────────────────────────


async def test_replica_is_not_ready_until_it_hears_a_leader(cluster: Cluster) -> None:
    lone = cluster.replica("n1")
    assert not lone.ready
    res = await search(lone, cluster, "eventual")
    assert res.status == "unserved"  # REQ-2.1


async def test_restarted_replica_serves_nothing_until_it_catches_up() -> None:
    c = await Cluster().start()
    try:
        leader = c.replica(await c.elect())
        for chunk in range(10):  # 2000 entries in the history
            await write_n(leader, 200, prefix=f"c{chunk}-")
        await c.tick(3)
        victim = next(m for m in c.members if m != leader.node_id)
        await c.restart_node(victim)
        restarted = c.replica(victim)
        assert not restarted.ready and restarted.core.applied_seq == 0
        assert (await search(restarted, c, "eventual")).status == "unserved"
        await c.tick(5)
        assert restarted.ready
        assert restarted.core.applied_seq >= 2001
        assert restarted.core.count("demo") == leader.core.count("demo") == 2000
    finally:
        await c.close()


async def test_when_every_replica_restarts_none_is_ready_with_an_empty_state() -> None:
    """A leader that has just restarted announces commit 0 until its no-op commits: the followers
    must not take that for "nothing was ever confirmed" and serve empty searches as complete."""
    c = await Cluster().start()
    try:
        leader = c.replica(await c.elect())
        await write_n(leader, 200)
        await c.tick(3)
        for m in c.members:
            await c.stop_node(m)
        for m in c.members:
            await c.start_node(m)
        for _ in range(400):
            await c.tick()
            for r in c.running():
                assert not r.ready or r.core.count("demo") == 200, (r.node_id, r.core.applied_seq)
                if not r.ready:
                    assert (await search(r, c, "eventual")).status == "unserved"
            if all(r.ready for r in c.running()):
                return
        raise AssertionError("the replicas never got ready again")
    finally:
        await c.close()


async def test_two_restarted_replicas_wait_even_if_the_old_leader_wins_again() -> None:
    """Two failures, within what the design tolerates: the leader and a follower restart at once
    and the old leader, whose commit index is 0 again, wins the election."""
    c = await Cluster().start()
    try:
        old = await c.elect()
        await write_n(c.replica(old), 200)
        await c.tick(3)
        other, *alive = [m for m in c.members if m != old]
        await c.stop_node(old)
        await c.stop_node(other)
        c.bus.partition(*({m} for m in alive))  # nobody else can win meanwhile...
        await c.tick(30)  # ...and they stop hearing a leader, so they will vote
        c.bus.heal()
        await c.start_node(old)
        await c.start_node(other)
        for _ in range(40):  # only the old leader's clock advances: it is the one that stands
            c.replica(old).tick()
            await c.settle()
            restarted = c.replica(other)
            assert not restarted.ready or restarted.core.count("demo") == 200
            if restarted.ready:
                break
        assert c.leader() == old and c.replica(other).ready
        res = await search(c.replica(other), c, "eventual")
        assert res.search is not None and len(res.search.hits) == 5
    finally:
        await c.close()


async def test_leader_is_ready_once_its_noop_is_applied(cluster: Cluster) -> None:
    leader = cluster.replica(await cluster.elect())
    assert leader.raft is not None
    assert leader.ready and leader.core.applied_seq >= leader.raft.noop_index > 0
