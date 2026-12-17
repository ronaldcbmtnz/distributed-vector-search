"""R-15: five real storage processes on localhost (`make test-native`; spec 004 HU-8, REQ-8.1-8.2).

Each test starts its own cluster: 5 × `python -m dvs.native.node`, S = 8, FileLogStore with
fsync, real gRPC. The client is the gateway's coordinator over gRPC (see cluster.py). Checked:
- initial election: one ready leader per shard, leaders on several nodes;
- writes and reads at the three consistency levels;
- `kill -9` of a shard's leader → a new leader, and no confirmed write lost;
- a node killed and restarted → it recovers its log from disk, catches up and gets ready;
- partition 2|3 (Admin.DropPeers) → the minority confirms nothing and keeps serving `eventual`,
  its old leader steps down, and after the heal everything converges with no new election;
- a disk error in one node → that process exits (C4-1) and the other four keep going.
"""

from __future__ import annotations

import asyncio
import sys
import time
from collections.abc import AsyncIterator, Sequence
from pathlib import Path

import pytest

from dvs.coordinator.transport import NotPrimary, ReplicaUnreachable
from dvs.coordinator.types import SearchRequest
from dvs.core.errors import DeadlineExceeded, Overloaded, Unavailable
from dvs.core.model import ShardSearchRequest, WriteOp, WriteResult
from dvs.native.node.process import EXIT_FATAL
from tests.integration.native.cluster import (
    NODES,
    SHARDS,
    LocalCluster,
    ids_in_shard,
    query_vector,
    until,
    upsert,
)

pytestmark = [
    pytest.mark.native,
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX processes, signals and rlimits"),
]

RETRYABLE = (Unavailable, DeadlineExceeded, Overloaded)  # outcome unknown or not yet: retry


@pytest.fixture
async def cluster(tmp_path: Path) -> AsyncIterator[LocalCluster]:
    async with LocalCluster(tmp_path) as c:
        yield c


async def write_confirmed(
    c: LocalCluster, ops: Sequence[WriteOp], timeout_s: float = 20
) -> dict[str, WriteResult]:
    """Write `ops` through the coordinator, retrying what is unknown or unavailable with the
    SAME request_id (dedup makes it safe), until every op is confirmed."""
    pending, confirmed = list(ops), {}
    end = time.monotonic() + timeout_s
    while pending:
        outcomes = await c.backend.write(pending)
        retry = []
        for op, outcome in zip(pending, outcomes, strict=True):
            if isinstance(outcome, WriteResult):
                assert outcome.status == "ok", outcome
                confirmed[op.id] = outcome
            elif isinstance(outcome, RETRYABLE):
                retry.append(op)
            else:
                raise AssertionError(f"{op.id}: unexpected outcome {outcome!r}")
        pending = retry
        if pending:
            assert time.monotonic() < end, f"{len(pending)} writes never confirmed"
            await asyncio.sleep(0.1)
    return confirmed


async def assert_all_present(c: LocalCluster, confirmed: dict[str, WriteResult]) -> None:
    """Strong reads: every confirmed write is there, at the version it was confirmed with."""
    for vid, res in confirmed.items():
        got = await c.backend.get("demo", vid, "strong", 0, 3.0)
        assert got.status == "ok" and got.item is not None, f"confirmed write {vid} lost"
        assert got.item.version == res.seq, (vid, got.item.version, res.seq)


def search(consistency: str, k: int = 100, tokens: dict[int, int] | None = None) -> SearchRequest:
    return SearchRequest(
        query_id="q",
        collection="demo",
        vector=query_vector(),
        k=k,
        filter=None,
        consistency=consistency,  # type: ignore[arg-type]
        deadline_s=3.0,
        tokens=tokens or {},
    )


# ───────────────────────────── election, reads and writes ─────────────────────────────


async def test_initial_election_gives_every_shard_one_ready_leader(cluster: LocalCluster) -> None:
    leaders = await cluster.stable_leaders()
    assert sorted(leaders) == list(range(SHARDS))
    assert all(term >= 1 for _, term in leaders.values())
    spread = {node for node, _ in leaders.values()}
    assert len(spread) >= 2, f"every leader on one node: {leaders}"
    for node in NODES:  # agreement A8 evidence of the start-up
        assert len(cluster.events(node, "storage.started")) == 1
        ready = {e["shard"] for e in cluster.events(node, "replica.ready")}
        assert ready == set(range(SHARDS))


async def test_writes_and_reads_at_the_three_levels(cluster: LocalCluster) -> None:
    await cluster.stable_leaders()
    ops = [upsert(f"v{i}", f"r{i}", x=1.0 + i) for i in range(40)]
    confirmed = await write_confirmed(cluster, ops)
    assert len(confirmed) == 40

    strong = await cluster.backend.search(search("strong", k=5))
    assert not strong.partial and strong.coverage == 1.0
    assert [h.id for h in strong.hits] == ["v0", "v1", "v2", "v3", "v4"]  # x = 1, 2, 3, ...

    tokens: dict[int, int] = {}
    for res in confirmed.values():
        tokens[res.shard] = max(tokens.get(res.shard, 0), res.seq)
    ryw = await cluster.backend.search(search("read_your_writes", tokens=tokens))
    assert not ryw.partial and {h.id for h in ryw.hits} == set(confirmed)

    async def eventual_sees_all() -> bool:
        res = await cluster.backend.search(search("eventual"))
        return not res.partial and len(res.hits) == 40

    await until(eventual_sees_all, 10, "eventual reads converge")
    for vid in ("v0", "v17", "v39"):
        res = confirmed[vid]
        got = await cluster.backend.get("demo", vid, "read_your_writes", res.seq, 3.0)
        assert got.status == "ok" and got.item is not None and got.item.version == res.seq


# ───────────────────────────── failures ─────────────────────────────


async def test_kill_9_of_a_leader_elects_another_and_loses_no_confirmed_write(
    cluster: LocalCluster,
) -> None:
    leaders = await cluster.stable_leaders()
    victim, old_term = leaders[0]
    ids = iter(ids_in_shard(0, 10_000, "k"))
    confirmed: dict[str, WriteResult] = {}
    killed_at: list[float] = []
    first_after_kill: list[float] = []

    async def writer() -> None:  # one write at a time to shard 0, until told to stop
        while not stop.is_set():
            vid = next(ids)
            began = time.monotonic()
            res = await write_confirmed(cluster, [upsert(vid, f"r-{vid}")])
            confirmed.update(res)
            # T_FAILOVER: crash → first write STARTED after it is confirmed (not one in flight)
            if killed_at and began > killed_at[0] and not first_after_kill:
                first_after_kill.append(time.monotonic())

    stop = asyncio.Event()
    task = asyncio.get_running_loop().create_task(writer())
    await until(lambda: _gt(len(confirmed), 20), 10, "writes before the crash")
    cluster.kill(victim)  # SIGKILL: nothing flushed, nothing closed
    killed_at.append(time.monotonic())

    survivors = [n for n in NODES if n != victim]
    after = await cluster.stable_leaders(survivors)
    new_leader, new_term = after[0]
    assert new_leader != victim and new_term > old_term
    await until(lambda: _gt(len(first_after_kill), 0), 15, "a write confirmed after the crash")
    stop.set()
    await task

    failover_s = first_after_kill[0] - killed_at[0]
    assert failover_s < 10.0, f"T_FAILOVER {failover_s:.2f}s"  # REQ-7.2, C1
    print(f"\nfailover of shard 0: {failover_s:.2f}s; {len(confirmed)} confirmed writes")
    await assert_all_present(cluster, confirmed)  # REQ-7.3: 0 confirmed writes lost


async def test_a_restarted_node_recovers_from_disk_catches_up_and_gets_ready(
    cluster: LocalCluster,
) -> None:
    await cluster.stable_leaders()
    before = await write_confirmed(cluster, [upsert(f"a{i}", f"ra{i}") for i in range(40)])
    victim = "n3"
    cluster.kill(victim)
    while_down = await write_confirmed(cluster, [upsert(f"b{i}", f"rb{i}") for i in range(40)])

    cluster.start(victim)
    await cluster.stable_leaders()  # every replica of every node ready again (REQ-3.3)
    started = cluster.events(victim, "storage.started")
    assert len(started) == 2 and started[1]["recovered_entries"] > 0  # its log came from disk
    assert started[0]["incarnation"] != started[1]["incarnation"]
    ready = [
        e
        for e in cluster.events(victim, "replica.ready")
        if e["incarnation"] == started[1]["incarnation"]
    ]
    assert {e["shard"] for e in ready} == set(range(SHARDS))
    assert all(e["recovery_ms"] >= 0 for e in ready)
    restarted = [
        e
        for e in cluster.events(victim, "replica.not_ready")
        if e["incarnation"] == started[1]["incarnation"]
    ]
    assert all(e["torn_tail_bytes"] >= 0 for e in restarted)  # a torn last append is visible

    for vid, res in {**before, **while_down}.items():  # its own copy has everything
        got = await cluster.transport.get(
            f"s{res.shard}/{victim}", res.shard, "demo", vid, 0, 2.0, "eventual"
        )
        assert got.status == "ok" and got.item is not None and got.item.version == res.seq


async def test_partition_2_3_minority_commits_nothing_and_the_heal_converges(
    cluster: LocalCluster,
) -> None:
    leaders = await cluster.stable_leaders()
    old_leader, old_term = leaders[0]
    minority = [old_leader, next(n for n in NODES if n != old_leader)]
    majority = [n for n in NODES if n not in minority]
    a_id, m_id, b_id = ids_in_shard(0, 3, "p")
    first = await write_confirmed(cluster, [upsert(a_id, "ra")])

    await cluster.partition(minority, majority)
    try:  # straight to the old leader, cut off from the majority: never confirmed (REQ-7.1)
        (outcome,) = await cluster.transport.write(f"s0/{old_leader}", [upsert(m_id, "rm")], 1.5)
        assert isinstance(outcome, DeadlineExceeded), outcome  # outcome unknown, not success
    except (NotPrimary, ReplicaUnreachable):
        pass  # it had already stepped down: also fine, nothing confirmed

    side = await cluster.stable_leaders(majority)
    new_leader, new_term = side[0]
    assert new_leader in majority and new_term > old_term  # REQ-7.2: the majority goes on
    (b,) = await cluster.transport.write(f"s0/{new_leader}", [upsert(b_id, "rb")], 3.0)
    assert isinstance(b, WriteResult) and b.status == "ok"

    async def old_leader_stepped_down() -> bool:
        st = await cluster.status(old_leader)
        return st is not None and st.replicas[0].role != "leader"

    await until(old_leader_stepped_down, 5, "the isolated leader steps down (check quorum)")
    stepped = [e for e in cluster.events(old_leader, "raft.stepped_down") if e["shard"] == 0]
    assert any(e["reason"] == "check_quorum" for e in stepped)

    other = minority[1]  # C4-2: a ready minority replica still serves eventual, behind
    stale = await cluster.transport.search(f"s0/{other}", _query(0), 2.0)
    assert stale.status == "ok" and stale.applied_seq < b.seq
    ryw = await cluster.transport.search(f"s0/{other}", _query(0, "read_your_writes", b.seq), 2.0)
    assert ryw.status == "stale"

    await cluster.heal()
    healed = await cluster.stable_leaders()
    assert healed[0] == (new_leader, new_term)  # pre-vote: no election when they come back

    async def converged() -> bool:
        states = await cluster.statuses()
        applied = [st.replicas[0].applied_seq for st in states.values()]
        return len(applied) == 5 and min(applied) >= b.seq

    await until(converged, 10, "every replica of shard 0 catches up")
    truncated = [e for e in cluster.events(old_leader, "raft.truncated") if e["shard"] == 0]
    assert truncated, "the old leader's unconfirmed entry was not truncated"
    gone = await cluster.backend.get("demo", m_id, "strong", 0, 3.0)
    assert gone.status == "not_found"  # the minority's write never entered the history
    await assert_all_present(cluster, {**first, b_id: b})


async def test_a_disk_error_stops_that_process_and_the_others_keep_going(tmp_path: Path) -> None:
    async with LocalCluster(tmp_path, fsize_limits={"n5": 48 * 1024}) as c:
        await c.stable_leaders()
        confirmed: dict[str, WriteResult] = {}
        batch = 0

        async def n5_exited() -> bool:
            nonlocal batch
            if c.returncode("n5") is not None:
                return True
            ids = ids_in_shard(0, 50 * (batch + 1), "d")[50 * batch :]
            batch += 1
            confirmed.update(await write_confirmed(c, [upsert(v, f"r-{v}") for v in ids]))
            return False

        await until(n5_exited, 30, "n5 fills its disk and exits")
        assert c.returncode("n5") == EXIT_FATAL  # C4-1: stops like a crash
        c.nodes.pop("n5")
        await c.stable_leaders([n for n in NODES if n != "n5"])
        more = await write_confirmed(c, [upsert(f"e{i}", f"re{i}") for i in range(20)])
        await assert_all_present(c, {**confirmed, **more})


# ───────────────────────────── helpers ─────────────────────────────


async def _gt(value: int, than: int) -> bool:
    return value > than


def _query(shard: int, consistency: str = "eventual", min_seq: int = 0) -> ShardSearchRequest:
    return ShardSearchRequest("q", shard, "demo", query_vector(), 5, None, min_seq, consistency)  # type: ignore[arg-type]
