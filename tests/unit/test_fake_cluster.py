"""J-08: the fake storage cluster answers the internal gRPC contract like a real replica (A4).

Real gRPC servers on 127.0.0.1 with free ports (decision of J-08: in the normal suite).
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import grpc
import numpy as np
import pytest

from dvs.config import load_config
from dvs.core.errors import DeadlineExceeded
from dvs.core.model import CollectionSpec, Consistency, Limits, ShardSearchRequest, WriteOp
from dvs.core.validation import make_write_op
from dvs.native import codec
from dvs.native.codec import GetQuery, WriteBatch
from dvs.native.proto import internal_pb2 as pb
from dvs.native.proto import internal_pb2_grpc as pb_grpc
from tools.fake_cluster import FakeCluster, from_config

ROOT = Path(__file__).resolve().parents[2]
SPEC = CollectionSpec("demo", 4, "l2")
QUERY = np.array([1, 0, 0, 0], dtype=np.float32)


def upsert(vid: str, request_id: str = "r1") -> WriteOp:
    return make_write_op("upsert", SPEC, vid, request_id, Limits(), [1, 0, 0, 0], {"cat": "c1"})


class Client:
    """Talks to one node, like the gateway's transport will."""

    def __init__(self, address: str, *, own_connection: bool = False) -> None:
        # gRPC shares one connection between channels to the same address unless told not to.
        options = [("grpc.use_local_subchannel_pool", 1)] if own_connection else None
        self.channel = grpc.aio.insecure_channel(address, options=options)
        self.node = pb_grpc.ShardNodeStub(self.channel)
        self.admin = pb_grpc.AdminStub(self.channel)

    async def write(self, shard: int, *ops: WriteOp, timeout: float = 2) -> Any:
        batch = WriteBatch(shard, ops, 1000)
        return await self.node.Write(codec.encode_write_request(batch), timeout=timeout)

    async def search(
        self,
        shard: int,
        consistency: Consistency = "eventual",
        min_seq: int = 0,
        timeout: float = 2,
    ) -> Any:
        req = ShardSearchRequest("q", shard, "demo", QUERY, 5, None, min_seq, consistency)
        return await self.node.Search(codec.encode_search_request(req), timeout=timeout)

    async def get(
        self, shard: int, vid: str, consistency: Consistency = "eventual", min_seq: int = 0
    ) -> Any:
        query = GetQuery(shard, "demo", vid, consistency, min_seq)
        return await self.node.Get(codec.encode_get_request(query), timeout=2)

    async def status(self) -> codec.NodeStatus:
        reply = await self.node.Status(codec.encode_status_request(), timeout=2)
        return codec.decode_status_reply(reply)


@pytest.fixture
async def cluster() -> AsyncIterator[FakeCluster]:
    fake = FakeCluster({n: "127.0.0.1:0" for n in ("n1", "n2", "n3")}, 2, [SPEC])
    await fake.start()
    try:
        yield fake
    finally:
        await fake.stop()


@pytest.fixture
async def nodes(cluster: FakeCluster) -> AsyncIterator[dict[str, Client]]:
    clients = {n: Client(cluster.address(n)) for n in cluster.node_ids}
    try:
        yield clients
    finally:
        for client in clients.values():
            await client.channel.close()


async def rpc_error(call: Any) -> grpc.StatusCode:
    with pytest.raises(grpc.aio.AioRpcError) as info:
        await call
    return info.value.code()


# ───────────────────────────── normal behaviour ─────────────────────────────


async def test_leaders_are_spread_and_status_reports_them(
    cluster: FakeCluster, nodes: dict[str, Client]
) -> None:
    assert (cluster.leader(0), cluster.leader(1)) == ("n1", "n2")  # shard s → node s mod N
    status = await nodes["n2"].status()
    assert status.node_id == "n2" and status.incarnation == cluster.incarnation("n2")
    roles = {r.replica_id: (r.role, r.leader_hint, r.term, r.ready) for r in status.replicas}
    assert roles == {"s0/n2": ("follower", "n1", 1, True), "s1/n2": ("leader", "n2", 1, True)}


async def test_writes_go_to_the_leader_and_followers_point_to_it(
    nodes: dict[str, Client],
) -> None:
    reply = await nodes["n1"].write(0, upsert("a"))
    (first,) = codec.decode_write_outcomes(reply)
    assert (reply.status, first.status, first.seq, first.created) == ("ok", "ok", 1, True)
    again = codec.decode_write_outcomes(await nodes["n1"].write(0, upsert("a")))
    assert again == [first]  # same request_id: the same result, applied once
    redirect = await nodes["n2"].write(0, upsert("b", "r2"))
    assert (redirect.status, redirect.leader_hint, redirect.term) == ("not_leader", "n1", 1)


async def test_reads_follow_the_three_consistency_levels(nodes: dict[str, Client]) -> None:
    await nodes["n1"].write(0, upsert("a"))
    eventual = codec.decode_search_reply(await nodes["n2"].search(0))
    assert eventual.status == "ok" and [h.id for h in eventual.hits] == ["a"]
    ryw = codec.decode_search_reply(await nodes["n3"].search(0, "read_your_writes", min_seq=1))
    assert ryw.status == "ok" and ryw.applied_seq == 1
    ahead = codec.decode_search_reply(await nodes["n3"].search(0, "read_your_writes", min_seq=9))
    assert ahead.status == "stale"
    strong_follower = await nodes["n2"].search(0, "strong")
    assert (strong_follower.status, strong_follower.leader_hint) == ("not_leader", "n1")
    strong_leader = codec.decode_search_reply(await nodes["n1"].search(0, "strong"))
    assert [h.id for h in strong_leader.hits] == ["a"]
    item = codec.decode_get_reply(await nodes["n3"].get(0, "a"))
    assert item.status == "ok" and item.item is not None and item.item.metadata == {"cat": "c1"}
    missing = codec.decode_get_reply(await nodes["n3"].get(0, "zzz"))
    assert missing.status == "not_found" and missing.item is None
    assert (await nodes["n2"].get(0, "a", "strong")).leader_hint == "n1"


async def test_a_new_leader_raises_the_term_and_takes_a_position(
    cluster: FakeCluster, nodes: dict[str, Client]
) -> None:
    await nodes["n1"].write(0, upsert("a"))
    cluster.set_leader(0, "n3")
    assert (cluster.term(0), cluster.core(0).applied_seq) == (2, 2)  # the new leader's no-op
    old = await nodes["n1"].write(0, upsert("b", "r2"))
    assert (old.status, old.leader_hint, old.term) == ("not_leader", "n3", 2)
    (result,) = codec.decode_write_outcomes(await nodes["n3"].write(0, upsert("b", "r2")))
    assert result.seq == 3


# ───────────────────────────── modes: every row of table A4 ─────────────────────────────


@pytest.mark.parametrize(
    ("mode", "code"),
    [("down", grpc.StatusCode.UNAVAILABLE), ("overloaded", grpc.StatusCode.RESOURCE_EXHAUSTED)],
)
async def test_transport_level_modes(
    cluster: FakeCluster, nodes: dict[str, Client], mode: Any, code: grpc.StatusCode
) -> None:
    cluster.set_mode("n1", mode, [0])
    assert await rpc_error(nodes["n1"].write(0, upsert("a"))) == code
    assert await rpc_error(nodes["n1"].search(0)) == code
    assert await rpc_error(nodes["n1"].get(0, "a")) == code
    assert codec.decode_search_reply(await nodes["n1"].search(1)).status == "ok"  # other shard
    cluster.clear_modes()
    assert codec.decode_search_reply(await nodes["n1"].search(0)).status == "ok"


async def test_an_unserved_replica(cluster: FakeCluster, nodes: dict[str, Client]) -> None:
    cluster.set_mode("n1", "unserved", [0])
    assert codec.decode_search_reply(await nodes["n1"].search(0)).status == "unserved"
    assert codec.decode_get_reply(await nodes["n1"].get(0, "a")).status == "unserved"
    write = await nodes["n1"].write(0, upsert("a"))
    assert (write.status, write.leader_hint) == ("not_ready", "n1")
    (replica,) = [r for r in (await nodes["n1"].status()).replicas if r.shard == 0]
    assert not replica.ready


async def test_a_stale_replica(cluster: FakeCluster, nodes: dict[str, Client]) -> None:
    await nodes["n1"].write(0, upsert("a"))
    cluster.set_mode("n2", "stale", [0])
    stale = codec.decode_search_reply(await nodes["n2"].search(0, "read_your_writes", min_seq=1))
    assert (stale.status, stale.applied_seq) == ("stale", 0)
    assert codec.decode_search_reply(await nodes["n2"].search(0)).status == "ok"


async def test_an_election_in_progress(cluster: FakeCluster, nodes: dict[str, Client]) -> None:
    cluster.set_mode("n1", "electing", [0])
    write = await nodes["n1"].write(0, upsert("a"))
    assert (write.status, write.leader_hint) == ("not_leader", "")  # no hint: no leader yet
    strong = await nodes["n1"].search(0, "strong")
    assert (strong.status, strong.leader_hint) == ("not_leader", "")
    (replica,) = [r for r in (await nodes["n1"].status()).replicas if r.shard == 0]
    assert (replica.role, replica.leader_hint) == ("candidate", "")


async def test_an_unknown_outcome_is_settled_by_retrying(
    cluster: FakeCluster, nodes: dict[str, Client]
) -> None:
    cluster.set_mode("n1", "unknown_outcome", [0])
    (outcome,) = codec.decode_write_outcomes(await nodes["n1"].write(0, upsert("a")))
    assert isinstance(outcome, DeadlineExceeded)
    assert cluster.core(0).count("demo") == 1  # it was applied after all
    cluster.clear_modes()
    (retry,) = codec.decode_write_outcomes(await nodes["n1"].write(0, upsert("a")))
    assert (retry.status, retry.seq) == ("ok", 1)  # same request_id: the original result


async def test_admin_delays_like_the_real_node(nodes: dict[str, Client]) -> None:
    admin = nodes["n2"].admin
    delay = pb.DelayRequest(version=1, shards=[0], ops=["search"], ms=400, mode="async")
    assert (await admin.InjectDelay(delay, timeout=2)).ok
    slow = nodes["n2"].search(0, timeout=0.1)
    assert await rpc_error(slow) == grpc.StatusCode.DEADLINE_EXCEEDED
    assert codec.decode_search_reply(await nodes["n2"].search(1, timeout=0.1)).status == "ok"
    assert (await admin.ClearFaults(pb.ClearRequest(version=1), timeout=2)).ok
    assert codec.decode_search_reply(await nodes["n2"].search(0, timeout=0.3)).status == "ok"
    bad = await admin.InjectDelay(pb.DelayRequest(version=1, ms=10, mode="sideways"), timeout=2)
    assert not bad.ok and "mode" in bad.message


async def test_admin_refuses_when_fault_injection_is_disabled() -> None:
    fake = FakeCluster({"n1": "127.0.0.1:0"}, 1, [SPEC], fault_injection=False)
    await fake.start()
    client = Client(fake.address("n1"))
    try:
        delay = pb.DelayRequest(version=1, ms=10, mode="async")
        reply = await client.admin.InjectDelay(delay, timeout=2)
        assert not reply.ok and "disabled" in reply.message
    finally:
        await client.channel.close()
        await fake.stop()


async def test_a_stopped_node_is_unavailable_until_it_restarts(
    cluster: FakeCluster, nodes: dict[str, Client]
) -> None:
    await nodes["n1"].write(0, upsert("a"))
    before = cluster.incarnation("n3")
    await cluster.stop_node("n3")
    # Linux refuses the connection at once; Windows retries for ~2 s first, hence the timeout.
    assert await rpc_error(nodes["n3"].search(0, timeout=5)) == grpc.StatusCode.UNAVAILABLE
    await cluster.start_node("n3")  # same address, new incarnation
    assert cluster.incarnation("n3") != before
    # A new connection: the old one waits out gRPC's reconnect backoff (the transport of J-09
    # tunes it so that a restarted node is used again quickly).
    fresh = Client(cluster.address("n3"), own_connection=True)
    try:
        restarted = codec.decode_search_reply(await fresh.search(0, timeout=5))
    finally:
        await fresh.channel.close()
    assert [h.id for h in restarted.hits] == ["a"]


async def test_one_node_per_process_followers_do_not_serve_reads() -> None:
    fake = FakeCluster({n: "127.0.0.1:0" for n in ("n1", "n2", "n3")}, 2, [SPEC], serve=["n2"])
    assert not fake.shared
    await fake.start()
    client = Client(fake.address("n2"))
    try:  # n2 follows shard 0 (led by n1, another process) and leads shard 1
        assert codec.decode_search_reply(await client.search(0)).status == "unserved"
        strong = await client.search(0, "strong")
        assert (strong.status, strong.leader_hint) == ("not_leader", "n1")
        assert (await client.write(1, upsert("a"))).status == "ok"
        assert [h.id for h in codec.decode_search_reply(await client.search(1)).hits] == ["a"]
    finally:
        await client.channel.close()
        await fake.stop()


async def test_malformed_requests_are_rejected(nodes: dict[str, Client]) -> None:
    no_version = nodes["n1"].node.Write(pb.WriteRequest(), timeout=2)
    assert await rpc_error(no_version) == grpc.StatusCode.INVALID_ARGUMENT
    assert await rpc_error(nodes["n1"].search(7)) == grpc.StatusCode.INVALID_ARGUMENT


def test_built_from_a_phase_2_configuration() -> None:
    config = load_config(ROOT / "deploy" / "native" / "config.local.yaml")
    fake = from_config(config)
    assert fake.node_ids == ("n1", "n2", "n3", "n4", "n5") and fake.shared
    assert (fake.num_shards, fake.address("n1")) == (8, "127.0.0.1:7001")
    single = from_config(config, node_id="n3")
    assert single.served == ("n3",) and not single.shared
    with pytest.raises(ValueError, match="nodes"):
        from_config(load_config(ROOT / "deploy" / "ray" / "config.ray.yaml"))
