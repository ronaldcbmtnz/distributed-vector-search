"""R-11a / R-11b: five real storage nodes (NodeProcess) over gRPC on 127.0.0.1, in this process.

Every node has its own gRPC server, GrpcPeerBus and FileLogStore per shard (in a temporary
directory, fsync off). The client side is the gateway's own GrpcShardTransport (J-09), so each
answer is checked as the gateway will see it: agreements A3 and A4 from both ends.

The five separate OS processes, `kill -9` and partitions are R-15 (`make test-native`).
"""

from __future__ import annotations

import asyncio
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import grpc
import numpy as np
import pytest
import yaml

from dvs.config import Config
from dvs.coordinator.transport import NotPrimary, ReplicaUnreachable
from dvs.core.errors import InvalidArgument
from dvs.core.hashing import shard_for
from dvs.core.model import CollectionSpec, Limits, ShardSearchRequest, WriteOp, WriteResult
from dvs.core.validation import make_write_op
from dvs.native.codec import DESTINATION_HEADER
from dvs.native.leaders import LeaderTracker
from dvs.native.node.grpc_bus import GrpcPeerBus
from dvs.native.node.process import EXIT_FATAL, NodeProcess, listen_address
from dvs.native.node.server import budget, status_code_for
from dvs.native.proto import internal_pb2 as pb
from dvs.native.proto import internal_pb2_grpc as pb_grpc
from dvs.native.raft.messages import AppendRequest, Message
from dvs.native.replica import PeerDropped, ReplicaQueueFull, ReplicaStopped
from dvs.native.transport import CHANNEL_OPTIONS, GrpcShardTransport

ROOT = Path(__file__).resolve().parents[4]
LOCAL = ROOT / "deploy" / "native" / "config.local.yaml"
NODES = ("n1", "n2", "n3", "n4", "n5")
SHARDS = 2
DEMO = CollectionSpec("demo", 128, "l2")


def free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    try:
        for s in socks:
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in socks]
    finally:
        for s in socks:
            s.close()


def make_config(*, fault_injection: bool = True) -> Config:
    """The local configuration on free ports, with fast Raft timing for tests."""
    raw = yaml.safe_load(LOCAL.read_text(encoding="utf-8"))
    ports = free_ports(2 * len(NODES))
    raw["nodes"] = [
        {"node_id": n, "storage": f"127.0.0.1:{ports[i]}", "gateway": f"127.0.0.1:{ports[-i - 1]}"}
        for i, n in enumerate(NODES)
    ]
    raw["cluster"] = {"num_shards": SHARDS, "replication_factor": len(NODES)}
    raw["raft"] = {
        "tick_ms": 20,
        "heartbeat_ms": 40,
        "election_timeout_ms": [300, 600],
        "rpc_timeout_ms": 300,
    }
    raw["storage"] = {"data_dir": "unused", "fsync": False}
    raw["fault_injection"] = {"enabled": fault_injection}
    return Config.model_validate(raw)


def vector(x: float = 1.0) -> list[float]:
    return [x] + [0.0] * 127


def upsert(vid: str, rid: str, x: float = 1.0) -> WriteOp:
    return make_write_op("upsert", DEMO, vid, rid, Limits(), vector(x), {"cat": "c1"})


def id_in_shard(shard: int, prefix: str = "v") -> str:
    return next(
        f"{prefix}{i}" for i in range(10_000) if shard_for("demo", f"{prefix}{i}", SHARDS) == shard
    )


def query(shard: int, consistency: str = "eventual", min_seq: int = 0) -> ShardSearchRequest:
    q = np.asarray(vector(), dtype=np.float32)
    return ShardSearchRequest("q1", shard, "demo", q, 5, None, min_seq, consistency)  # type: ignore[arg-type]


async def until[T](check: Callable[[], Awaitable[T | None]], timeout_s: float = 10.0) -> T:
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout_s
    while True:
        value = await check()
        if value is not None and value is not False:
            return value
        if loop.time() > end:
            raise AssertionError("condition not reached in time")
        await asyncio.sleep(0.05)


@dataclass
class Cluster:
    config: Config
    root: Path
    nodes: dict[str, NodeProcess] = field(default_factory=dict)
    exits: list[tuple[str, int]] = field(default_factory=list)
    transport: GrpcShardTransport | None = None
    tracker: LeaderTracker | None = None

    async def start_node(self, node_id: str) -> NodeProcess:
        node = NodeProcess(
            self.config,
            node_id,
            data_dir=self.root / node_id,
            exit_fn=lambda code, n=node_id: self.exits.append((n, code)),
        )
        await node.start()
        self.nodes[node_id] = node
        return node

    async def stop_node(self, node_id: str) -> None:
        await self.nodes.pop(node_id).stop()

    @property
    def client(self) -> GrpcShardTransport:
        assert self.transport is not None
        return self.transport

    async def leader(self, shard: int) -> str:
        """Wait until `shard` has one ready leader and every running replica is ready."""

        async def check() -> str | None:
            states = [n.status() for n in self.nodes.values()]
            replicas = [r for st in states for r in st.replicas if r.shard == shard]
            leaders = [r for r in replicas if r.role == "leader" and r.ready]
            if len(leaders) != 1 or not all(r.ready for r in replicas):
                return None
            return leaders[0].node_id

        return await until(check)


@pytest.fixture
async def cluster(tmp_path: Path) -> AsyncIterator[Cluster]:
    c = Cluster(make_config(), tmp_path)
    try:
        for n in NODES:
            await c.start_node(n)
        c.tracker = LeaderTracker(NODES, SHARDS)
        addresses = {n.node_id: n.storage for n in c.config.nodes}
        c.transport = GrpcShardTransport(addresses, c.tracker, write_timeout_s=2.0)
        yield c
    finally:
        if c.transport is not None:
            await c.transport.close()
        for n in list(c.nodes):
            await c.stop_node(n)


def follower_of(leader: str) -> str:
    return next(n for n in NODES if n != leader)


# ───────────────────────────── ShardNode (gateway → storage) ─────────────────────────────


async def test_every_shard_elects_one_leader_visible_in_status(cluster: Cluster) -> None:
    leaders = [await cluster.leader(s) for s in range(SHARDS)]
    status = await cluster.client.node_status("n1", 2.0)
    assert status.node_id == "n1" and status.incarnation == cluster.nodes["n1"].incarnation
    assert [r.replica_id for r in status.replicas] == [f"s{s}/n1" for s in range(SHARDS)]
    for s, r in enumerate(status.replicas):
        assert r.ready and r.term >= 1 and r.leader_hint == leaders[s]
        assert r.role == ("leader" if leaders[s] == "n1" else "follower")


async def test_writes_go_to_the_leader_and_followers_redirect(cluster: Cluster) -> None:
    leader = await cluster.leader(0)
    follower = follower_of(leader)
    vid = id_in_shard(0)
    (result,) = await cluster.client.write(f"s0/{leader}", [upsert(vid, "r1")], 3.0)
    assert isinstance(result, WriteResult) and result.status == "ok" and result.seq >= 1
    (again,) = await cluster.client.write(f"s0/{leader}", [upsert(vid, "r1")], 3.0)
    assert again == result  # dedup: same request_id, same token (REQ-1.2)

    with pytest.raises(NotPrimary):  # A4: not_leader + hint, and the tracker learns it
        await cluster.client.write(f"s0/{follower}", [upsert(vid, "r2")], 3.0)
    assert cluster.tracker is not None and cluster.tracker.leader(0) == leader

    (wrong,) = await cluster.client.write(f"s0/{leader}", [upsert(id_in_shard(1), "r3")], 3.0)
    assert isinstance(wrong, InvalidArgument)  # an op of another shard (per-op error)


async def test_reads_by_consistency_level(cluster: Cluster) -> None:
    leader = await cluster.leader(0)
    follower = follower_of(leader)
    vid = id_in_shard(0)
    (w,) = await cluster.client.write(f"s0/{leader}", [upsert(vid, "r1")], 3.0)
    assert isinstance(w, WriteResult)

    strong = await cluster.client.search(f"s0/{leader}", query(0, "strong"), 2.0)
    assert strong.status == "ok" and [h.id for h in strong.hits] == [vid]
    with pytest.raises(NotPrimary):  # strong on a follower (REQ-2.5)
        await cluster.client.search(f"s0/{follower}", query(0, "strong"), 2.0)

    async def ryw_on_follower() -> bool:
        res = await cluster.client.search(
            f"s0/{follower}", query(0, "read_your_writes", w.seq), 2.0
        )
        assert res.status in ("ok", "stale")  # stale at once, never waits (REQ-2.3)
        return res.status == "ok" and [h.id for h in res.hits] == [vid]

    await until(ryw_on_follower)
    eventual = await cluster.client.search(f"s0/{follower}", query(0), 2.0)
    assert eventual.status == "ok" and eventual.applied_seq >= w.seq

    got = await cluster.client.get(f"s0/{leader}", 0, "demo", vid, 0, 2.0, "strong")
    assert got.status == "ok" and got.item is not None and got.item.version == w.seq
    with pytest.raises(NotPrimary):
        await cluster.client.get(f"s0/{follower}", 0, "demo", vid, 0, 2.0, "strong")
    missing = await cluster.client.get(f"s0/{leader}", 0, "demo", "nope", 0, 2.0, "eventual")
    assert missing.status == "not_found"


async def test_a_stopped_node_is_unreachable(cluster: Cluster) -> None:
    await cluster.leader(0)
    await cluster.stop_node("n5")
    with pytest.raises(ReplicaUnreachable):  # A4: process down → UNAVAILABLE
        await cluster.client.search("s0/n5", query(0), 1.0)


# ───────────────────────────── Raft (storage ↔ storage) ─────────────────────────────


async def test_raft_service_checks_its_caller(cluster: Cluster) -> None:
    await cluster.leader(0)
    async with grpc.aio.insecure_channel(cluster.config.nodes[0].storage) as channel:
        raft = pb_grpc.RaftStub(channel)
        admin = pb_grpc.AdminStub(channel)
        vote = pb.VoteRequest(version=1, shard=0, term=1, candidate_id="n2", pre_vote=True)
        to_n1 = ((DESTINATION_HEADER, "n1"),)

        reply = await raft.RequestVote(vote, timeout=2.0, metadata=to_n1)  # a real peer
        assert reply.version == 1 and not reply.vote_granted  # n1 hears a leader: no pre-vote

        # A3: every Raft call names its destination, and only that node answers it
        with pytest.raises(grpc.aio.AioRpcError) as err:
            await raft.RequestVote(vote, timeout=2.0)
        assert err.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        with pytest.raises(grpc.aio.AioRpcError) as err:  # n1 at an address meant for n3
            await raft.RequestVote(vote, timeout=2.0, metadata=((DESTINATION_HEADER, "n3"),))
        assert err.value.code() == grpc.StatusCode.FAILED_PRECONDITION

        for bad, code in [
            (pb.VoteRequest(version=1, shard=0, term=1, candidate_id="zz"), "INVALID_ARGUMENT"),
            (pb.VoteRequest(version=1, shard=9, term=1, candidate_id="n2"), "INVALID_ARGUMENT"),
            (pb.VoteRequest(version=2, shard=0, term=1, candidate_id="n2"), "INVALID_ARGUMENT"),
        ]:
            with pytest.raises(grpc.aio.AioRpcError) as err:
                await raft.RequestVote(bad, timeout=2.0, metadata=to_n1)
            assert err.value.code().name == code

        assert (await admin.DropPeers(pb.DropRequest(version=1, peers=["n2"]), timeout=2.0)).ok
        with pytest.raises(grpc.aio.AioRpcError) as err:  # dropped peer: UNAVAILABLE (A9)
            await raft.RequestVote(vote, timeout=2.0, metadata=to_n1)
        assert err.value.code() == grpc.StatusCode.UNAVAILABLE
        assert (await admin.ClearFaults(pb.ClearRequest(version=1), timeout=2.0)).ok
        assert (await raft.RequestVote(vote, timeout=2.0, metadata=to_n1)).version == 1


class _Replies:
    """Stands in for the replica of shard 0 behind a bus: records the replies it is given."""

    shard = 0

    def __init__(self) -> None:
        self.replies: list[tuple[str, object]] = []

    def on_raft_reply(self, src: str, body: object) -> None:
        self.replies.append((src, body))


async def test_a_reply_from_the_wrong_node_is_never_counted(cluster: Cluster) -> None:
    """Docker can give a restarted container another node's old IP, so "n2:7000" may reach n1.
    n1 must refuse a call meant for n2: counted as n2's, its reply makes a leader count one
    copy (or one vote) twice. Found in the Docker campaign: a follower stuck for good, because
    its leader believed it held an entry only the other node had."""
    await cluster.leader(0)
    n1_address = cluster.config.nodes[0].storage
    bus = GrpcPeerBus({"n2": n1_address}, rpc_timeout_s=2.0)  # n2's name resolves to n1
    replica = _Replies()
    bus.register(replica)  # type: ignore[arg-type]
    try:
        bus.send(0, Message("n3", "n2", AppendRequest(1, "n3", 0, 0, (), 0)))

        async def refused() -> bool:
            return bus.misaddressed["n2"] == 1

        await until(refused)
        assert replica.replies == []  # n1's answer never reaches Raft as n2's
        assert "n2" not in bus._stubs  # the channel is dropped: the next call resolves again
        # the gateway's transport refuses it too, without calling it "unknown"
        transport = GrpcShardTransport(
            {"n2": n1_address}, LeaderTracker(["n2"], 1), write_timeout_s=1.0
        )
        try:
            with pytest.raises(ReplicaUnreachable, match="misaddressed"):
                await transport.search("s0/n2", query(0), 1.0)
        finally:
            await transport.close()
    finally:
        await bus.close()


async def test_a_new_leader_after_the_leader_node_stops_keeps_confirmed_writes(
    cluster: Cluster,
) -> None:
    leader = await cluster.leader(0)
    vid = id_in_shard(0)
    (w,) = await cluster.client.write(f"s0/{leader}", [upsert(vid, "r1")], 3.0)
    assert isinstance(w, WriteResult)
    term = cluster.nodes[leader].replicas[0].raft.term  # type: ignore[union-attr]
    await cluster.stop_node(leader)

    new = await cluster.leader(0)
    assert new != leader
    assert cluster.nodes[new].replicas[0].raft.term > term  # type: ignore[union-attr]
    got = await cluster.client.get(f"s0/{new}", 0, "demo", vid, 0, 2.0, "strong")
    assert got.status == "ok" and got.item is not None and got.item.version == w.seq


# ───────────────────────────── process (R-11b) ─────────────────────────────


async def test_a_restarted_node_recovers_its_log_from_disk_and_gets_ready(
    cluster: Cluster,
) -> None:
    leader = await cluster.leader(0)
    node = follower_of(leader)
    vid = id_in_shard(0)
    (w,) = await cluster.client.write(f"s0/{leader}", [upsert(vid, "r1")], 3.0)
    assert isinstance(w, WriteResult)
    await until(lambda: _applied(cluster, node, w.seq))
    old = cluster.nodes[node].incarnation
    await cluster.stop_node(node)

    restarted = await cluster.start_node(node)
    assert restarted.incarnation != old
    assert restarted.replicas[0].raft.log.last_index >= w.seq  # type: ignore[union-attr]
    await cluster.leader(0)  # every running replica ready again (REQ-3.3)
    res = await cluster.client.search(f"s0/{node}", query(0), 2.0)
    assert res.status == "ok" and [h.id for h in res.hits] == [vid]


async def _applied(cluster: Cluster, node: str, seq: int) -> bool:
    return cluster.nodes[node].replicas[0].core.applied_seq >= seq


async def test_a_disk_error_stops_the_process_with_code_70(cluster: Cluster) -> None:
    leader = await cluster.leader(0)
    node = follower_of(leader)
    store: Any = cluster.nodes[node].replicas[0]._store

    def broken(*_: object) -> None:
        raise OSError(5, "Input/output error")

    store.append = broken
    (w,) = await cluster.client.write(f"s0/{leader}", [upsert(id_in_shard(0), "r1")], 3.0)
    assert isinstance(w, WriteResult)  # the other replicas still make a majority

    async def exited() -> bool:
        return (node, EXIT_FATAL) in cluster.exits

    await until(exited)


def test_unknown_node_id_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unknown node_id"):
        NodeProcess(make_config(), "n9", data_dir=tmp_path)


async def test_admin_is_refused_without_fault_injection(tmp_path: Path) -> None:
    config = make_config(fault_injection=False)
    node = NodeProcess(config, "n1", data_dir=tmp_path)
    await node.start()
    try:
        async with grpc.aio.insecure_channel(config.nodes[0].storage) as channel:
            admin = pb_grpc.AdminStub(channel)
            delay = pb.DelayRequest(version=1, ms=100, mode="async")
            reply = await admin.InjectDelay(delay, timeout=2.0)
            assert not reply.ok and "disabled" in reply.message
            assert not (await admin.DropPeers(pb.DropRequest(version=1), timeout=2.0)).ok
        assert node.faults.delay_for(0, "search") is None  # nothing changed (REQ-7.3)
    finally:
        await node.stop()


# ───────────────────────────── pure helpers ─────────────────────────────


def test_replica_errors_map_to_the_grpc_codes_of_a4() -> None:
    assert status_code_for(ReplicaQueueFull("s0/n1")) == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert status_code_for(ReplicaStopped("s0/n1")) == grpc.StatusCode.UNAVAILABLE
    assert status_code_for(PeerDropped("n2")) == grpc.StatusCode.UNAVAILABLE
    assert status_code_for(TimeoutError()) == grpc.StatusCode.DEADLINE_EXCEEDED
    assert status_code_for(InvalidArgument("bad")) == grpc.StatusCode.INVALID_ARGUMENT
    assert status_code_for(RuntimeError("bug")) is None


def test_budget_leaves_a_margin_for_the_answer() -> None:
    assert budget(1.0, 5.0) == pytest.approx(0.95)
    assert budget(0.1, 5.0) == pytest.approx(0.09)
    assert budget(None, 5.0) == pytest.approx(4.95)
    assert budget(3.0, 5.0, cap=2.0) == 2.0
    assert budget(-1.0, 5.0) == 0.0


def test_listen_address() -> None:
    assert listen_address("127.0.0.1:7001") == "127.0.0.1:7001"
    assert listen_address("localhost:7001") == "localhost:7001"
    assert listen_address("n1:7000") == "0.0.0.0:7000"


async def test_keepalive_pings_are_accepted_on_an_idle_connection(cluster: Cluster) -> None:
    """RJ-07: channels ping every second so that a connection a partition left half-open is
    closed and remade quickly after the heal (TCP alone retried 11 s later). The storage server
    must accept those pings: otherwise it answers GOAWAY "too_many_pings" and drops the channel."""
    assert ("grpc.keepalive_time_ms", 1000) in CHANNEL_OPTIONS
    address = cluster.config.nodes[0].storage
    async with grpc.aio.insecure_channel(address, options=CHANNEL_OPTIONS) as channel:
        stub = pb_grpc.ShardNodeStub(channel)
        await stub.Status(pb.StatusRequest(version=1), timeout=2.0)
        await asyncio.sleep(4.0)  # idle: several keepalive pings
        assert channel.get_state() == grpc.ChannelConnectivity.READY  # not dropped by GOAWAY
        await stub.Status(pb.StatusRequest(version=1), timeout=2.0)
