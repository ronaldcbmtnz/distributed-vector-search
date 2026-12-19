"""gRPC implementation of the coordinator's ShardTransport (task J-09, agreements A3 and A4).

The coordinator of phase 1 talks to "a remote shard replica" through `ShardTransport`. In phase 1
RayShardTransport implemented it with actor calls; here it is gRPC with the codec of J-03, and the
coordinator does not change.

- One channel per node, created on first use and reused. Replica ids are "s{shard}/{node}" (A1).
- Every call carries its deadline. When the awaiting task is cancelled (a hedge that lost, the
  global deadline), grpc.aio cancels the RPC on the server too.
- Table A4:
    UNAVAILABLE → ReplicaUnreachable;   DEADLINE_EXCEEDED → TransportTimeout (for a write the
    outcome is unknown);   RESOURCE_EXHAUSTED → ReplicaOverloaded (429);
    not_leader with a hint → the hint goes to the leader view (J-10), then NotPrimary, so the
    coordinator retries on the new leader;   not_leader without a hint (election in progress):
    for a write ReplicaUnreachable (503, retryable), for a `strong` read NotPrimary, so the
    coordinator reports the shard missing as `unserved` (A4) without suspecting a live replica;
    not_ready → ReplicaUnreachable (503, retryable);   stale / unserved → returned as results,
    and the coordinator handles them as in phase 1.
- Decisions of J-09 (2026-12-14):
    reconnection backoff from 0.1 s to 1 s, so a node that comes back is used again within a
    second (gRPC's default goes up to 2 minutes);
    anything outside table A4 (another gRPC code, a reply the codec rejects) is, for a read, an
    unreachable replica (another one is tried) and, for a write, an unknown outcome (504: a retry
    with the same request_id is deduplicated).
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

import grpc

from dvs.coordinator.transport import (
    NotPrimary,
    ReplicaOverloaded,
    ReplicaUnreachable,
    TransportError,
    TransportTimeout,
    WriteOutcome,
)
from dvs.core.model import (
    Consistency,
    GetResult,
    ReplicaStatus,
    ShardMap,
    ShardSearchRequest,
    ShardSearchResult,
    WriteOp,
)
from dvs.native import codec
from dvs.native.codec import CodecError, GetQuery, NodeStatus, WriteBatch
from dvs.native.proto import internal_pb2_grpc as pb_grpc

#: How long a channel replaced after a misaddressed call keeps serving the calls already on it:
#: above every deadline of a call (the longest is a search, `search_deadline_max` = 5 s).
RETIRE_GRACE_S = 10.0

CHANNEL_OPTIONS: tuple[tuple[str, int], ...] = (
    ("grpc.initial_reconnect_backoff_ms", 100),
    ("grpc.min_reconnect_backoff_ms", 100),
    ("grpc.max_reconnect_backoff_ms", 1000),
    # A node that comes back may get another IP (Docker reassigns them). gRPC looks the name up
    # again after a failure, but by default at most once every 30 s: a restarted node stayed
    # unreachable to an old channel for ~9 s after it was ready (RJ-09). Once a second.
    ("grpc.dns_min_time_between_resolutions_ms", 1000),
    ("grpc.use_local_subchannel_pool", 1),  # this transport's connections are its own
    # HTTP/2 keepalive (found in RJ-07): a partition that drops packets leaves the TCP
    # connection open, and once healed TCP only retransmits after its backed-off timer (11 s
    # after a 15 s partition). A ping every second, unanswered for a second, closes it, so the
    # channel reconnects as soon as the network is back. Peers allow it (SERVER_OPTIONS).
    ("grpc.keepalive_time_ms", 1000),
    ("grpc.keepalive_timeout_ms", 1000),
    ("grpc.keepalive_permit_without_calls", 1),
    ("grpc.http2.max_pings_without_data", 0),
)

#: Options of every storage gRPC server, so that it accepts the keepalive of CHANNEL_OPTIONS
#: (without them a server answers frequent pings with GOAWAY "too_many_pings").
SERVER_OPTIONS: tuple[tuple[str, int], ...] = (
    ("grpc.keepalive_permit_without_calls", 1),
    ("grpc.http2.min_recv_ping_interval_without_data_ms", 500),
    ("grpc.http2.max_ping_strikes", 0),
)


class LeaderView(Protocol):
    """What the transport needs from the leader tracker (task J-10)."""

    def shard_map(self) -> ShardMap: ...

    def observe(self, shard: int, node_id: str, term: int) -> None:
        """`node_id` leads `shard` in `term`, according to a replica (term 0: not given)."""
        ...


def replica_id(shard: int, node_id: str) -> str:
    """Agreement A1: the replica of `shard` on node `node_id`."""
    return f"s{shard}/{node_id}"


def parse_replica_id(replica_id: str) -> tuple[int, str]:
    """(shard, node_id) of "s{shard}/{node_id}" (agreement A1)."""
    shard, sep, node = replica_id.partition("/")
    if not sep or not node or shard[:1] != "s" or not shard[1:].isdigit():
        raise ValueError(f"malformed replica id {replica_id!r}")
    return int(shard[1:]), node


def _rpc_error(target: str, error: grpc.aio.AioRpcError, *, write: bool) -> TransportError:
    code, details = error.code(), error.details() or ""
    if code == grpc.StatusCode.UNAVAILABLE:
        return ReplicaUnreachable(target, details)
    if code == grpc.StatusCode.DEADLINE_EXCEEDED:
        return TransportTimeout(target, details)
    if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        return ReplicaOverloaded(target, details)
    return _outside_a4(target, f"{code.name}: {details}", write=write)


def _outside_a4(target: str, message: str, *, write: bool) -> TransportError:
    return TransportTimeout(target, message) if write else ReplicaUnreachable(target, message)


class GrpcShardTransport:
    """ShardTransport over gRPC to the storage nodes `nodes` (node_id → storage address).

    `write_timeout_s` is the leader's deadline to confirm a write (config `timeouts_ms.write`).
    """

    def __init__(
        self, nodes: Mapping[str, str], leaders: LeaderView, *, write_timeout_s: float
    ) -> None:
        self._addresses = dict(nodes)
        self._leaders = leaders
        self._write_timeout_s = write_timeout_s
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._stubs: dict[str, Any] = {}  # one ShardNodeStub per node, over its channel
        self._closing: set[asyncio.Task[None]] = set()  # replaced channels, finishing their calls

    async def close(self) -> None:
        channels, self._channels, self._stubs = self._channels, {}, {}
        for channel in channels.values():
            await channel.close()
        if self._closing:
            await asyncio.gather(*self._closing, return_exceptions=True)

    def _retire(self, channel: grpc.aio.Channel) -> None:
        """Close a replaced channel without cancelling the calls still running on it (a search,
        a write, the leader poller's Status): each ends by its own deadline within the grace."""
        task = asyncio.get_running_loop().create_task(channel.close(grace=RETIRE_GRACE_S))
        self._closing.add(task)
        task.add_done_callback(self._closing.discard)

    # ───────────────────────────── ShardTransport ─────────────────────────────

    async def shard_map(self) -> ShardMap:
        return self._leaders.shard_map()

    async def write(
        self, replica_id: str, ops: Sequence[WriteOp], timeout_s: float
    ) -> list[WriteOutcome]:
        shard, node = self._target(replica_id)
        timeout_ms = max(1, int(min(self._write_timeout_s, timeout_s) * 1000))
        request = codec.encode_write_request(WriteBatch(shard, tuple(ops), timeout_ms))
        reply = await self._call(replica_id, node, "Write", request, timeout_s, write=True)
        try:
            codec.check_version(reply.version, "WriteReply")
            if reply.status == "not_leader":
                raise self._redirect(replica_id, shard, reply.leader_hint, reply.term, write=True)
            if reply.status == "not_ready":
                raise ReplicaUnreachable(replica_id, "replica not ready")
            outcomes = codec.decode_write_outcomes(reply)
        except CodecError as e:
            raise _outside_a4(replica_id, f"unreadable reply: {e}", write=True) from e
        if len(outcomes) != len(ops):
            raise _outside_a4(replica_id, "reply with another number of outcomes", write=True)
        return outcomes

    async def search(
        self, replica_id: str, req: ShardSearchRequest, timeout_s: float
    ) -> ShardSearchResult:
        shard, node = self._target(replica_id)
        request = codec.encode_search_request(req)
        reply = await self._call(replica_id, node, "Search", request, timeout_s, write=False)
        try:
            codec.check_version(reply.version, "SearchReply")
            if reply.status == "not_leader":
                raise self._redirect(replica_id, shard, reply.leader_hint, reply.term, write=False)
            return codec.decode_search_reply(reply)
        except CodecError as e:
            raise _outside_a4(replica_id, f"unreadable reply: {e}", write=False) from e

    async def get(
        self,
        replica_id: str,
        shard: int,
        collection: str,
        vid: str,
        min_seq: int,
        timeout_s: float,
        consistency: Consistency = "eventual",
    ) -> GetResult:
        _, node = self._target(replica_id)
        request = codec.encode_get_request(GetQuery(shard, collection, vid, consistency, min_seq))
        reply = await self._call(replica_id, node, "Get", request, timeout_s, write=False)
        try:
            codec.check_version(reply.version, "GetReply")
            if reply.status == "not_leader":  # A3's GetReply carries no term
                raise self._redirect(replica_id, shard, reply.leader_hint, 0, write=False)
            return codec.decode_get_reply(reply)
        except CodecError as e:
            raise _outside_a4(replica_id, f"unreadable reply: {e}", write=False) from e

    async def status(self, replica_id: str, timeout_s: float) -> ReplicaStatus:
        _, node = self._target(replica_id)
        for replica in (await self.node_status(node, timeout_s)).replicas:
            if replica.replica_id == replica_id:
                return replica
        raise ReplicaUnreachable(replica_id, "the node does not host this replica")

    # ───────────────────────────── beyond the protocol ─────────────────────────────

    async def node_status(self, node_id: str, timeout_s: float) -> NodeStatus:
        """Status of a whole storage node, every replica it hosts (one RPC; used by J-10)."""
        if node_id not in self._addresses:
            raise ReplicaUnreachable(node_id, "unknown node")
        request = codec.encode_status_request()
        reply = await self._call(node_id, node_id, "Status", request, timeout_s, write=False)
        try:
            return codec.decode_status_reply(reply)
        except CodecError as e:
            raise _outside_a4(node_id, f"unreadable reply: {e}", write=False) from e

    # ───────────────────────────── internals ─────────────────────────────

    def _target(self, replica_id: str) -> tuple[int, str]:
        try:
            shard, node = parse_replica_id(replica_id)
        except ValueError as e:
            raise ReplicaUnreachable(replica_id, str(e)) from e
        if node not in self._addresses:
            raise ReplicaUnreachable(replica_id, "unknown node")
        return shard, node

    async def _call(
        self, target: str, node: str, method: str, request: Any, timeout_s: float, *, write: bool
    ) -> Any:
        stub = self._stubs.get(node)
        if stub is None:
            channel = grpc.aio.insecure_channel(self._addresses[node], options=CHANNEL_OPTIONS)
            self._channels[node] = channel
            stub = self._stubs[node] = pb_grpc.ShardNodeStub(channel)
        rpc = getattr(stub, method)
        try:
            return await rpc(
                request, timeout=timeout_s, metadata=((codec.DESTINATION_HEADER, node),)
            )
        except grpc.aio.AioRpcError as e:  # a cancelled await propagates: grpc.aio cancels the RPC
            if e.code() == grpc.StatusCode.FAILED_PRECONDITION:
                # `node`'s address reached another node (a restarted container took its old IP),
                # which refused the call without doing anything: reconnect, resolving the name
                # again, and report the replica unreachable (never "unknown": nothing ran).
                self._stubs.pop(node, None)
                if node in self._channels:
                    self._retire(self._channels.pop(node))
                raise ReplicaUnreachable(target, e.details() or "misaddressed") from e
            raise _rpc_error(target, e, write=write) from e

    def _redirect(
        self, replica_id: str, shard: int, hint: str, term: int, *, write: bool
    ) -> TransportError:
        """not_leader: with a known leader the coordinator retries there. Without one (an
        election in progress) a write is unavailable for now (503, retryable); a `strong` read
        is NotPrimary with nothing learnt, so the shard is missing as `unserved` (A4) and the
        replica, which answered, is not suspected."""
        if hint and hint in self._addresses:
            self._leaders.observe(shard, hint, term)
            return NotPrimary(replica_id, f"the leader is {hint}")
        if write:
            return ReplicaUnreachable(replica_id, "no leader known (election in progress)")
        return NotPrimary(replica_id, "no leader known (election in progress)")
