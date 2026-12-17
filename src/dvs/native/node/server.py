"""gRPC services of a storage node (task R-11a, agreements A3 and A4): ShardNode, Raft, Admin.

Each servicer decodes with the codec of J-03, hands the request to the replica of its shard
(`ShardReplica`) and encodes the replica's answer. The replica already decides every row of
table A4; here they only become gRPC:

| Replica                                  | gRPC                                         |
|------------------------------------------|----------------------------------------------|
| `ReplicaQueueFull`                       | RESOURCE_EXHAUSTED  (gateway: overloaded 429) |
| `ReplicaStopped`, `PeerDropped`          | UNAVAILABLE         (gateway: unreachable)    |
| no Raft reply within the deadline        | DEADLINE_EXCEEDED   (peer: a lost message)    |
| malformed request, unknown shard or peer | INVALID_ARGUMENT                              |
| `not_leader` / `not_ready`               | a reply with that `status` and `leader_hint`  |
| per-op errors, `deadline_exceeded`       | `OpOutcome.error` of that op                  |
| `FaultsDisabled` (Admin)                 | `AdminReply(ok=False)`                        |

Deadlines: every call works within the time the client gave it (`context.time_remaining()`),
minus a small margin so the answer (`unserved`, `deadline_exceeded`) still reaches the client
before its own deadline turns it into a timeout. A write also respects the leader's deadline of
the request (`WriteRequest.timeout_ms`).

The `src` of a Raft request is its `candidate_id` (votes) or `leader_id` (appends), and must be
one of this node's peers.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, NoReturn, cast

import grpc

from dvs.core.errors import DVSError
from dvs.core.model import GetResult, ReplicaStatus, Role, ShardSearchResult
from dvs.native import codec
from dvs.native.codec import CodecError, NodeStatus
from dvs.native.node.faults import FaultsDisabled, FaultState
from dvs.native.proto import internal_pb2 as pb
from dvs.native.proto import internal_pb2_grpc as pb_grpc
from dvs.native.raft.messages import AppendReply, VoteReply
from dvs.native.replica import PeerDropped, ReplicaQueueFull, ReplicaStopped, ShardReplica

log = logging.getLogger("dvs.storage")

DEFAULT_TIMEOUT_S = 5.0  # a call without a deadline (the gateway always sets one)


def status_code_for(error: BaseException) -> grpc.StatusCode | None:
    """The gRPC status of an exception a replica or the codec raises (table A4); None: a bug."""
    if isinstance(error, ReplicaQueueFull):
        return grpc.StatusCode.RESOURCE_EXHAUSTED
    if isinstance(error, ReplicaStopped | PeerDropped):
        return grpc.StatusCode.UNAVAILABLE
    if isinstance(error, TimeoutError):
        return grpc.StatusCode.DEADLINE_EXCEEDED
    if isinstance(error, CodecError | DVSError):
        return grpc.StatusCode.INVALID_ARGUMENT
    return None


def budget(remaining: float | None, default: float, cap: float | None = None) -> float:
    """Seconds this node may spend on a call: the client's remaining time minus a margin
    (10 %, at most 50 ms) for the answer to travel back, and at most `cap`."""
    left = default if remaining is None else max(0.0, remaining)
    left -= min(0.05, left * 0.1)
    return left if cap is None else min(left, cap)


class NodeServices:
    """What the servicers need from the node process."""

    def __init__(
        self,
        *,
        node_id: str,
        pid: int,
        incarnation: str,
        replicas: Mapping[int, ShardReplica],
        peers: frozenset[str],
        faults: FaultState,
        raft_timeout_s: float,
    ) -> None:
        self.node_id = node_id
        self.pid = pid
        self.incarnation = incarnation
        self.replicas = dict(replicas)
        self.peers = peers
        self.faults = faults
        self.raft_timeout_s = raft_timeout_s

    def status(self) -> NodeStatus:
        replicas = []
        for shard in sorted(self.replicas):
            st = self.replicas[shard].status()
            replicas.append(
                ReplicaStatus(
                    replica_id=st.replica_id,
                    shard=st.shard,
                    role=cast(Role, st.role),
                    ready=st.ready,
                    node_id=self.node_id,
                    pid=self.pid,
                    incarnation=self.incarnation,
                    applied_seq=st.applied_seq,
                    commit_seq=st.commit_seq,
                    term=st.term,
                    leader_hint=st.leader_hint or "",
                    last_index=st.last_index,
                    elections=st.elections,
                    queue_depth=st.queue_depth,
                )
            )
        return NodeStatus(self.node_id, self.pid, self.incarnation, tuple(replicas))


async def _abort(context: Any, code: grpc.StatusCode, details: str) -> NoReturn:
    await context.abort(code, details)
    raise AssertionError("context.abort returned")  # it always raises


async def _guard[T](context: Any, work: Callable[[], Awaitable[T]]) -> T:
    """Run `work`, turning the exceptions of table A4 into their gRPC status."""
    try:
        return await work()
    except Exception as e:
        code = status_code_for(e)
        if code is None:
            raise  # a bug: gRPC answers UNKNOWN and the traceback is logged
        await _abort(context, code, f"{type(e).__name__}: {e}")


def _destination(context: Any) -> str | None:
    """The node_id the caller addressed this call to (metadata `dvs-to`, agreement A3)."""
    for key, value in context.invocation_metadata() or ():
        if key == codec.DESTINATION_HEADER:
            return str(value)
    return None


class _Base:
    def __init__(self, node: NodeServices) -> None:
        self._node = node

    async def _check_destination(self, context: Any, *, required: bool) -> None:
        """Refuse a call meant for another node: its caller resolved that node's name to this
        node's address (a container restarted with the other's old IP). Answering would make
        the caller count this node's reply as the other's (A3, `codec.DESTINATION_HEADER`)."""
        to = _destination(context)
        if to is None:
            if required:
                await _abort(
                    context,
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"the call does not name its destination ({codec.DESTINATION_HEADER})",
                )
            return
        if to != self._node.node_id:
            await _abort(
                context,
                grpc.StatusCode.FAILED_PRECONDITION,
                f"misaddressed: the call is for {to}, this is {self._node.node_id}",
            )

    async def _replica(self, context: Any, shard: int) -> ShardReplica:
        replica = self._node.replicas.get(shard)
        if replica is None:
            await _abort(context, grpc.StatusCode.INVALID_ARGUMENT, f"unknown shard {shard}")
        return replica


class ShardNodeService(_Base, pb_grpc.ShardNodeServicer):
    """gateway → storage: writes, reads by consistency level and status (A3, A4, A7)."""

    async def Write(self, request: pb.WriteRequest, context: Any) -> pb.WriteReply:
        await self._check_destination(context, required=False)
        batch = await _guard(context, _sync(codec.decode_write_request, request))
        replica = await self._replica(context, batch.shard)
        timeout = budget(context.time_remaining(), DEFAULT_TIMEOUT_S, batch.timeout_ms / 1000)
        reply = await _guard(context, lambda: replica.write(batch.ops, timeout))
        hint = reply.leader_hint or ""
        if reply.status == "ok":
            return codec.encode_write_reply(reply.outcomes, term=reply.term)
        return codec.encode_write_redirect(reply.status, leader_hint=hint, term=reply.term)

    async def Search(self, request: pb.SearchRequest, context: Any) -> pb.SearchReply:
        await self._check_destination(context, required=False)
        req = await _guard(context, _sync(codec.decode_search_request, request))
        replica = await self._replica(context, req.shard)
        timeout = budget(context.time_remaining(), DEFAULT_TIMEOUT_S)
        read = await _guard(context, lambda: replica.search(req, req.consistency, timeout))
        if read.status == "not_leader":
            return codec.encode_search_redirect(
                replica.shard,
                read.replica_id,
                leader_hint=read.leader_hint or "",
                term=read.term,
                applied_seq=read.applied_seq,
            )
        result = read.search
        if read.status != "ok" or result is None:
            result = ShardSearchResult(
                read.status if read.status != "ok" else "unserved",
                replica.shard,
                read.replica_id,
                read.applied_seq,
            )
        return codec.encode_search_reply(result, term=read.term)

    async def Get(self, request: pb.GetRequest, context: Any) -> pb.GetReply:
        await self._check_destination(context, required=False)
        query = await _guard(context, _sync(codec.decode_get_request, request))
        replica = await self._replica(context, query.shard)
        timeout = budget(context.time_remaining(), DEFAULT_TIMEOUT_S)
        read = await _guard(
            context,
            lambda: replica.get(
                query.collection, query.id, query.consistency, query.min_seq, timeout
            ),
        )
        if read.status == "not_leader":
            return codec.encode_get_redirect(
                replica.shard,
                read.replica_id,
                leader_hint=read.leader_hint or "",
                applied_seq=read.applied_seq,
            )
        result = read.get
        if read.status != "ok" or result is None:
            status = read.status if read.status != "ok" else "unserved"
            result = GetResult(status, replica.shard, read.replica_id, read.applied_seq)
        return codec.encode_get_reply(result)

    async def Status(self, request: pb.StatusRequest, context: Any) -> pb.StatusReply:
        await self._check_destination(context, required=False)
        await _guard(context, _sync(codec.decode_status_request, request))
        return codec.encode_status_reply(self._node.status())


class RaftService(_Base, pb_grpc.RaftServicer):
    """storage ↔ storage: a peer's request to the replica of its shard. The reply is returned
    only once what it states is persisted (ShardReplica.on_raft, REQ-3.5)."""

    async def RequestVote(self, request: pb.VoteRequest, context: Any) -> pb.VoteReply:
        shard, req = await _guard(context, _sync(codec.decode_vote_request, request))
        replica = await self._from_peer(context, shard, req.candidate_id)
        timeout = budget(context.time_remaining(), self._node.raft_timeout_s)
        reply = await _guard(context, lambda: replica.on_raft(req.candidate_id, req, timeout))
        assert isinstance(reply, VoteReply)
        return codec.encode_vote_reply(reply)

    async def AppendEntries(self, request: pb.AppendRequest, context: Any) -> pb.AppendReply:
        shard, req = await _guard(context, _sync(codec.decode_append_request, request))
        replica = await self._from_peer(context, shard, req.leader_id)
        timeout = budget(context.time_remaining(), self._node.raft_timeout_s)
        reply = await _guard(context, lambda: replica.on_raft(req.leader_id, req, timeout))
        assert isinstance(reply, AppendReply)
        return codec.encode_append_reply(reply)

    async def _from_peer(self, context: Any, shard: int, src: str) -> ShardReplica:
        await self._check_destination(context, required=True)
        if src not in self._node.peers:
            await _abort(context, grpc.StatusCode.INVALID_ARGUMENT, f"{src!r} is not a peer")
        return await self._replica(context, shard)


class AdminService(_Base, pb_grpc.AdminServicer):
    """Fault hooks (agreement A9); refused unless `fault_injection.enabled` (REQ-7.3)."""

    async def InjectDelay(self, request: pb.DelayRequest, context: Any) -> pb.AdminReply:
        faults = self._node.faults
        return self._run(
            request.version,
            lambda: faults.set_delay(request.shards, request.ops, request.ms, request.mode),
            "fault.set",
            kind="delay",
            shards=list(request.shards),
            ops=list(request.ops),
            ms=request.ms,
            mode=request.mode,
        )

    async def DropPeers(self, request: pb.DropRequest, context: Any) -> pb.AdminReply:
        faults = self._node.faults
        return self._run(
            request.version,
            lambda: faults.drop_peers(request.peers),
            "fault.set",
            kind="drop_peers",
            peers=list(request.peers),
        )

    async def ClearFaults(self, request: pb.ClearRequest, context: Any) -> pb.AdminReply:
        return self._run(request.version, self._node.faults.clear, "fault.cleared")

    def _run(
        self, version: int, action: Callable[[], None], event: str, **fields: object
    ) -> pb.AdminReply:
        try:
            codec.check_version(version, "admin request")
            action()
        except (ValueError, FaultsDisabled) as e:  # CodecError is a ValueError
            return pb.AdminReply(ok=False, message=str(e))
        log.info(
            event,
            extra={
                "event": event,
                "node_id": self._node.node_id,
                "incarnation": self._node.incarnation,
                **fields,
            },
        )
        return pb.AdminReply(ok=True, message="done")


def _sync[T](decode: Callable[[Any], T], msg: Any) -> Callable[[], Awaitable[T]]:
    async def run() -> T:
        return decode(msg)

    return run


def add_services(server: grpc.aio.Server, node: NodeServices) -> None:
    pb_grpc.add_ShardNodeServicer_to_server(ShardNodeService(node), server)
    pb_grpc.add_RaftServicer_to_server(RaftService(node), server)
    pb_grpc.add_AdminServicer_to_server(AdminService(node), server)
