"""Codec between the shared model and the internal gRPC contract (task J-03, agreement A3).

In phase 1 Ray serialized our objects implicitly; here it is explicit. Both ends of every call
use this module (the gateway's gRPC transport and the storage node), so a lossless round trip
is all they need to agree. Decisions taken for J-03 (2026-12-12):

- Decoding is strict about FORM: `version` must be 1, a vector must be exactly `dim * 4` bytes,
  enums (kind, status, consistency, role, error code) must be known, and a write must carry the
  fields its kind needs. Anything else raises `CodecError`. Business rules the gateway already
  enforced (k max, filter size, finite values...) are not checked again.
- Special reply statuses (not_leader, not_ready) are interpreted by the gRPC transport (table A4),
  as RayShardTransport does in phase 1: it reads `status`, `leader_hint` and `term` itself.
  `decode_*_reply` only accept the statuses the model can represent.
- `DVSError.details` does not travel: A3's `Error` has `code` and `message` only, so an error
  that crosses gRPC arrives with `details == {}`, which is still a valid contract error.
- Node status reports `queue_depth` in `ReplicaStatus.queue_depth` (added next to A7's fields).

Vectors travel as float32 little-endian bytes and metadata as canonical JSON. Raft messages map
1:1 to `dvs.native.raft.messages`; their `src`/`dst` come from the RPC itself, not the payload.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, NoReturn, cast, get_args

import numpy as np
from google.protobuf.message import DecodeError

from dvs.core import filters
from dvs.core.errors import DVSError, InvalidArgument
from dvs.core.model import (
    Consistency,
    GetResult,
    Hit,
    Metadata,
    ReplicaStatus,
    Role,
    ShardReadStatus,
    ShardSearchRequest,
    ShardSearchResult,
    StoredVector,
    Vector,
    WriteKind,
    WriteOp,
    WriteResult,
    WriteStatus,
)
from dvs.core.validation import canonical_json
from dvs.native.persistence.api import RaftEntry
from dvs.native.proto import internal_pb2 as pb
from dvs.native.raft.messages import AppendReply, AppendRequest, VoteReply, VoteRequest

VERSION = 1
NOOP_COMMAND = b""  # the empty command a newly elected leader appends (A3)
#: gRPC metadata key with the node_id an internal call is addressed to (A3). A node refuses a
#: call addressed to another node: addresses are names resolved to IPs, and Docker gives a
#: restarted container whatever IP is free, maybe another node's old one. Without this check a
#: reply of n1 could be counted as n2's (a vote or a copy counted twice).
DESTINATION_HEADER = "dvs-to"

#: Per-op outcome of a write (same as dvs.coordinator.transport.WriteOutcome).
WriteOutcome = WriteResult | DVSError
#: Statuses of a write reply that carry no outcomes (the transport handles them, table A4).
WriteRedirect = Literal["not_leader", "not_ready"]

_WRITE_KINDS = frozenset(get_args(WriteKind))
_WRITE_STATUSES = frozenset(get_args(WriteStatus))
_CONSISTENCIES = frozenset(get_args(Consistency))
_SEARCH_STATUSES = frozenset(get_args(ShardReadStatus))
_GET_STATUSES = frozenset({"ok", "not_found", "stale", "unserved"})
_RAFT_ROLES = frozenset({"leader", "follower", "pre_candidate", "candidate"})
_NO_LIMIT = sys.maxsize


class CodecError(ValueError):
    """A message that does not respect the internal contract (A3): wrong version or form."""


@dataclass(frozen=True, slots=True, eq=False)
class WriteBatch:
    """Body of ShardNode.Write: ops of one shard and the leader's deadline to commit them."""

    shard: int
    ops: tuple[WriteOp, ...]
    timeout_ms: int


@dataclass(frozen=True, slots=True)
class GetQuery:
    """Body of ShardNode.Get."""

    shard: int
    collection: str
    id: str
    consistency: Consistency = "eventual"
    min_seq: int = 0


@dataclass(frozen=True, slots=True)
class NodeStatus:
    """Body of ShardNode.Status: one storage process and the replicas it hosts.

    Every replica carries the node's `node_id`, `pid` and `incarnation`. The phase 1 fields
    `pending` and `buffered` do not travel (they are 0 after decoding).
    """

    node_id: str
    pid: int
    incarnation: str
    replicas: tuple[ReplicaStatus, ...] = ()


# ───────────────────────────── form checks ─────────────────────────────


def check_version(version: int, what: str) -> None:
    """Raise CodecError unless `version` is the one this code speaks. The transport calls it
    before reading the `status` of a reply."""
    if version != VERSION:
        raise CodecError(f"{what}: unsupported version {version} (expected {VERSION})")


def _member(value: str, allowed: frozenset[str], what: str) -> str:
    if value not in allowed:
        raise CodecError(f"unknown {what}: {value!r}")
    return value


def _required(value: str, what: str) -> str:
    if not value:
        raise CodecError(f"missing {what}")
    return value


def _reject_constant(name: str) -> NoReturn:
    raise CodecError(f"{name} is not valid JSON")


def _loads(data: bytes, what: str) -> object:
    try:
        value: object = json.loads(data, parse_constant=_reject_constant)
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise CodecError(f"{what} is not valid JSON: {e}") from e
    return value


# ───────────────────────────── values ─────────────────────────────


def _encode_vector(vector: Vector) -> pb.Vector:
    if vector.dtype != np.float32 or vector.ndim != 1:
        raise CodecError("vectors travel as one-dimensional float32 arrays")
    return pb.Vector(dim=vector.shape[0], data=vector.astype("<f4", copy=False).tobytes())


def _decode_vector(msg: pb.Vector) -> Vector:
    if msg.dim < 1 or len(msg.data) != 4 * msg.dim:
        raise CodecError(f"vector of dim {msg.dim} needs {4 * msg.dim} bytes, got {len(msg.data)}")
    return np.frombuffer(msg.data, dtype="<f4").astype(np.float32)


def _encode_metadata(metadata: Metadata) -> bytes:
    return canonical_json(metadata).encode("utf-8")


def _decode_metadata(data: bytes) -> Metadata:
    value = _loads(data, "metadata")
    if not isinstance(value, dict):
        raise CodecError("metadata must be a JSON object")
    return value


def _encode_filter(flt: object | None) -> bytes:
    if flt is None:
        return b""
    if not isinstance(flt, filters.Filter):
        raise CodecError(f"expected a parsed filter, got {type(flt).__name__}")
    raw = filters.to_json(flt)
    return b"" if raw is None else canonical_json(raw).encode("utf-8")


def _decode_filter(data: bytes) -> filters.Filter | None:
    if not data:
        return None
    raw = _loads(data, "filter")
    if not isinstance(raw, dict):
        raise CodecError("filter must be a JSON object")
    try:  # form only: the gateway already applied the configured limits
        return filters.parse(
            raw, max_clauses=_NO_LIMIT, max_in_values=_NO_LIMIT, max_key_len=_NO_LIMIT
        )
    except InvalidArgument as e:
        raise CodecError(f"invalid filter: {e.message}") from e


# ───────────────────────────── errors ─────────────────────────────


def _error_classes() -> dict[str, type[DVSError]]:
    found: dict[str, type[DVSError]] = {}
    todo: list[type[DVSError]] = [DVSError]
    while todo:
        cls = todo.pop()
        found.setdefault(cls.code, cls)
        todo.extend(cls.__subclasses__())
    return found


def encode_error(error: DVSError) -> pb.Error:
    """`details` is dropped: A3's Error has no field for it."""
    return pb.Error(code=error.code, message=error.message)


def decode_error(msg: pb.Error) -> DVSError:
    code = _required(msg.code, "error code")
    cls = _error_classes().get(code)
    if cls is None:
        raise CodecError(f"unknown error code: {code!r}")
    return cls(msg.message)


# ───────────────────────────── writes ─────────────────────────────


def encode_write_op(op: WriteOp) -> pb.WriteOp:
    msg = pb.WriteOp(
        kind=op.kind,
        collection=op.collection,
        id=op.id,
        request_id=op.request_id,
        fingerprint=op.fingerprint,
    )
    if op.vector is not None:
        msg.vector.CopyFrom(_encode_vector(op.vector))
    if op.metadata is not None:
        msg.metadata_json = _encode_metadata(op.metadata)
    return msg


def decode_write_op(msg: pb.WriteOp) -> WriteOp:
    kind = cast(WriteKind, _member(msg.kind, _WRITE_KINDS, "write kind"))
    vector = _decode_vector(msg.vector) if msg.HasField("vector") else None
    metadata = _decode_metadata(msg.metadata_json) if msg.HasField("metadata_json") else None
    if kind in ("upsert", "insert") and (vector is None or metadata is None):
        raise CodecError(f"{kind} needs a vector and metadata")
    if kind == "update" and vector is None and metadata is None:
        raise CodecError("update needs a vector and/or metadata")
    if kind == "delete" and (vector is not None or metadata is not None):
        raise CodecError("delete carries neither vector nor metadata")
    if not msg.fingerprint:
        raise CodecError("missing fingerprint")
    return WriteOp(
        kind=kind,
        collection=_required(msg.collection, "collection"),
        id=_required(msg.id, "id"),
        request_id=_required(msg.request_id, "request_id"),
        vector=vector,
        metadata=metadata,
        fingerprint=msg.fingerprint,
    )


def encode_command(op: WriteOp) -> bytes:
    """Command of a Raft log entry: the serialized WriteOp."""
    return encode_write_op(op).SerializeToString(deterministic=True)


def decode_command(data: bytes) -> WriteOp | None:
    """The WriteOp of a Raft log entry, or None for the leader's no-op (`NOOP_COMMAND`)."""
    if data == NOOP_COMMAND:
        return None
    try:
        msg = pb.WriteOp.FromString(data)
    except DecodeError as e:
        raise CodecError(f"Raft command is not a serialized WriteOp: {e}") from e
    return decode_write_op(msg)


def encode_outcome(outcome: WriteOutcome) -> pb.OpOutcome:
    if isinstance(outcome, DVSError):
        return pb.OpOutcome(error=encode_error(outcome))
    result = pb.WriteResult(
        status=outcome.status, shard=outcome.shard, seq=outcome.seq, id=outcome.id
    )
    if outcome.created is not None:
        result.created = outcome.created
    if outcome.existed is not None:
        result.existed = outcome.existed
    return pb.OpOutcome(result=result)


def decode_outcome(msg: pb.OpOutcome) -> WriteOutcome:
    which = msg.WhichOneof("outcome")
    if which == "error":
        return decode_error(msg.error)
    if which != "result":
        raise CodecError("write outcome has neither result nor error")
    r = msg.result
    return WriteResult(
        status=cast(WriteStatus, _member(r.status, _WRITE_STATUSES, "write status")),
        shard=r.shard,
        seq=r.seq,
        id=_required(r.id, "result id"),
        created=r.created if r.HasField("created") else None,
        existed=r.existed if r.HasField("existed") else None,
    )


def encode_write_request(batch: WriteBatch) -> pb.WriteRequest:
    return pb.WriteRequest(
        version=VERSION,
        shard=batch.shard,
        ops=[encode_write_op(op) for op in batch.ops],
        timeout_ms=batch.timeout_ms,
    )


def decode_write_request(msg: pb.WriteRequest) -> WriteBatch:
    check_version(msg.version, "WriteRequest")
    if not msg.ops:
        raise CodecError("WriteRequest without ops")
    if msg.timeout_ms < 1:
        raise CodecError("WriteRequest without timeout_ms")
    return WriteBatch(msg.shard, tuple(decode_write_op(op) for op in msg.ops), msg.timeout_ms)


def encode_write_reply(outcomes: Sequence[WriteOutcome], *, term: int = 0) -> pb.WriteReply:
    """`ok` reply: one outcome per op, in the order of the request."""
    return pb.WriteReply(
        version=VERSION, status="ok", term=term, outcomes=[encode_outcome(o) for o in outcomes]
    )


def encode_write_redirect(
    status: WriteRedirect, *, leader_hint: str = "", term: int = 0
) -> pb.WriteReply:
    """Write not executed: `not_leader` (with the leader's node_id, if known) or `not_ready`."""
    _member(status, frozenset(get_args(WriteRedirect)), "write redirect status")
    return pb.WriteReply(version=VERSION, status=status, leader_hint=leader_hint, term=term)


def decode_write_outcomes(msg: pb.WriteReply) -> list[WriteOutcome]:
    """Outcomes of an `ok` reply. The transport handles the other statuses first (table A4)."""
    check_version(msg.version, "WriteReply")
    if msg.status != "ok":
        raise CodecError(f"a {msg.status!r} WriteReply has no outcomes; the transport handles it")
    return [decode_outcome(o) for o in msg.outcomes]


# ───────────────────────────── search ─────────────────────────────


def encode_search_request(req: ShardSearchRequest) -> pb.SearchRequest:
    return pb.SearchRequest(
        version=VERSION,
        query_id=req.query_id,
        shard=req.shard,
        collection=req.collection,
        vector=_encode_vector(req.vector),
        k=req.k,
        filter_json=_encode_filter(req.filter),
        consistency=req.consistency,
        min_seq=req.min_seq,
    )


def decode_search_request(msg: pb.SearchRequest) -> ShardSearchRequest:
    check_version(msg.version, "SearchRequest")
    if not msg.HasField("vector"):
        raise CodecError("SearchRequest without vector")
    if msg.k < 1:
        raise CodecError("SearchRequest without k")
    return ShardSearchRequest(
        query_id=msg.query_id,
        shard=msg.shard,
        collection=_required(msg.collection, "collection"),
        vector=_decode_vector(msg.vector),
        k=msg.k,
        filter=_decode_filter(msg.filter_json),
        min_seq=msg.min_seq,
        consistency=cast(Consistency, _member(msg.consistency, _CONSISTENCIES, "consistency")),
    )


def _encode_hit(hit: Hit) -> pb.Hit:
    return pb.Hit(
        id=hit.id, dist=hit.dist, metadata_json=_encode_metadata(hit.metadata), version=hit.version
    )


def _decode_hit(msg: pb.Hit) -> Hit:
    return Hit(
        id=_required(msg.id, "hit id"),
        dist=msg.dist,
        metadata=_decode_metadata(msg.metadata_json),
        version=msg.version,
    )


def encode_search_reply(result: ShardSearchResult, *, term: int = 0) -> pb.SearchReply:
    return pb.SearchReply(
        version=VERSION,
        status=result.status,
        shard=result.shard,
        replica_id=result.replica_id,
        applied_seq=result.applied_seq,
        hits=[_encode_hit(h) for h in result.hits],
        latency_ms=result.latency_ms,
        term=term,
    )


def encode_search_redirect(
    shard: int, replica_id: str, *, leader_hint: str = "", term: int = 0, applied_seq: int = 0
) -> pb.SearchReply:
    """A `strong` search reached a follower: `not_leader` (with the leader's node_id, if known)."""
    return pb.SearchReply(
        version=VERSION,
        status="not_leader",
        shard=shard,
        replica_id=replica_id,
        applied_seq=applied_seq,
        leader_hint=leader_hint,
        term=term,
    )


def decode_search_reply(msg: pb.SearchReply) -> ShardSearchResult:
    """Result of an ok/stale/unserved reply. The transport handles `not_leader` first (A4)."""
    check_version(msg.version, "SearchReply")
    if msg.status == "not_leader":
        raise CodecError("a not_leader SearchReply carries no result; the transport handles it")
    return ShardSearchResult(
        status=cast(ShardReadStatus, _member(msg.status, _SEARCH_STATUSES, "search status")),
        shard=msg.shard,
        replica_id=_required(msg.replica_id, "replica_id"),
        applied_seq=msg.applied_seq,
        hits=tuple(_decode_hit(h) for h in msg.hits),
        latency_ms=msg.latency_ms,
    )


# ───────────────────────────── get ─────────────────────────────


def encode_get_request(query: GetQuery) -> pb.GetRequest:
    return pb.GetRequest(
        version=VERSION,
        shard=query.shard,
        collection=query.collection,
        id=query.id,
        consistency=query.consistency,
        min_seq=query.min_seq,
    )


def decode_get_request(msg: pb.GetRequest) -> GetQuery:
    check_version(msg.version, "GetRequest")
    return GetQuery(
        shard=msg.shard,
        collection=_required(msg.collection, "collection"),
        id=_required(msg.id, "id"),
        consistency=cast(Consistency, _member(msg.consistency, _CONSISTENCIES, "consistency")),
        min_seq=msg.min_seq,
    )


def encode_get_reply(result: GetResult) -> pb.GetReply:
    msg = pb.GetReply(
        version=VERSION,
        status=result.status,
        shard=result.shard,
        replica_id=result.replica_id,
        applied_seq=result.applied_seq,
    )
    if result.item is not None:
        msg.id = result.item.id
        msg.vector.CopyFrom(_encode_vector(result.item.vector))
        msg.metadata_json = _encode_metadata(result.item.metadata)
        msg.seq = result.item.version
    return msg


def encode_get_redirect(
    shard: int, replica_id: str, *, leader_hint: str = "", applied_seq: int = 0
) -> pb.GetReply:
    """A `strong` get reached a follower: `not_leader` (with the leader's node_id, if known)."""
    return pb.GetReply(
        version=VERSION,
        status="not_leader",
        shard=shard,
        replica_id=replica_id,
        applied_seq=applied_seq,
        leader_hint=leader_hint,
    )


def decode_get_reply(msg: pb.GetReply) -> GetResult:
    """Result of an ok/not_found/stale/unserved reply. The transport handles `not_leader` (A4)."""
    check_version(msg.version, "GetReply")
    if msg.status == "not_leader":
        raise CodecError("a not_leader GetReply carries no result; the transport handles it")
    status = _member(msg.status, _GET_STATUSES, "get status")
    has_item = msg.HasField("vector")
    if (status == "ok") != has_item:
        raise CodecError(f"a {status!r} GetReply {'needs' if status == 'ok' else 'has no'} item")
    item = (
        StoredVector(
            id=_required(msg.id, "item id"),
            vector=_decode_vector(msg.vector),
            metadata=_decode_metadata(msg.metadata_json),
            version=msg.seq,
        )
        if has_item
        else None
    )
    return GetResult(
        status=cast(Literal["ok", "not_found", "stale", "unserved"], status),
        shard=msg.shard,
        replica_id=_required(msg.replica_id, "replica_id"),
        applied_seq=msg.applied_seq,
        item=item,
    )


# ───────────────────────────── status ─────────────────────────────


def encode_status_request() -> pb.StatusRequest:
    return pb.StatusRequest(version=VERSION)


def decode_status_request(msg: pb.StatusRequest) -> None:
    check_version(msg.version, "StatusRequest")


def encode_status_reply(status: NodeStatus) -> pb.StatusReply:
    replicas = []
    for r in status.replicas:
        if (r.node_id, r.pid, r.incarnation) != (status.node_id, status.pid, status.incarnation):
            raise CodecError(f"replica {r.replica_id} does not belong to this process")
        replicas.append(
            pb.ReplicaState(
                replica_id=r.replica_id,
                shard=r.shard,
                role=_member(r.role, _RAFT_ROLES, "replica role"),
                ready=r.ready,
                term=r.term,
                leader_hint=r.leader_hint,
                last_index=r.last_index,
                commit_seq=r.commit_seq,
                applied_seq=r.applied_seq,
                elections=r.elections,
                queue_depth=r.queue_depth,
            )
        )
    return pb.StatusReply(
        version=VERSION,
        node_id=status.node_id,
        pid=status.pid,
        incarnation=status.incarnation,
        replicas=replicas,
    )


def decode_status_reply(msg: pb.StatusReply) -> NodeStatus:
    check_version(msg.version, "StatusReply")
    node_id = _required(msg.node_id, "node_id")
    incarnation = _required(msg.incarnation, "incarnation")
    replicas = tuple(
        ReplicaStatus(
            replica_id=_required(r.replica_id, "replica_id"),
            shard=r.shard,
            role=cast(Role, _member(r.role, _RAFT_ROLES, "replica role")),
            ready=r.ready,
            node_id=node_id,
            pid=msg.pid,
            incarnation=incarnation,
            applied_seq=r.applied_seq,
            commit_seq=r.commit_seq,
            term=r.term,
            leader_hint=r.leader_hint,
            last_index=r.last_index,
            elections=r.elections,
            queue_depth=r.queue_depth,
        )
        for r in msg.replicas
    )
    return NodeStatus(node_id=node_id, pid=msg.pid, incarnation=incarnation, replicas=replicas)


# ───────────────────────────── Raft ─────────────────────────────


def encode_vote_request(shard: int, req: VoteRequest) -> pb.VoteRequest:
    return pb.VoteRequest(
        version=VERSION,
        shard=shard,
        term=req.term,
        candidate_id=req.candidate_id,
        last_log_index=req.last_log_index,
        last_log_term=req.last_log_term,
        pre_vote=req.pre_vote,
    )


def decode_vote_request(msg: pb.VoteRequest) -> tuple[int, VoteRequest]:
    """(shard, request): the shard selects the Raft group that must answer."""
    check_version(msg.version, "VoteRequest")
    req = VoteRequest(
        term=msg.term,
        candidate_id=_required(msg.candidate_id, "candidate_id"),
        last_log_index=msg.last_log_index,
        last_log_term=msg.last_log_term,
        pre_vote=msg.pre_vote,
    )
    return msg.shard, req


def encode_vote_reply(rep: VoteReply) -> pb.VoteReply:
    return pb.VoteReply(
        version=VERSION, term=rep.term, vote_granted=rep.vote_granted, pre_vote=rep.pre_vote
    )


def decode_vote_reply(msg: pb.VoteReply) -> VoteReply:
    check_version(msg.version, "VoteReply")
    return VoteReply(term=msg.term, vote_granted=msg.vote_granted, pre_vote=msg.pre_vote)


def encode_append_request(shard: int, req: AppendRequest) -> pb.AppendRequest:
    return pb.AppendRequest(
        version=VERSION,
        shard=shard,
        term=req.term,
        leader_id=req.leader_id,
        prev_log_index=req.prev_log_index,
        prev_log_term=req.prev_log_term,
        entries=[pb.Entry(index=e.index, term=e.term, command=e.command) for e in req.entries],
        leader_commit=req.leader_commit,
        read_ctx=req.read_ctx,
    )


def decode_append_request(msg: pb.AppendRequest) -> tuple[int, AppendRequest]:
    """(shard, request). Entries must be contiguous from prev_log_index + 1 (agreement A5)."""
    check_version(msg.version, "AppendRequest")
    entries = tuple(RaftEntry(index=e.index, term=e.term, command=e.command) for e in msg.entries)
    for offset, e in enumerate(entries, start=1):
        if e.index != msg.prev_log_index + offset or e.term < 1:
            raise CodecError(
                "AppendRequest entries must be contiguous from prev_log_index + 1, with term >= 1"
            )
    req = AppendRequest(
        term=msg.term,
        leader_id=_required(msg.leader_id, "leader_id"),
        prev_log_index=msg.prev_log_index,
        prev_log_term=msg.prev_log_term,
        entries=entries,
        leader_commit=msg.leader_commit,
        read_ctx=msg.read_ctx,
    )
    return msg.shard, req


def encode_append_reply(rep: AppendReply) -> pb.AppendReply:
    return pb.AppendReply(
        version=VERSION,
        term=rep.term,
        success=rep.success,
        match_index=rep.match_index,
        conflict_index=rep.conflict_index,
        conflict_term=rep.conflict_term,
        read_ctx=rep.read_ctx,
    )


def decode_append_reply(msg: pb.AppendReply) -> AppendReply:
    check_version(msg.version, "AppendReply")
    return AppendReply(
        term=msg.term,
        success=msg.success,
        match_index=msg.match_index,
        conflict_index=msg.conflict_index,
        conflict_term=msg.conflict_term,
        read_ctx=msg.read_ctx,
    )
