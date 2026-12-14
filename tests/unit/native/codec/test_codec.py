"""J-03: codec between the shared model and the gRPC contract (agreement A3).

Round trips go through the bytes that actually travel (`SerializeToString` / `FromString`).
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pytest
from hypothesis import given
from hypothesis import strategies as st
from hypothesis.extra import numpy as hnp

from dvs.core import errors, filters
from dvs.core.errors import DVSError
from dvs.core.model import (
    GetResult,
    Hit,
    Metadata,
    ReplicaStatus,
    ShardSearchRequest,
    ShardSearchResult,
    StoredVector,
    Vector,
    WriteOp,
    WriteResult,
)
from dvs.native import codec
from dvs.native.codec import CodecError, GetQuery, NodeStatus, WriteBatch
from dvs.native.persistence.api import RaftEntry
from dvs.native.proto import internal_pb2 as pb
from dvs.native.raft.messages import AppendReply, AppendRequest, VoteReply, VoteRequest


def wire(msg: Any) -> Any:
    """The message as the other end sees it: serialized and parsed again."""
    return type(msg).FromString(msg.SerializeToString())


def same_vector(a: Vector | None, b: Vector | None) -> bool:
    if a is None or b is None:
        return a is b
    return a.dtype == b.dtype == np.float32 and a.tobytes() == b.tobytes()


def same_op(a: WriteOp, b: WriteOp) -> bool:
    fields_a = (a.kind, a.collection, a.id, a.request_id, a.metadata, a.fingerprint)
    fields_b = (b.kind, b.collection, b.id, b.request_id, b.metadata, b.fingerprint)
    return fields_a == fields_b and same_vector(a.vector, b.vector)


# ───────────────────────────── strategies ─────────────────────────────

U32 = st.integers(0, 2**32 - 1)
U64 = st.integers(0, 2**64 - 1)
names = st.text(min_size=1, max_size=10)
finite = st.floats(allow_nan=False, allow_infinity=False)
consistencies = st.sampled_from(["eventual", "read_your_writes", "strong"])

# Any float32, NaN with payloads, infinities, -0.0 and subnormals included.
vectors = st.integers(1, 16).flatmap(lambda n: hnp.arrays(np.float32, n))
scalars = st.one_of(st.booleans(), st.integers(-(2**53), 2**53), finite, st.text(max_size=8))
metadatas = st.dictionaries(
    st.text(min_size=1, max_size=8), st.one_of(scalars, st.lists(scalars, max_size=4)), max_size=5
)


@st.composite
def write_ops(draw: st.DrawFn) -> WriteOp:
    kind = draw(st.sampled_from(["upsert", "insert", "update", "delete"]))
    vector: Vector | None = None
    metadata: Metadata | None = None
    if kind in ("upsert", "insert"):
        vector, metadata = draw(vectors), draw(metadatas)
    elif kind == "update":
        vector = draw(st.none() | vectors)
        metadata = draw(metadatas if vector is None else st.none() | metadatas)
    return WriteOp(
        kind=kind,
        collection=draw(names),
        id=draw(names),
        request_id=draw(names),
        vector=vector,
        metadata=metadata,
        fingerprint=draw(st.binary(min_size=1, max_size=16)),
    )


filter_scalars = st.one_of(st.booleans(), st.integers(-(10**6), 10**6), finite, st.text(max_size=6))
filter_clauses = st.one_of(
    filter_scalars,
    st.fixed_dictionaries({"$in": st.lists(filter_scalars, min_size=1, max_size=5)}),
    st.dictionaries(
        st.sampled_from(["$gt", "$gte", "$lt", "$lte"]),
        st.one_of(st.integers(-1000, 1000), finite),
        min_size=1,
    ),
)
parsed_filters = st.dictionaries(
    st.text(min_size=1, max_size=8).filter(lambda s: not s.startswith("$")),
    filter_clauses,
    min_size=1,
    max_size=5,
).map(filters.parse)

search_requests = st.builds(
    ShardSearchRequest,
    query_id=st.text(max_size=8),
    shard=U32,
    collection=names,
    vector=vectors,
    k=st.integers(1, 2**32 - 1),
    filter=st.none() | parsed_filters,
    min_seq=U64,
    consistency=consistencies,
)
hits = st.builds(Hit, id=names, dist=st.floats(allow_nan=False), metadata=metadatas, version=U64)
search_results = st.builds(
    ShardSearchResult,
    status=st.sampled_from(["ok", "stale", "unserved"]),
    shard=U32,
    replica_id=names,
    applied_seq=U64,
    hits=st.lists(hits, max_size=4).map(tuple),
    latency_ms=finite,
)
write_results = st.builds(
    WriteResult,
    status=st.sampled_from(["ok", "already_exists", "not_found", "idempotency_conflict"]),
    shard=U32,
    seq=U64,
    id=names,
    created=st.none() | st.booleans(),
    existed=st.none() | st.booleans(),
)
ERROR_TYPES = [
    DVSError,
    errors.InvalidArgument,
    errors.Unauthenticated,
    errors.PermissionDenied,
    errors.NotFound,
    errors.AlreadyExists,
    errors.IdempotencyConflict,
    errors.Overloaded,
    errors.Unavailable,
    errors.DeadlineExceeded,
]
dvs_errors = st.builds(lambda cls, msg: cls(msg), st.sampled_from(ERROR_TYPES), names)
get_queries = st.builds(
    GetQuery, shard=U32, collection=names, id=names, consistency=consistencies, min_seq=U64
)


@st.composite
def get_results(draw: st.DrawFn) -> GetResult:
    status = draw(st.sampled_from(["ok", "not_found", "stale", "unserved"]))
    item = None
    if status == "ok":
        item = StoredVector(draw(names), draw(vectors), draw(metadatas), draw(U64))
    return GetResult(status, draw(U32), draw(names), draw(U64), item)


@st.composite
def node_statuses(draw: st.DrawFn) -> NodeStatus:
    node_id, pid, incarnation = draw(names), draw(U32), draw(names)
    replica = st.builds(
        ReplicaStatus,
        replica_id=names,
        shard=U32,
        role=st.sampled_from(["leader", "follower", "pre_candidate", "candidate"]),
        ready=st.booleans(),
        node_id=st.just(node_id),
        pid=st.just(pid),
        incarnation=st.just(incarnation),
        applied_seq=U64,
        commit_seq=U64,
        term=U64,
        leader_hint=st.text(max_size=4),
        last_index=U64,
        elections=U64,
        queue_depth=U32,
    )
    return NodeStatus(node_id, pid, incarnation, tuple(draw(st.lists(replica, max_size=4))))


vote_requests = st.builds(
    VoteRequest,
    term=U64,
    candidate_id=names,
    last_log_index=U64,
    last_log_term=U64,
    pre_vote=st.booleans(),
)
vote_replies = st.builds(VoteReply, term=U64, vote_granted=st.booleans(), pre_vote=st.booleans())
append_replies = st.builds(
    AppendReply,
    term=U64,
    success=st.booleans(),
    match_index=U64,
    conflict_index=U64,
    conflict_term=U64,
    read_ctx=U64,
)


@st.composite
def append_requests(draw: st.DrawFn) -> AppendRequest:
    prev = draw(st.integers(0, 2**63))
    terms = draw(st.lists(st.integers(1, 2**63), max_size=4))
    entries = tuple(
        RaftEntry(index=prev + i, term=t, command=draw(st.binary(max_size=16)))
        for i, t in enumerate(terms, start=1)
    )
    return AppendRequest(
        term=draw(U64),
        leader_id=draw(names),
        prev_log_index=prev,
        prev_log_term=draw(U64),
        entries=entries,
        leader_commit=draw(U64),
        read_ctx=draw(U64),
    )


# ───────────────────────────── round trips ─────────────────────────────


@given(write_ops())
def test_write_op_round_trip(op: WriteOp) -> None:
    assert same_op(codec.decode_write_op(wire(codec.encode_write_op(op))), op)


@given(write_ops())
def test_raft_command_is_the_serialized_write_op(op: WriteOp) -> None:
    data = codec.encode_command(op)
    assert data != codec.NOOP_COMMAND
    back = codec.decode_command(data)
    assert back is not None and same_op(back, op)


def test_empty_command_is_the_leader_noop() -> None:
    assert codec.decode_command(codec.NOOP_COMMAND) is None


def test_vectors_travel_bit_for_bit() -> None:
    nan_with_payload = np.frombuffer(b"\x01\x00\xc0\x7f", dtype="<f4")
    edge = np.array([-0.0, np.inf, -np.inf, 1e-45, np.finfo(np.float32).max], dtype=np.float32)
    vector = np.concatenate([nan_with_payload, edge]).astype(np.float32)
    op = WriteOp("upsert", "c", "a", "r", vector, {}, b"f")
    back = codec.decode_command(codec.encode_command(op))
    assert back is not None and same_vector(back.vector, vector)


@given(U32, st.lists(write_ops(), min_size=1, max_size=3), st.integers(1, 2**32 - 1))
def test_write_request_round_trip(shard: int, ops: list[WriteOp], timeout_ms: int) -> None:
    sent = WriteBatch(shard, tuple(ops), timeout_ms)
    got = codec.decode_write_request(wire(codec.encode_write_request(sent)))
    assert (got.shard, got.timeout_ms) == (shard, timeout_ms)
    assert all(same_op(a, b) for a, b in zip(got.ops, ops, strict=True))


@given(st.lists(st.one_of(write_results, dvs_errors), max_size=4), U64)
def test_write_reply_round_trip(outcomes: list[WriteResult | DVSError], term: int) -> None:
    reply = wire(codec.encode_write_reply(outcomes, term=term))
    assert (reply.status, reply.term) == ("ok", term)
    for got, sent in zip(codec.decode_write_outcomes(reply), outcomes, strict=True):
        if isinstance(sent, DVSError):
            assert type(got) is type(sent) and got.message == sent.message
        else:
            assert got == sent


def test_error_details_do_not_travel() -> None:
    sent = errors.NotFound("unknown collection", collection="x")
    got = codec.decode_error(wire(codec.encode_error(sent)))
    assert type(got) is errors.NotFound and got.message == sent.message and got.details == {}


@given(search_requests)
def test_search_request_round_trip(req: ShardSearchRequest) -> None:
    got = codec.decode_search_request(wire(codec.encode_search_request(req)))
    fields = ("query_id", "shard", "collection", "k", "filter", "min_seq", "consistency")
    assert all(getattr(got, f) == getattr(req, f) for f in fields)
    assert same_vector(got.vector, req.vector)


@given(search_results, U64)
def test_search_reply_round_trip(result: ShardSearchResult, term: int) -> None:
    reply = wire(codec.encode_search_reply(result, term=term))
    assert reply.term == term
    assert codec.decode_search_reply(reply) == result


@given(get_queries)
def test_get_request_round_trip(query: GetQuery) -> None:
    assert codec.decode_get_request(wire(codec.encode_get_request(query))) == query


@given(get_results())
def test_get_reply_round_trip(result: GetResult) -> None:
    got = codec.decode_get_reply(wire(codec.encode_get_reply(result)))
    assert (got.status, got.shard, got.replica_id, got.applied_seq) == (
        result.status,
        result.shard,
        result.replica_id,
        result.applied_seq,
    )
    if result.item is None:
        assert got.item is None
    else:
        assert got.item is not None
        assert (got.item.id, got.item.metadata, got.item.version) == (
            result.item.id,
            result.item.metadata,
            result.item.version,
        )
        assert same_vector(got.item.vector, result.item.vector)


@given(node_statuses())
def test_status_reply_round_trip_keeps_queue_depth(status: NodeStatus) -> None:
    assert codec.decode_status_reply(wire(codec.encode_status_reply(status))) == status


def test_status_request_carries_the_version() -> None:
    codec.decode_status_request(wire(codec.encode_status_request()))


@given(U32, vote_requests)
def test_vote_request_round_trip(shard: int, req: VoteRequest) -> None:
    assert codec.decode_vote_request(wire(codec.encode_vote_request(shard, req))) == (shard, req)


@given(vote_replies)
def test_vote_reply_round_trip(rep: VoteReply) -> None:
    assert codec.decode_vote_reply(wire(codec.encode_vote_reply(rep))) == rep


@given(U32, append_requests())
def test_append_request_round_trip(shard: int, req: AppendRequest) -> None:
    got = codec.decode_append_request(wire(codec.encode_append_request(shard, req)))
    assert got == (shard, req)


@given(append_replies)
def test_append_reply_round_trip(rep: AppendReply) -> None:
    assert codec.decode_append_reply(wire(codec.encode_append_reply(rep))) == rep


@given(parsed_filters)
def test_filter_to_json_is_the_inverse_of_parse(flt: filters.Filter) -> None:
    assert filters.parse(filters.to_json(flt)) == flt


# ───────────────────────────── strict form (decision 1) ─────────────────────────────


@pytest.mark.parametrize(
    ("decode", "empty"),
    [
        (codec.decode_write_request, pb.WriteRequest()),
        (codec.decode_search_request, pb.SearchRequest()),
        (codec.decode_get_request, pb.GetRequest()),
        (codec.decode_status_request, pb.StatusRequest()),
        (codec.decode_vote_request, pb.VoteRequest()),
        (codec.decode_append_request, pb.AppendRequest()),
        (codec.decode_write_outcomes, pb.WriteReply()),
        (codec.decode_search_reply, pb.SearchReply()),
        (codec.decode_get_reply, pb.GetReply()),
        (codec.decode_status_reply, pb.StatusReply()),
        (codec.decode_vote_reply, pb.VoteReply()),
        (codec.decode_append_reply, pb.AppendReply()),
    ],
)
def test_a_message_without_version_1_is_rejected(decode: Any, empty: Any) -> None:
    with pytest.raises(CodecError, match="version"):
        decode(empty)


def test_a_newer_version_is_rejected() -> None:
    msg = codec.encode_get_request(GetQuery(0, "demo", "a"))
    msg.version = 2
    with pytest.raises(CodecError, match="version 2"):
        codec.decode_get_request(msg)


def _upsert_msg() -> pb.WriteOp:
    vector = np.ones(3, dtype=np.float32)
    return codec.encode_write_op(WriteOp("upsert", "demo", "a", "r1", vector, {"cat": "c1"}, b"f"))


@pytest.mark.parametrize(
    ("change", "error"),
    [
        (lambda m: setattr(m.vector, "dim", 4), "needs 16 bytes"),
        (lambda m: setattr(m, "kind", "merge"), "unknown write kind"),
        (lambda m: m.ClearField("vector"), "needs a vector"),
        (lambda m: setattr(m, "metadata_json", b"[1, 2]"), "JSON object"),
        (lambda m: setattr(m, "metadata_json", b'{"x": NaN}'), "NaN"),
        (lambda m: setattr(m, "fingerprint", b""), "fingerprint"),
        (lambda m: setattr(m, "request_id", ""), "request_id"),
    ],
)
def test_a_malformed_write_op_is_rejected(change: Any, error: str) -> None:
    msg = _upsert_msg()
    change(msg)
    with pytest.raises(CodecError, match=error):
        codec.decode_write_op(msg)


def test_a_delete_with_payload_is_rejected() -> None:
    msg = codec.encode_write_op(WriteOp("delete", "demo", "a", "r1", None, None, b"f"))
    msg.metadata_json = b"{}"
    with pytest.raises(CodecError, match="delete"):
        codec.decode_write_op(msg)


def test_garbage_is_not_a_raft_command() -> None:
    with pytest.raises(CodecError):
        codec.decode_command(b"\xff\xff\xff")


def test_only_one_dimensional_float32_vectors_are_encoded() -> None:
    op = WriteOp("upsert", "demo", "a", "r1", np.ones(3, dtype=np.float64), {}, b"f")  # type: ignore[arg-type]
    with pytest.raises(CodecError, match="float32"):
        codec.encode_write_op(op)


def test_unknown_enums_are_rejected() -> None:
    search = codec.encode_search_request(
        ShardSearchRequest("q", 0, "demo", np.ones(2, dtype=np.float32), 3)
    )
    search.consistency = "linearizable"
    with pytest.raises(CodecError, match="consistency"):
        codec.decode_search_request(search)
    with pytest.raises(CodecError, match="error code"):
        codec.decode_error(pb.Error(code="teapot", message="x"))
    status = pb.StatusReply(version=1, node_id="n1", pid=1, incarnation="i")
    status.replicas.add(replica_id="s0/n1", role="primary")  # phase 1 role from a phase 2 node
    with pytest.raises(CodecError, match="role"):
        codec.decode_status_reply(status)


def test_node_checks_the_filter_form_but_not_the_gateway_limits() -> None:
    wide = filters.parse({f"f{i}": i for i in range(20)}, max_clauses=100)  # default max is 16
    req = ShardSearchRequest("q", 0, "demo", np.ones(2, dtype=np.float32), 3, filter=wide)
    msg = wire(codec.encode_search_request(req))
    assert codec.decode_search_request(msg).filter == wide
    msg.filter_json = b'{"f": {"$near": 1}}'
    with pytest.raises(CodecError, match="invalid filter"):
        codec.decode_search_request(msg)


def test_append_entries_must_follow_prev_log_index() -> None:
    req = AppendRequest(3, "n1", 5, 2, (RaftEntry(7, 3, b"x"),), 5)  # 7 skips index 6
    with pytest.raises(CodecError, match="contiguous"):
        codec.decode_append_request(wire(codec.encode_append_request(0, req)))


def test_an_ok_get_reply_must_carry_the_item() -> None:
    msg = pb.GetReply(version=1, status="ok", shard=0, replica_id="s0/n1")
    with pytest.raises(CodecError, match="needs item"):
        codec.decode_get_reply(msg)


def test_a_replica_of_another_process_is_not_encoded() -> None:
    other = ReplicaStatus("s0/n2", 0, "follower", True, "n2", 9, "j", 0, 0)
    with pytest.raises(CodecError, match="does not belong"):
        codec.encode_status_reply(NodeStatus("n1", 1, "i", (other,)))


# ───────────────────────────── statuses left to the transport (decision 2) ──────────────


def test_redirects_are_built_here_and_interpreted_by_the_transport() -> None:
    write = wire(codec.encode_write_redirect("not_leader", leader_hint="n2", term=7))
    assert (write.status, write.leader_hint, write.term) == ("not_leader", "n2", 7)
    with pytest.raises(CodecError, match="transport"):
        codec.decode_write_outcomes(write)
    search = wire(codec.encode_search_redirect(3, "s3/n1", leader_hint="n2", term=7))
    assert (search.status, search.leader_hint, search.term) == ("not_leader", "n2", 7)
    with pytest.raises(CodecError, match="transport"):
        codec.decode_search_reply(search)
    get = wire(codec.encode_get_redirect(3, "s3/n1", leader_hint="n2"))
    with pytest.raises(CodecError, match="transport"):
        codec.decode_get_reply(get)
    with pytest.raises(CodecError, match="redirect status"):
        codec.encode_write_redirect("stale")  # type: ignore[arg-type]
