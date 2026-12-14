from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Vector(_message.Message):
    __slots__ = ("dim", "data")
    DIM_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    dim: int
    data: bytes
    def __init__(self, dim: _Optional[int] = ..., data: _Optional[bytes] = ...) -> None: ...

class WriteOp(_message.Message):
    __slots__ = ("kind", "collection", "id", "request_id", "vector", "metadata_json", "fingerprint")
    KIND_FIELD_NUMBER: _ClassVar[int]
    COLLECTION_FIELD_NUMBER: _ClassVar[int]
    ID_FIELD_NUMBER: _ClassVar[int]
    REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    VECTOR_FIELD_NUMBER: _ClassVar[int]
    METADATA_JSON_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    kind: str
    collection: str
    id: str
    request_id: str
    vector: Vector
    metadata_json: bytes
    fingerprint: bytes
    def __init__(self, kind: _Optional[str] = ..., collection: _Optional[str] = ..., id: _Optional[str] = ..., request_id: _Optional[str] = ..., vector: _Optional[_Union[Vector, _Mapping]] = ..., metadata_json: _Optional[bytes] = ..., fingerprint: _Optional[bytes] = ...) -> None: ...

class Error(_message.Message):
    __slots__ = ("code", "message")
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    code: str
    message: str
    def __init__(self, code: _Optional[str] = ..., message: _Optional[str] = ...) -> None: ...

class WriteResult(_message.Message):
    __slots__ = ("status", "shard", "seq", "id", "created", "existed")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    SHARD_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    ID_FIELD_NUMBER: _ClassVar[int]
    CREATED_FIELD_NUMBER: _ClassVar[int]
    EXISTED_FIELD_NUMBER: _ClassVar[int]
    status: str
    shard: int
    seq: int
    id: str
    created: bool
    existed: bool
    def __init__(self, status: _Optional[str] = ..., shard: _Optional[int] = ..., seq: _Optional[int] = ..., id: _Optional[str] = ..., created: bool = ..., existed: bool = ...) -> None: ...

class OpOutcome(_message.Message):
    __slots__ = ("result", "error")
    RESULT_FIELD_NUMBER: _ClassVar[int]
    ERROR_FIELD_NUMBER: _ClassVar[int]
    result: WriteResult
    error: Error
    def __init__(self, result: _Optional[_Union[WriteResult, _Mapping]] = ..., error: _Optional[_Union[Error, _Mapping]] = ...) -> None: ...

class WriteRequest(_message.Message):
    __slots__ = ("version", "shard", "ops", "timeout_ms")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    SHARD_FIELD_NUMBER: _ClassVar[int]
    OPS_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_MS_FIELD_NUMBER: _ClassVar[int]
    version: int
    shard: int
    ops: _containers.RepeatedCompositeFieldContainer[WriteOp]
    timeout_ms: int
    def __init__(self, version: _Optional[int] = ..., shard: _Optional[int] = ..., ops: _Optional[_Iterable[_Union[WriteOp, _Mapping]]] = ..., timeout_ms: _Optional[int] = ...) -> None: ...

class WriteReply(_message.Message):
    __slots__ = ("version", "status", "leader_hint", "term", "outcomes")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    LEADER_HINT_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    OUTCOMES_FIELD_NUMBER: _ClassVar[int]
    version: int
    status: str
    leader_hint: str
    term: int
    outcomes: _containers.RepeatedCompositeFieldContainer[OpOutcome]
    def __init__(self, version: _Optional[int] = ..., status: _Optional[str] = ..., leader_hint: _Optional[str] = ..., term: _Optional[int] = ..., outcomes: _Optional[_Iterable[_Union[OpOutcome, _Mapping]]] = ...) -> None: ...

class SearchRequest(_message.Message):
    __slots__ = ("version", "query_id", "shard", "collection", "vector", "k", "filter_json", "consistency", "min_seq")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    QUERY_ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_FIELD_NUMBER: _ClassVar[int]
    COLLECTION_FIELD_NUMBER: _ClassVar[int]
    VECTOR_FIELD_NUMBER: _ClassVar[int]
    K_FIELD_NUMBER: _ClassVar[int]
    FILTER_JSON_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    MIN_SEQ_FIELD_NUMBER: _ClassVar[int]
    version: int
    query_id: str
    shard: int
    collection: str
    vector: Vector
    k: int
    filter_json: bytes
    consistency: str
    min_seq: int
    def __init__(self, version: _Optional[int] = ..., query_id: _Optional[str] = ..., shard: _Optional[int] = ..., collection: _Optional[str] = ..., vector: _Optional[_Union[Vector, _Mapping]] = ..., k: _Optional[int] = ..., filter_json: _Optional[bytes] = ..., consistency: _Optional[str] = ..., min_seq: _Optional[int] = ...) -> None: ...

class Hit(_message.Message):
    __slots__ = ("id", "dist", "metadata_json", "version")
    ID_FIELD_NUMBER: _ClassVar[int]
    DIST_FIELD_NUMBER: _ClassVar[int]
    METADATA_JSON_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    id: str
    dist: float
    metadata_json: bytes
    version: int
    def __init__(self, id: _Optional[str] = ..., dist: _Optional[float] = ..., metadata_json: _Optional[bytes] = ..., version: _Optional[int] = ...) -> None: ...

class SearchReply(_message.Message):
    __slots__ = ("version", "status", "shard", "replica_id", "applied_seq", "hits", "latency_ms", "leader_hint", "term")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    SHARD_FIELD_NUMBER: _ClassVar[int]
    REPLICA_ID_FIELD_NUMBER: _ClassVar[int]
    APPLIED_SEQ_FIELD_NUMBER: _ClassVar[int]
    HITS_FIELD_NUMBER: _ClassVar[int]
    LATENCY_MS_FIELD_NUMBER: _ClassVar[int]
    LEADER_HINT_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    version: int
    status: str
    shard: int
    replica_id: str
    applied_seq: int
    hits: _containers.RepeatedCompositeFieldContainer[Hit]
    latency_ms: float
    leader_hint: str
    term: int
    def __init__(self, version: _Optional[int] = ..., status: _Optional[str] = ..., shard: _Optional[int] = ..., replica_id: _Optional[str] = ..., applied_seq: _Optional[int] = ..., hits: _Optional[_Iterable[_Union[Hit, _Mapping]]] = ..., latency_ms: _Optional[float] = ..., leader_hint: _Optional[str] = ..., term: _Optional[int] = ...) -> None: ...

class GetRequest(_message.Message):
    __slots__ = ("version", "shard", "collection", "id", "consistency", "min_seq")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    SHARD_FIELD_NUMBER: _ClassVar[int]
    COLLECTION_FIELD_NUMBER: _ClassVar[int]
    ID_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    MIN_SEQ_FIELD_NUMBER: _ClassVar[int]
    version: int
    shard: int
    collection: str
    id: str
    consistency: str
    min_seq: int
    def __init__(self, version: _Optional[int] = ..., shard: _Optional[int] = ..., collection: _Optional[str] = ..., id: _Optional[str] = ..., consistency: _Optional[str] = ..., min_seq: _Optional[int] = ...) -> None: ...

class GetReply(_message.Message):
    __slots__ = ("version", "status", "shard", "replica_id", "applied_seq", "id", "vector", "metadata_json", "seq", "leader_hint")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    SHARD_FIELD_NUMBER: _ClassVar[int]
    REPLICA_ID_FIELD_NUMBER: _ClassVar[int]
    APPLIED_SEQ_FIELD_NUMBER: _ClassVar[int]
    ID_FIELD_NUMBER: _ClassVar[int]
    VECTOR_FIELD_NUMBER: _ClassVar[int]
    METADATA_JSON_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    LEADER_HINT_FIELD_NUMBER: _ClassVar[int]
    version: int
    status: str
    shard: int
    replica_id: str
    applied_seq: int
    id: str
    vector: Vector
    metadata_json: bytes
    seq: int
    leader_hint: str
    def __init__(self, version: _Optional[int] = ..., status: _Optional[str] = ..., shard: _Optional[int] = ..., replica_id: _Optional[str] = ..., applied_seq: _Optional[int] = ..., id: _Optional[str] = ..., vector: _Optional[_Union[Vector, _Mapping]] = ..., metadata_json: _Optional[bytes] = ..., seq: _Optional[int] = ..., leader_hint: _Optional[str] = ...) -> None: ...

class StatusRequest(_message.Message):
    __slots__ = ("version",)
    VERSION_FIELD_NUMBER: _ClassVar[int]
    version: int
    def __init__(self, version: _Optional[int] = ...) -> None: ...

class ReplicaState(_message.Message):
    __slots__ = ("replica_id", "shard", "role", "ready", "term", "leader_hint", "last_index", "commit_seq", "applied_seq", "elections", "queue_depth")
    REPLICA_ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_FIELD_NUMBER: _ClassVar[int]
    ROLE_FIELD_NUMBER: _ClassVar[int]
    READY_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    LEADER_HINT_FIELD_NUMBER: _ClassVar[int]
    LAST_INDEX_FIELD_NUMBER: _ClassVar[int]
    COMMIT_SEQ_FIELD_NUMBER: _ClassVar[int]
    APPLIED_SEQ_FIELD_NUMBER: _ClassVar[int]
    ELECTIONS_FIELD_NUMBER: _ClassVar[int]
    QUEUE_DEPTH_FIELD_NUMBER: _ClassVar[int]
    replica_id: str
    shard: int
    role: str
    ready: bool
    term: int
    leader_hint: str
    last_index: int
    commit_seq: int
    applied_seq: int
    elections: int
    queue_depth: int
    def __init__(self, replica_id: _Optional[str] = ..., shard: _Optional[int] = ..., role: _Optional[str] = ..., ready: bool = ..., term: _Optional[int] = ..., leader_hint: _Optional[str] = ..., last_index: _Optional[int] = ..., commit_seq: _Optional[int] = ..., applied_seq: _Optional[int] = ..., elections: _Optional[int] = ..., queue_depth: _Optional[int] = ...) -> None: ...

class StatusReply(_message.Message):
    __slots__ = ("version", "node_id", "pid", "incarnation", "replicas")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    PID_FIELD_NUMBER: _ClassVar[int]
    INCARNATION_FIELD_NUMBER: _ClassVar[int]
    REPLICAS_FIELD_NUMBER: _ClassVar[int]
    version: int
    node_id: str
    pid: int
    incarnation: str
    replicas: _containers.RepeatedCompositeFieldContainer[ReplicaState]
    def __init__(self, version: _Optional[int] = ..., node_id: _Optional[str] = ..., pid: _Optional[int] = ..., incarnation: _Optional[str] = ..., replicas: _Optional[_Iterable[_Union[ReplicaState, _Mapping]]] = ...) -> None: ...

class Entry(_message.Message):
    __slots__ = ("index", "term", "command")
    INDEX_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    COMMAND_FIELD_NUMBER: _ClassVar[int]
    index: int
    term: int
    command: bytes
    def __init__(self, index: _Optional[int] = ..., term: _Optional[int] = ..., command: _Optional[bytes] = ...) -> None: ...

class VoteRequest(_message.Message):
    __slots__ = ("version", "shard", "term", "candidate_id", "last_log_index", "last_log_term", "pre_vote")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    SHARD_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    CANDIDATE_ID_FIELD_NUMBER: _ClassVar[int]
    LAST_LOG_INDEX_FIELD_NUMBER: _ClassVar[int]
    LAST_LOG_TERM_FIELD_NUMBER: _ClassVar[int]
    PRE_VOTE_FIELD_NUMBER: _ClassVar[int]
    version: int
    shard: int
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int
    pre_vote: bool
    def __init__(self, version: _Optional[int] = ..., shard: _Optional[int] = ..., term: _Optional[int] = ..., candidate_id: _Optional[str] = ..., last_log_index: _Optional[int] = ..., last_log_term: _Optional[int] = ..., pre_vote: bool = ...) -> None: ...

class VoteReply(_message.Message):
    __slots__ = ("version", "term", "vote_granted", "pre_vote")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    VOTE_GRANTED_FIELD_NUMBER: _ClassVar[int]
    PRE_VOTE_FIELD_NUMBER: _ClassVar[int]
    version: int
    term: int
    vote_granted: bool
    pre_vote: bool
    def __init__(self, version: _Optional[int] = ..., term: _Optional[int] = ..., vote_granted: bool = ..., pre_vote: bool = ...) -> None: ...

class AppendRequest(_message.Message):
    __slots__ = ("version", "shard", "term", "leader_id", "prev_log_index", "prev_log_term", "entries", "leader_commit", "read_ctx")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    SHARD_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    LEADER_ID_FIELD_NUMBER: _ClassVar[int]
    PREV_LOG_INDEX_FIELD_NUMBER: _ClassVar[int]
    PREV_LOG_TERM_FIELD_NUMBER: _ClassVar[int]
    ENTRIES_FIELD_NUMBER: _ClassVar[int]
    LEADER_COMMIT_FIELD_NUMBER: _ClassVar[int]
    READ_CTX_FIELD_NUMBER: _ClassVar[int]
    version: int
    shard: int
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: _containers.RepeatedCompositeFieldContainer[Entry]
    leader_commit: int
    read_ctx: int
    def __init__(self, version: _Optional[int] = ..., shard: _Optional[int] = ..., term: _Optional[int] = ..., leader_id: _Optional[str] = ..., prev_log_index: _Optional[int] = ..., prev_log_term: _Optional[int] = ..., entries: _Optional[_Iterable[_Union[Entry, _Mapping]]] = ..., leader_commit: _Optional[int] = ..., read_ctx: _Optional[int] = ...) -> None: ...

class AppendReply(_message.Message):
    __slots__ = ("version", "term", "success", "match_index", "conflict_index", "conflict_term", "read_ctx")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    SUCCESS_FIELD_NUMBER: _ClassVar[int]
    MATCH_INDEX_FIELD_NUMBER: _ClassVar[int]
    CONFLICT_INDEX_FIELD_NUMBER: _ClassVar[int]
    CONFLICT_TERM_FIELD_NUMBER: _ClassVar[int]
    READ_CTX_FIELD_NUMBER: _ClassVar[int]
    version: int
    term: int
    success: bool
    match_index: int
    conflict_index: int
    conflict_term: int
    read_ctx: int
    def __init__(self, version: _Optional[int] = ..., term: _Optional[int] = ..., success: bool = ..., match_index: _Optional[int] = ..., conflict_index: _Optional[int] = ..., conflict_term: _Optional[int] = ..., read_ctx: _Optional[int] = ...) -> None: ...

class DelayRequest(_message.Message):
    __slots__ = ("version", "shards", "ops", "ms", "mode")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    SHARDS_FIELD_NUMBER: _ClassVar[int]
    OPS_FIELD_NUMBER: _ClassVar[int]
    MS_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    version: int
    shards: _containers.RepeatedScalarFieldContainer[int]
    ops: _containers.RepeatedScalarFieldContainer[str]
    ms: int
    mode: str
    def __init__(self, version: _Optional[int] = ..., shards: _Optional[_Iterable[int]] = ..., ops: _Optional[_Iterable[str]] = ..., ms: _Optional[int] = ..., mode: _Optional[str] = ...) -> None: ...

class DropRequest(_message.Message):
    __slots__ = ("version", "peers")
    VERSION_FIELD_NUMBER: _ClassVar[int]
    PEERS_FIELD_NUMBER: _ClassVar[int]
    version: int
    peers: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, version: _Optional[int] = ..., peers: _Optional[_Iterable[str]] = ...) -> None: ...

class ClearRequest(_message.Message):
    __slots__ = ("version",)
    VERSION_FIELD_NUMBER: _ClassVar[int]
    version: int
    def __init__(self, version: _Optional[int] = ...) -> None: ...

class AdminReply(_message.Message):
    __slots__ = ("ok", "message")
    OK_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ok: bool
    message: str
    def __init__(self, ok: bool = ..., message: _Optional[str] = ...) -> None: ...
