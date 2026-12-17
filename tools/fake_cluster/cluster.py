"""Fake storage cluster of phase 2 (task J-08): the internal gRPC contract without Raft.

The equivalent of the phase 1 stub (tools/stub_server) for the native gateway. It runs storage
nodes that serve `ShardNode` and `Admin` (agreement A3) and answer like a real replica (agreement
A4, as dvs.native.replica does), but without consensus: the leader of each shard is chosen here,
and in one process every replica of a shard shares one ShardCore. Any row of table A4 can be
produced on purpose, so the gRPC transport (J-09) can be tested against all of them.

Decisions of J-08 (2026-12-13):
- Modes and leaders are controlled with this Python API: the tests run the cluster in their own
  process. Delays also go through `Admin.InjectDelay`, with the same FaultState as the real node,
  so a shard can be made slow or unavailable from outside (contract tests with -m faults).
- One node per process (`serve` with a single node, the Compose of J-13): memory is not shared,
  so only the leader of a shard has its writes. Followers then do not serve reads (`unserved`,
  or `not_leader` for `strong`), and the gateway always ends up reading from the leader.
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, get_args

import grpc

from dvs.config import Config
from dvs.core.errors import DeadlineExceeded, DVSError
from dvs.core.model import (
    CollectionSpec,
    Consistency,
    GetResult,
    LogEntry,
    ReplicaStatus,
    ShardSearchResult,
    WriteOp,
)
from dvs.core.shard_core import ShardCore
from dvs.native import codec
from dvs.native.codec import CodecError, NodeStatus, WriteOutcome
from dvs.native.node.faults import FaultsDisabled, FaultState, Op
from dvs.native.proto import internal_pb2 as pb
from dvs.native.proto import internal_pb2_grpc as pb_grpc
from dvs.native.transport import SERVER_OPTIONS

Mode = Literal[
    "ok", "down", "overloaded", "internal", "unserved", "stale", "electing", "unknown_outcome"
]
MODES: tuple[Mode, ...] = get_args(Mode)
"""What one replica (node, shard) does, and the row of table A4 it produces:

- ok: behaves normally.
- down: every RPC on that shard fails with UNAVAILABLE (process down or partitioned).
- overloaded: RESOURCE_EXHAUSTED (the replica's command queue is full).
- internal: INTERNAL, a gRPC code outside table A4 (an unexpected failure of the node).
- unserved: not ready (starting or catching up): reads `unserved`, writes `not_ready`.
- stale: lagging behind: a `read_your_writes` read with a token answers `stale`.
- electing: no leader (election in progress): writes and `strong` reads answer `not_leader`
  without a hint, and Status shows the replica as `candidate`.
- unknown_outcome: writes are applied, but the reply says `deadline_exceeded` (outcome unknown),
  as when a leader cannot confirm a proposal in time.
"""


def replica_id(shard: int, node_id: str) -> str:
    return f"s{shard}/{node_id}"  # agreement A1


@dataclass
class _Shard:
    core: ShardCore
    leader: str
    term: int = 1


class FakeCluster:
    """Storage nodes `nodes` (node_id → storage address, in configuration order).

    `serve` are the nodes this process runs (default: all of them). Shard `s` starts led by the
    node at position `s mod N`, so the leaders are spread as Raft would spread them.
    """

    def __init__(
        self,
        nodes: Mapping[str, str],
        num_shards: int,
        collections: Sequence[CollectionSpec],
        *,
        serve: Iterable[str] | None = None,
        fault_injection: bool = True,
    ) -> None:
        if not nodes or num_shards < 1:
            raise ValueError("a fake cluster needs nodes and at least one shard")
        self._addresses = dict(nodes)
        ids = list(nodes)
        self.served = tuple(ids if serve is None else serve)
        unknown = set(self.served) - set(ids)
        if unknown or not self.served:
            raise ValueError(f"cannot serve {sorted(unknown) or 'no nodes'}; nodes: {ids}")
        self.shared = set(self.served) == set(ids)  # every replica in this process: shared memory
        self._shards = [
            _Shard(ShardCore(s, collections), ids[s % len(ids)]) for s in range(num_shards)
        ]
        self._modes: dict[tuple[str, int], Mode] = {}
        self._faults = {n: FaultState(fault_injection) for n in ids}
        self._incarnations = {n: uuid.uuid4().hex for n in ids}
        self._servers: dict[str, grpc.aio.Server] = {}
        self.cancelled_calls = 0  # RPCs abandoned by their client while they waited (J-09 tests)

    # ───────────────────────────── control (Python API) ─────────────────────────────

    @property
    def node_ids(self) -> tuple[str, ...]:
        return tuple(self._addresses)

    @property
    def num_shards(self) -> int:
        return len(self._shards)

    def address(self, node_id: str) -> str:
        """Where the node listens (the real port once started, if the configured one was 0)."""
        return self._addresses[node_id]

    def leader(self, shard: int) -> str:
        return self._shards[shard].leader

    def term(self, shard: int) -> int:
        return self._shards[shard].term

    def core(self, shard: int) -> ShardCore:
        return self._shards[shard].core

    def incarnation(self, node_id: str) -> str:
        return self._incarnations[node_id]

    def faults(self, node_id: str) -> FaultState:
        """The node's fault hooks: the same state that Admin.InjectDelay changes."""
        return self._faults[node_id]

    def set_leader(self, shard: int, node_id: str) -> None:
        """A new leader for `shard`, as after an election: the term goes up and the new leader's
        no-op takes one position of the history, so write tokens jump as in Raft."""
        if node_id not in self._addresses:
            raise ValueError(f"unknown node {node_id!r}")
        state = self._shards[shard]
        if state.leader != node_id:
            state.leader = node_id
            state.term += 1
            state.core.apply_noop(state.core.applied_seq + 1)

    def set_mode(self, node_id: str, mode: Mode, shards: Iterable[int] | None = None) -> None:
        if node_id not in self._addresses or mode not in MODES:
            raise ValueError(f"unknown node {node_id!r} or mode {mode!r}")
        for shard in range(self.num_shards) if shards is None else shards:
            self._modes[(node_id, shard)] = mode

    def clear_modes(self) -> None:
        self._modes.clear()

    def mode(self, node_id: str, shard: int) -> Mode:
        return self._modes.get((node_id, shard), "ok")

    async def start(self, *, listen_all: bool = False) -> None:
        """Start every served node. `listen_all` binds 0.0.0.0 (one node per container)."""
        for node_id in self.served:
            await self.start_node(node_id, listen_all=listen_all)

    async def stop(self) -> None:
        for node_id in list(self._servers):
            await self.stop_node(node_id)

    async def start_node(self, node_id: str, *, listen_all: bool = False) -> None:
        """Start (or restart, with a new incarnation) one node on its address."""
        if node_id not in self.served or node_id in self._servers:
            raise ValueError(f"{node_id!r} is not served here or is already running")
        host, _, port = self._addresses[node_id].rpartition(":")
        server = grpc.aio.server(options=SERVER_OPTIONS)
        pb_grpc.add_ShardNodeServicer_to_server(_ShardNodeService(self, node_id), server)
        pb_grpc.add_AdminServicer_to_server(_AdminService(self._faults[node_id]), server)
        bound = server.add_insecure_port(f"{'0.0.0.0' if listen_all else host}:{port}")
        if bound == 0:
            raise OSError(f"cannot listen on {self._addresses[node_id]}")
        self._addresses[node_id] = f"{host}:{bound}"
        self._incarnations[node_id] = uuid.uuid4().hex
        await server.start()
        self._servers[node_id] = server

    async def stop_node(self, node_id: str) -> None:
        """The node's process dies: its clients see UNAVAILABLE until it starts again."""
        await self._servers.pop(node_id).stop(None)

    # ───────────────────────────── shared state ─────────────────────────────

    def _shard(self, shard: int) -> _Shard:
        return self._shards[shard]

    def _apply(self, shard: int, op: WriteOp) -> WriteOutcome:
        state = self._shards[shard]
        core = state.core
        try:
            previous = core.lookup_dedup(op)
            if previous is not None:
                return previous
            return core.apply(LogEntry(core.applied_seq + 1, state.term, op))
        except DVSError as e:  # per-op error: idempotency conflict, unknown collection...
            return e


def from_config(config: Config, *, node_id: str | None = None) -> FakeCluster:
    """The fake cluster of a phase 2 configuration: all its nodes, or only `node_id`."""
    if not config.nodes:
        raise ValueError("the configuration has no `nodes` section (phase 2)")
    return FakeCluster(
        {n.node_id: n.storage for n in config.nodes},
        config.cluster.num_shards,
        config.collection_specs,
        serve=None if node_id is None else [config.node_by_id(node_id).node_id],
        fault_injection=config.fault_injection.enabled,
    )


# ───────────────────────────── gRPC services ─────────────────────────────


async def _decode[T](context: grpc.aio.ServicerContext, decode: Callable[[Any], T], msg: Any) -> T:
    try:
        return decode(msg)
    except CodecError as e:
        await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
        raise  # abort raises; this line is never reached


class _ShardNodeService(pb_grpc.ShardNodeServicer):
    def __init__(self, cluster: FakeCluster, node_id: str) -> None:
        self._cluster = cluster
        self._node = node_id
        self._faults = cluster._faults[node_id]

    async def Write(self, request: pb.WriteRequest, context: Any) -> pb.WriteReply:
        batch = await _decode(context, codec.decode_write_request, request)
        state = await self._state(context, batch.shard)
        await self._gate(context, batch.shard, "write")
        mode = self._cluster.mode(self._node, batch.shard)
        if mode == "electing":
            return codec.encode_write_redirect("not_leader", term=state.term)  # no hint
        if mode == "unserved":
            return codec.encode_write_redirect(
                "not_ready", leader_hint=state.leader, term=state.term
            )
        if state.leader != self._node:
            return codec.encode_write_redirect(
                "not_leader", leader_hint=state.leader, term=state.term
            )
        outcomes = [self._cluster._apply(batch.shard, op) for op in batch.ops]
        if mode == "unknown_outcome":
            unknown = DeadlineExceeded("write not confirmed in time; outcome unknown")
            outcomes = [unknown] * len(outcomes)
        return codec.encode_write_reply(outcomes, term=state.term)

    async def Search(self, request: pb.SearchRequest, context: Any) -> pb.SearchReply:
        req = await _decode(context, codec.decode_search_request, request)
        state = await self._state(context, req.shard)
        await self._gate(context, req.shard, "search")
        rid = replica_id(req.shard, self._node)
        refusal, applied, hint = self._refusal(req.shard, state, req.consistency, req.min_seq)
        if refusal == "not_leader":
            return codec.encode_search_redirect(
                req.shard, rid, leader_hint=hint, term=state.term, applied_seq=applied
            )
        if refusal is not None:
            return codec.encode_search_reply(
                ShardSearchResult(refusal, req.shard, rid, applied), term=state.term
            )
        started = time.perf_counter()
        try:
            hits = state.core.search(req.collection, req.vector, req.k, req.filter)  # type: ignore[arg-type]
        except DVSError as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, e.message)
        elapsed = (time.perf_counter() - started) * 1000
        result = ShardSearchResult("ok", req.shard, rid, applied, tuple(hits), elapsed)
        return codec.encode_search_reply(result, term=state.term)

    async def Get(self, request: pb.GetRequest, context: Any) -> pb.GetReply:
        query = await _decode(context, codec.decode_get_request, request)
        state = await self._state(context, query.shard)
        await self._gate(context, query.shard, "get")
        rid = replica_id(query.shard, self._node)
        refusal, applied, hint = self._refusal(query.shard, state, query.consistency, query.min_seq)
        if refusal == "not_leader":
            return codec.encode_get_redirect(
                query.shard, rid, leader_hint=hint, applied_seq=applied
            )
        if refusal is not None:
            return codec.encode_get_reply(GetResult(refusal, query.shard, rid, applied))
        try:
            item = state.core.get(query.collection, query.id)
        except DVSError as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, e.message)
        status: Literal["ok", "not_found"] = "ok" if item is not None else "not_found"
        return codec.encode_get_reply(GetResult(status, query.shard, rid, applied, item))

    async def Status(self, request: pb.StatusRequest, context: Any) -> pb.StatusReply:
        await _decode(context, codec.decode_status_request, request)
        status = NodeStatus(
            self._node,
            os.getpid(),
            self._cluster.incarnation(self._node),
            tuple(self._replica_status(s) for s in range(self._cluster.num_shards)),
        )
        return codec.encode_status_reply(status)

    # ───────────────────────────── helpers ─────────────────────────────

    async def _state(self, context: Any, shard: int) -> _Shard:
        if not 0 <= shard < self._cluster.num_shards:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"unknown shard {shard}")
        return self._cluster._shard(shard)

    async def _gate(self, context: Any, shard: int, op: Op) -> None:
        mode = self._cluster.mode(self._node, shard)
        rid = replica_id(shard, self._node)
        if mode == "down":
            await context.abort(grpc.StatusCode.UNAVAILABLE, f"{rid} is down (fake)")
        if mode == "overloaded":
            await context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, f"{rid} queue full (fake)")
        if mode == "internal":
            await context.abort(grpc.StatusCode.INTERNAL, f"{rid} failed unexpectedly (fake)")
        delay = self._faults.delay_for(shard, op)
        if delay is not None:  # "block" waits like "async": every fake node shares one loop
            try:
                await asyncio.sleep(delay.seconds)
            except asyncio.CancelledError:  # the client cancelled: gRPC stops this handler
                self._cluster.cancelled_calls += 1
                raise

    def _refusal(
        self, shard: int, state: _Shard, consistency: Consistency, min_seq: int
    ) -> tuple[Literal["not_leader", "stale", "unserved"] | None, int, str]:
        """Why this replica does not serve a read (None: it serves it), its applied position as
        reported, and the leader hint."""
        mode = self._cluster.mode(self._node, shard)
        applied = 0 if mode == "stale" else state.core.applied_seq
        hint = "" if mode == "electing" else state.leader
        is_leader = state.leader == self._node and mode != "electing"
        if mode == "unserved":
            return "unserved", applied, hint
        if consistency == "strong" and not is_leader:
            return "not_leader", applied, hint
        if not self._cluster.shared and state.leader != self._node:
            return "unserved", applied, hint  # one node per process: a follower has no data
        if consistency == "read_your_writes" and applied < min_seq:
            return "stale", applied, hint
        return None, applied, hint

    def _replica_status(self, shard: int) -> ReplicaStatus:
        state = self._cluster._shard(shard)
        mode = self._cluster.mode(self._node, shard)
        if mode == "electing":
            role: Literal["leader", "follower", "candidate"] = "candidate"
        else:
            role = "leader" if state.leader == self._node else "follower"
        return ReplicaStatus(
            replica_id=replica_id(shard, self._node),
            shard=shard,
            role=role,
            ready=mode != "unserved",
            node_id=self._node,
            pid=os.getpid(),
            incarnation=self._cluster.incarnation(self._node),
            applied_seq=0 if mode == "stale" else state.core.applied_seq,
            commit_seq=state.core.applied_seq,
            term=state.term,
            leader_hint="" if mode == "electing" else state.leader,
            last_index=state.core.applied_seq,
        )


class _AdminService(pb_grpc.AdminServicer):
    """Agreement A3 fault hooks, with the real node's FaultState (only if fault_injection)."""

    def __init__(self, faults: FaultState) -> None:
        self._faults = faults

    async def InjectDelay(self, request: pb.DelayRequest, context: Any) -> pb.AdminReply:
        return self._run(
            request.version,
            lambda: self._faults.set_delay(request.shards, request.ops, request.ms, request.mode),
        )

    async def DropPeers(self, request: pb.DropRequest, context: Any) -> pb.AdminReply:
        # Recorded only: the fake cluster has no Raft traffic to drop.
        return self._run(request.version, lambda: self._faults.drop_peers(request.peers))

    async def ClearFaults(self, request: pb.ClearRequest, context: Any) -> pb.AdminReply:
        return self._run(request.version, self._faults.clear)

    @staticmethod
    def _run(version: int, action: Callable[[], None]) -> pb.AdminReply:
        try:
            codec.check_version(version, "admin request")
            action()
        except (ValueError, FaultsDisabled) as e:  # CodecError is a ValueError
            return pb.AdminReply(ok=False, message=str(e))
        return pb.AdminReply(ok=True, message="done")
