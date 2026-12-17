"""The storage process of one node (task R-11b, agreements A1, A2 and A6; spec 004 HU-3, HU-4).

It hosts one `ShardReplica` per shard of the configuration, all in one asyncio loop:

    config (A2) + node_id ─► S × ShardReplica(FileLogStore(<data_dir>/s{shard}))
                              ▲ ticks (monotonic)        │ Raft requests
    gRPC server :7000 ────────┘ ShardNode/Raft/Admin     └► GrpcPeerBus ─► peers

- Identity: `node_id` must be a member of the configuration; `incarnation` is a new UUID per
  start, so logs and Status tell a restarted process from the old one (D06).
- Storage: `<data_dir>/s{shard}/raft.log` and `hardstate.json` (A1), one FileLogStore per
  replica. A corrupt log (`CorruptLogError`) stops the start-up: the replica never comes back
  empty, because an empty replica would vote (see persistence/file_store.py).
- Ticks: one `tick()` to every replica each `raft.tick_ms`, scheduled on the monotonic clock
  without accumulating drift. Ticks missed while the loop was busy are dropped, not burst: a
  missed tick only delays a timeout, the safe direction.
- Fatal errors (C4-1): a disk or fsync error, or an unreadable committed entry, stops the whole
  process at once with exit code 70 (`os._exit`: nothing else is answered). For the rest of the
  system it is a crash, and on restart only what was really persisted comes back.
- `stop()` (SIGTERM, REQ-4.7): stop ticking, stop the replicas (what is pending is answered as
  unknown / unavailable), let the server finish the calls in flight, close the channels.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import random
import time
import uuid
from collections.abc import Callable
from pathlib import Path

import grpc

from dvs.config import Config
from dvs.core.model import WriteOp
from dvs.native import codec
from dvs.native.codec import CodecError, NodeStatus
from dvs.native.node.faults import FaultState
from dvs.native.node.grpc_bus import GrpcPeerBus
from dvs.native.node.server import NodeServices, add_services
from dvs.native.persistence.file_store import FileLogStore
from dvs.native.raft.config import RaftConfig
from dvs.native.replica import ShardReplica
from dvs.native.transport import SERVER_OPTIONS

log = logging.getLogger("dvs.storage")

EXIT_FATAL = 70  # C4-1: disk / fsync error or corrupt committed entry while running
SHUTDOWN_GRACE_S = 1.0


def decode_command(data: bytes) -> WriteOp:
    """The replica never decodes the leader's no-op (b""), so a None here is corruption."""
    op = codec.decode_command(data)
    if op is None:
        raise CodecError("the leader's no-op has no WriteOp")
    return op


def listen_address(storage: str) -> str:
    """Where to bind the configured storage address: as is on loopback (local runs), on every
    interface otherwise (a container: peers use its name, the probe uses localhost, A6)."""
    host, _, port = storage.rpartition(":")
    if host in ("localhost", "::1", "[::1]") or host.startswith("127."):
        return storage
    return f"0.0.0.0:{port}"


class NodeProcess:
    def __init__(
        self,
        config: Config,
        node_id: str,
        *,
        data_dir: str | os.PathLike[str] | None = None,
        exit_fn: Callable[[int], None] = os._exit,
    ) -> None:
        if not config.nodes:
            raise ValueError("the configuration has no `nodes` section (phase 2)")
        self.config = config
        self.node = config.node_by_id(node_id)  # ValueError for an unknown node_id (REQ-4.6)
        self.node_id = node_id
        self.peers = {n.node_id: n.storage for n in config.nodes if n.node_id != node_id}
        self.data_dir = Path(data_dir if data_dir is not None else config.storage.data_dir)
        self.incarnation = uuid.uuid4().hex
        self.pid = os.getpid()
        self.faults = FaultState(config.fault_injection.enabled)
        self.bus = GrpcPeerBus(self.peers, rpc_timeout_s=config.raft.rpc_timeout_ms / 1000)
        self.replicas: dict[int, ShardReplica] = {}
        self.port: int | None = None  # bound port, once started
        self._exit = exit_fn
        self._server: grpc.aio.Server | None = None
        self._ticker: asyncio.Task[None] | None = None
        self._services: NodeServices | None = None

    # ───────────────────────────── lifecycle ─────────────────────────────

    async def start(self) -> None:
        """Load every replica from disk, then serve and tick. Raises CorruptLogError (and stops
        what it had started) if a replica's log cannot be trusted."""
        started = time.monotonic()
        try:
            for shard in range(self.config.cluster.num_shards):
                replica = self._make_replica(shard)
                self.replicas[shard] = replica
                await replica.start()
                self.bus.register(replica)
            self._services = NodeServices(
                node_id=self.node_id,
                pid=self.pid,
                incarnation=self.incarnation,
                replicas=self.replicas,
                peers=frozenset(self.peers),
                faults=self.faults,
                raft_timeout_s=self.config.raft.rpc_timeout_ms / 1000,
            )
            server = grpc.aio.server(options=SERVER_OPTIONS)
            add_services(server, self._services)
            self.port = server.add_insecure_port(listen_address(self.node.storage))
            if self.port == 0:
                raise OSError(f"cannot listen on {self.node.storage}")
            await server.start()
            self._server = server
        except BaseException:
            await self.stop()
            raise
        self._ticker = asyncio.get_running_loop().create_task(self._tick(), name="ticker")
        recovered = sum(r.raft.log.last_index for r in self.replicas.values() if r.raft)
        log.info(
            "storage process started",
            extra={
                "event": "storage.started",  # agreement A8
                "node_id": self.node_id,
                "incarnation": self.incarnation,
                "shards": len(self.replicas),
                "recovered_entries": recovered,
                "recovery_ms": round((time.monotonic() - started) * 1000, 1),
                "address": self.node.storage,
                "fault_injection": self.faults.enabled,
            },
        )

    async def stop(self) -> None:
        if self._ticker is not None:
            self._ticker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._ticker
            self._ticker = None
        for replica in self.replicas.values():
            await replica.stop()
        if self._server is not None:
            await self._server.stop(SHUTDOWN_GRACE_S)
            self._server = None
        await self.bus.close()
        log.info(
            "storage process stopped",
            extra={
                "event": "storage.stopped",
                "node_id": self.node_id,
                "incarnation": self.incarnation,
            },
        )

    def status(self) -> NodeStatus:
        if self._services is None:
            raise RuntimeError("not started")
        return self._services.status()

    # ───────────────────────────── internals ─────────────────────────────

    def _make_replica(self, shard: int) -> ShardReplica:
        cfg = self.config
        heartbeat, election = cfg.raft.raft_ticks()
        return ShardReplica(
            shard=shard,
            num_shards=cfg.cluster.num_shards,
            raft=RaftConfig(
                node_id=self.node_id,
                peers=tuple(self.peers),
                heartbeat_ticks=heartbeat,
                election_ticks=election,
                max_entries_per_append=cfg.raft.max_entries_per_append,
                max_uncommitted=cfg.raft.max_uncommitted,
                pre_vote=cfg.raft.pre_vote,
                check_quorum=cfg.raft.check_quorum,
            ),
            store=FileLogStore(self.data_dir / f"s{shard}", fsync=cfg.storage.fsync),
            collections=cfg.collection_specs,
            bus=self.bus,
            encode=codec.encode_command,
            decode=decode_command,
            rng=random.Random(),  # only election timeouts: never decides safety
            on_fatal=self._fatal,
            faults=self.faults,
            write_timeout_s=cfg.timeouts_ms.write / 1000,
            queue_size=cfg.node.command_queue,
            incarnation=self.incarnation,
        )

    async def _tick(self) -> None:
        loop = asyncio.get_running_loop()
        period = self.config.raft.tick_ms / 1000
        due = loop.time() + period
        while True:
            await asyncio.sleep(max(0.0, due - loop.time()))
            for replica in self.replicas.values():
                replica.tick()
            due += period
            now = loop.time()
            if due < now:  # the loop was busy: drop the missed ticks instead of bursting
                due = now + period

    def _fatal(self, reason: str, error: BaseException) -> None:
        """C4-1: the replica already logged `storage.fatal`; stop like a crash."""
        log.critical(
            "fatal error: the storage process stops",
            extra={
                "event": "storage.exit",
                "node_id": self.node_id,
                "incarnation": self.incarnation,
                "reason": reason,
                "error": repr(error),
                "exit_code": EXIT_FATAL,
            },
        )
        for handler in logging.getLogger().handlers:
            with contextlib.suppress(Exception):
                handler.flush()
        self._exit(EXIT_FATAL)
