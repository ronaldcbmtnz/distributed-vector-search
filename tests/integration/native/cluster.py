"""Five real storage processes on localhost, for R-15 (spec 004 HU-8, `make test-native`).

Each node is `python -m dvs.native.node` in its own OS process, with its own data directory
(FileLogStore WITH fsync) and real gRPC between them. The client is the gateway's coordinator
without HTTP: `CoordinatorBackend` over `GrpcShardTransport`, with a `LeaderTracker` fed by a
`LeaderPoller`, so writes follow the leader exactly as the native gateway does.

Faults: `kill()` is SIGKILL (no clean-up runs), `stop()` is SIGTERM, `partition()` uses the
`Admin.DropPeers` hook on every node (agreement A9), and `start(..., file_size_limit=n)` runs a
node under RLIMIT_FSIZE so that its disk "fills up" (Python ignores SIGXFSZ, so the write fails
with EFBIG: a real disk error for the node, C4-1).
"""

from __future__ import annotations

import asyncio
import functools
import json
import os
import signal
import socket
import subprocess
import sys
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import grpc
import numpy as np
import yaml

from dvs.config import Config
from dvs.coordinator.backend import CoordinatorBackend
from dvs.core.hashing import shard_for
from dvs.core.model import CollectionSpec, Limits, WriteOp
from dvs.core.validation import make_write_op
from dvs.native.codec import NodeStatus
from dvs.native.leaders import LeaderPoller, LeaderTracker
from dvs.native.proto import internal_pb2 as pb
from dvs.native.proto import internal_pb2_grpc as pb_grpc
from dvs.native.transport import GrpcShardTransport

ROOT = Path(__file__).resolve().parents[3]
LOCAL = ROOT / "deploy" / "native" / "config.local.yaml"
NODES = ("n1", "n2", "n3", "n4", "n5")
SHARDS = 8
DEMO = CollectionSpec("demo", 128, "l2")
LIMITS = Limits()

# Faster than production (tick 50, election 1-2 s) so the suite is short: heartbeat 3 ticks,
# election [25, 50) ticks, well above a local round trip. DVS_NATIVE_RAFT=config runs the same
# suite with the `raft` section of config.local.yaml as is (production timing).
RAFT = {
    "tick_ms": 20,
    "heartbeat_ms": 60,
    "election_timeout_ms": [500, 1000],
    "rpc_timeout_ms": 300,
}


def free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    try:
        for s in socks:
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in socks]
    finally:
        for s in socks:
            s.close()


def vector(x: float) -> list[float]:
    return [x] + [0.0] * 127


def upsert(vid: str, rid: str, x: float = 1.0) -> WriteOp:
    return make_write_op("upsert", DEMO, vid, rid, LIMITS, vector(x), {"x": x})


def ids_in_shard(shard: int, n: int, prefix: str) -> list[str]:
    out, i = [], 0
    while len(out) < n:
        vid = f"{prefix}{i}"
        if shard_for("demo", vid, SHARDS) == shard:
            out.append(vid)
        i += 1
    return out


async def until[T](check: Callable[[], Awaitable[T]], timeout_s: float, what: str) -> T:
    """Poll `check` until it returns something truthy."""
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout_s
    while True:
        value = await check()
        if value:
            return value
        if loop.time() > end:
            raise AssertionError(f"timed out after {timeout_s}s waiting for: {what}")
        await asyncio.sleep(0.1)


@dataclass
class Node:
    node_id: str
    proc: subprocess.Popen[bytes]
    stderr: Path


@dataclass
class LocalCluster:
    root: Path
    fsize_limits: dict[str, int] = field(default_factory=dict)  # node → RLIMIT_FSIZE bytes
    production_timing: bool = False  # the `raft` section of config.local.yaml as is (R-16)
    config_path: Path = field(init=False)
    config: Config = field(init=False)
    nodes: dict[str, Node] = field(default_factory=dict)
    exited: dict[str, int] = field(default_factory=dict)
    tracker: LeaderTracker = field(init=False)
    transport: GrpcShardTransport = field(init=False)
    backend: CoordinatorBackend = field(init=False)
    _poller: LeaderPoller = field(init=False)
    _polling: asyncio.Task[None] | None = None

    def __post_init__(self) -> None:
        raw = yaml.safe_load(LOCAL.read_text(encoding="utf-8"))
        ports = free_ports(2 * len(NODES))
        raw["nodes"] = [
            {
                "node_id": n,
                "storage": f"127.0.0.1:{ports[i]}",
                "gateway": f"127.0.0.1:{ports[5 + i]}",
            }
            for i, n in enumerate(NODES)
        ]
        raw["cluster"] = {"num_shards": SHARDS, "replication_factor": len(NODES)}
        if not self.production_timing and os.environ.get("DVS_NATIVE_RAFT") != "config":
            raw["raft"] = RAFT
        raw["storage"] = {"data_dir": str(self.root / "unused"), "fsync": True}
        raw["fault_injection"] = {"enabled": True}
        raw["gateway"] = {"status_poll_ms": 200, "leader_retry": 2}
        self.config = Config.model_validate(raw)
        self.config_path = self.root / "config.yaml"
        self.config_path.write_text(yaml.safe_dump(raw), encoding="utf-8")
        self.tracker = LeaderTracker(NODES, SHARDS)
        addresses = {n.node_id: n.storage for n in self.config.nodes}
        self.transport = GrpcShardTransport(addresses, self.tracker, write_timeout_s=2.0)
        t = self.config.timeouts_ms
        self.backend = CoordinatorBackend(
            self.transport,
            attempt_s=0.3,
            write_timeout_s=t.write / 1000,
            suspect_ttl_s=0.5,
            map_ttl_s=0.2,
            leader_retries=2,
        )
        self._poller = LeaderPoller(self.tracker, self.transport, interval_s=0.2)

    # ───────────────────────────── processes ─────────────────────────────

    def address(self, node_id: str) -> str:
        return self.config.node_by_id(node_id).storage

    def start(self, *node_ids: str, file_size_limit: int | None = None) -> None:
        for node_id in node_ids or NODES:
            env = {
                **os.environ,
                "DVS_CONFIG": str(self.config_path),
                "DVS_NODE_ID": node_id,
                "DVS_DATA_DIR": str(self.root / f"data-{node_id}"),
            }
            stderr = self.root / f"{node_id}.stderr"
            preexec: Callable[[], None] | None = None
            if file_size_limit is None:
                env["DVS_RUN_DIR"] = str(self.root / "run")
                err: Any = stderr.open("ab")
            else:  # no log files: only the Raft log may hit the limit
                env.pop("DVS_RUN_DIR", None)
                err = subprocess.DEVNULL
                import resource  # POSIX only: the suite is skipped on Windows

                limits = (file_size_limit, file_size_limit)
                preexec = functools.partial(resource.setrlimit, resource.RLIMIT_FSIZE, limits)
            proc = subprocess.Popen(
                [sys.executable, "-m", "dvs.native.node"],
                cwd=ROOT,
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=err,
                preexec_fn=preexec,
            )
            if err is not subprocess.DEVNULL:
                err.close()
            self.nodes[node_id] = Node(node_id, proc, stderr)
            self.exited.pop(node_id, None)

    def kill(self, node_id: str) -> None:
        """SIGKILL: the process dies at once, nothing is flushed or closed (crash)."""
        node = self.nodes.pop(node_id)
        node.proc.kill()
        self.exited[node_id] = node.proc.wait(timeout=10)

    def stop(self, node_id: str) -> int:
        node = self.nodes.pop(node_id)
        node.proc.send_signal(signal.SIGTERM)
        self.exited[node_id] = code = node.proc.wait(timeout=15)
        return code

    def returncode(self, node_id: str) -> int | None:
        return self.nodes[node_id].proc.poll()

    def running(self) -> list[str]:
        return [n for n in NODES if n in self.nodes and self.nodes[n].proc.poll() is None]

    async def __aenter__(self) -> LocalCluster:
        self.start(*(n for n in NODES if n not in self.fsize_limits))
        for node_id, limit in self.fsize_limits.items():
            self.start(node_id, file_size_limit=limit)
        await until(self._all_answer, 30, "every node answers Status")
        self._polling = asyncio.get_running_loop().create_task(self._poller.run())
        return self

    async def __aexit__(self, *exc: object) -> None:
        if self._polling is not None:
            self._polling.cancel()
            await asyncio.gather(self._polling, return_exceptions=True)
        await self.transport.close()
        for node_id in list(self.nodes):
            self.kill(node_id)
        if exc[0] is not None:  # help the reader of a failure: the nodes' stderr
            for path in sorted(self.root.glob("*.stderr")):
                tail = path.read_text(errors="replace")[-2000:]
                if tail.strip():
                    print(f"--- {path.name} ---\n{tail}", file=sys.stderr)

    # ───────────────────────────── observation ─────────────────────────────

    async def status(self, node_id: str) -> NodeStatus | None:
        try:
            return await self.transport.node_status(node_id, 1.0)
        except Exception:
            return None

    async def statuses(self, node_ids: Iterable[str] | None = None) -> dict[str, NodeStatus]:
        ids = list(node_ids if node_ids is not None else self.running())
        got = await asyncio.gather(*(self.status(n) for n in ids))
        return {n: s for n, s in zip(ids, got, strict=True) if s is not None}

    async def _all_answer(self) -> bool:
        return len(await self.statuses(NODES)) == len(NODES)

    async def stable_leaders(
        self, node_ids: Iterable[str] | None = None, timeout_s: float = 30
    ) -> dict[int, tuple[str, int]]:
        """Wait until, among `node_ids` (default: running), every shard has exactly one ready
        leader in the highest term and every replica is ready. Returns shard → (leader, term)."""
        ids = list(node_ids if node_ids is not None else self.running())

        async def check() -> dict[int, tuple[str, int]] | None:
            states = await self.statuses(ids)
            if len(states) != len(ids):
                return None
            out: dict[int, tuple[str, int]] = {}
            for shard in range(SHARDS):
                reps = [r for st in states.values() for r in st.replicas if r.shard == shard]
                leaders = [r for r in reps if r.role == "leader"]
                if len(leaders) != 1 or not all(r.ready for r in reps):
                    return None
                top = max(r.term for r in reps)
                if leaders[0].term != top or any(r.leader_hint != leaders[0].node_id for r in reps):
                    return None
                out[shard] = (leaders[0].node_id, leaders[0].term)
            return out

        return await until(check, timeout_s, f"stable leaders among {ids}")

    def events(self, node_id: str, name: str) -> list[dict[str, Any]]:
        """Events `name` in the JSON logs of every incarnation of `node_id` (agreement A8), in
        time order (`mono`). Not in file order: the files are named by pid, and a restarted
        process may get a pid that sorts before the first one."""
        out = []
        for path in (self.root / "run" / "logs").glob(f"storage-{node_id}-*.jsonl"):
            for line in path.read_text(encoding="utf-8").splitlines():
                doc = json.loads(line)
                if doc.get("event") == name:
                    out.append(doc)
        return sorted(out, key=lambda doc: doc["mono"])

    # ───────────────────────────── faults (Admin, A9) ─────────────────────────────

    async def partition(self, *groups: Iterable[str]) -> None:
        sets = [set(g) for g in groups]
        for group in sets:
            others = sorted(set().union(*sets) - group)
            for node_id in group:
                reply = await self.admin(
                    node_id, "DropPeers", pb.DropRequest(version=1, peers=others)
                )
                assert reply.ok, reply.message

    async def heal(self) -> None:
        for node_id in self.running():
            reply = await self.admin(node_id, "ClearFaults", pb.ClearRequest(version=1))
            assert reply.ok, reply.message

    async def admin(self, node_id: str, method: str, request: Any) -> Any:
        async with grpc.aio.insecure_channel(self.address(node_id)) as channel:
            return await getattr(pb_grpc.AdminStub(channel), method)(request, timeout=2.0)


def query_vector() -> np.ndarray:
    return np.asarray(vector(1.0), dtype=np.float32)
