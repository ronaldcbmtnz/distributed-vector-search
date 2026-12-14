"""Deployment configuration (YAML) validated with pydantic.

The same file shape serves phase 1 (Ray) and phase 2 (native); sections that do not apply are
ignored. API keys are stored as sha256 hex digests, never in clear text.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from dvs.core.model import CollectionSpec, Limits

_NAME_RE = re.compile(r"^[a-z0-9_-]{1,64}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ClusterCfg(_Strict):
    num_shards: int = Field(4, ge=1, le=256)
    replication_factor: int = Field(3, ge=1, le=9)
    write_quorum: int | None = Field(None, ge=1)  # None → majority of replication_factor
    placement: Literal["strict_spread", "spread", "pack"] = "strict_spread"

    @model_validator(mode="after")
    def _quorum(self) -> ClusterCfg:
        if self.write_quorum is not None and self.write_quorum > self.replication_factor:
            raise ValueError("write_quorum cannot exceed replication_factor")
        return self

    @property
    def quorum(self) -> int:
        return self.write_quorum or self.replication_factor // 2 + 1


class TimeoutsCfg(_Strict):
    search_deadline_default: int = Field(300, ge=1)
    search_deadline_min: int = Field(50, ge=1)
    search_deadline_max: int = Field(5000, ge=1)
    attempt: int = Field(120, ge=1)
    write: int = Field(2000, ge=1)
    suspect_ttl: int = Field(2000, ge=0)
    map_cache_ttl: int = Field(2000, ge=0)

    @model_validator(mode="after")
    def _order(self) -> TimeoutsCfg:
        if not (
            self.search_deadline_min <= self.search_deadline_default <= self.search_deadline_max
        ):
            raise ValueError("search deadlines must satisfy min <= default <= max")
        if self.attempt >= self.search_deadline_default:
            raise ValueError("attempt timeout must be shorter than the default search deadline")
        return self


class LimitsCfg(_Strict):
    k_max: int = Field(100, ge=1)
    max_batch: int = Field(1000, ge=1)
    max_id_bytes: int = Field(128, ge=1)
    max_request_id_bytes: int = Field(128, ge=1)
    max_metadata_bytes: int = Field(4096, ge=2)
    max_metadata_keys: int = Field(32, ge=0)
    max_key_len: int = Field(64, ge=1)
    max_list_len: int = Field(32, ge=0)
    max_filter_clauses: int = Field(16, ge=1)
    max_in_values: int = Field(256, ge=1)

    def to_core(self) -> Limits:
        return Limits(**self.model_dump())


class AdmissionCfg(_Strict):
    search_concurrency: int = Field(64, ge=1)
    write_concurrency: int = Field(256, ge=1)
    rate_per_key: float = Field(500, gt=0)
    burst_per_key: int = Field(1000, ge=1)


class ActorsCfg(_Strict):
    max_concurrency: int = Field(64, ge=1)
    max_restarts: int = Field(0, ge=-1)
    max_pending_calls: int = Field(1000, ge=-1)
    num_cpus: float = Field(0.5, ge=0)


class CollectionCfg(_Strict):
    name: str
    dim: int = Field(ge=1, le=4096)
    metric: Literal["l2", "cosine"]

    @field_validator("name")
    @classmethod
    def _name(cls, v: str) -> str:
        if not _NAME_RE.match(v):
            raise ValueError("collection name must match [a-z0-9_-]{1,64}")
        return v

    def to_core(self) -> CollectionSpec:
        return CollectionSpec(self.name, self.dim, self.metric)


class ApiKeyCfg(_Strict):
    client: str
    read: list[str] = Field(default_factory=list)
    write: list[str] = Field(default_factory=list)
    admin: bool = False


class FaultInjectionCfg(_Strict):
    enabled: bool = False


# ───────────────────────── phase 2 (native) sections, agreement A2 ─────────────────────────


def _ceil_div(a: int, b: int) -> int:
    return -(-a // b)


class NodeCfg(_Strict):
    """One member of the native cluster (A1): where its storage and gateway listen."""

    node_id: str
    storage: str  # host:port of the storage gRPC server
    gateway: str  # host:port of the HTTP gateway

    @field_validator("node_id")
    @classmethod
    def _node_id(cls, v: str) -> str:
        if not _NAME_RE.match(v):  # e.g. a '/' would break replica ids "s{shard}/{node_id}"
            raise ValueError("node_id must match [a-z0-9_-]{1,64}")
        return v

    @field_validator("storage", "gateway")
    @classmethod
    def _address(cls, v: str) -> str:
        host, sep, port = v.rpartition(":")
        ok_port = port.isascii() and port.isdigit() and 1 <= int(port) <= 65535
        if not sep or not host.strip() or " " in host or not ok_port:
            raise ValueError(f"address must be host:port with a port in 1-65535, got {v!r}")
        return v


class RaftCfg(_Strict):
    """Raft timing in ms. The Raft core counts ticks, so the rules are checked on the ticks
    that `raft_ticks()` gives, the same ones RaftConfig enforces: a config accepted here always
    builds a valid RaftConfig."""

    tick_ms: int = Field(50, ge=1)
    heartbeat_ms: int = Field(100, ge=1)
    election_timeout_ms: tuple[Annotated[int, Field(ge=1)], Annotated[int, Field(ge=1)]] = (
        1000,
        2000,
    )
    rpc_timeout_ms: int = Field(500, ge=1)
    max_entries_per_append: int = Field(256, ge=1)
    max_uncommitted: int = Field(1000, ge=1)  # proposals not yet committed, per group
    pre_vote: bool = True
    check_quorum: bool = True

    def raft_ticks(self) -> tuple[int, tuple[int, int]]:
        """(heartbeat_ticks, (election_min, election_max)) rounded up, as RaftConfig wants."""
        lo_ms, hi_ms = self.election_timeout_ms
        return _ceil_div(self.heartbeat_ms, self.tick_ms), (
            _ceil_div(lo_ms, self.tick_ms),
            _ceil_div(hi_ms, self.tick_ms),
        )

    @model_validator(mode="after")
    def _ticks(self) -> RaftCfg:
        heartbeat, (lo, hi) = self.raft_ticks()
        lo_ms, hi_ms = self.election_timeout_ms
        if not lo < hi:
            raise ValueError(
                f"election_timeout_ms [{lo_ms}, {hi_ms}] gives [{lo}, {hi}) ticks of "
                f"{self.tick_ms} ms: the minimum must be below the maximum in ticks"
            )
        if not heartbeat < lo:
            raise ValueError(
                f"heartbeat_ms {self.heartbeat_ms} gives {heartbeat} ticks of {self.tick_ms} ms, "
                f"not below the election minimum ({lo} ticks)"
            )
        return self


class StorageCfg(_Strict):
    data_dir: str = Field("/data", min_length=1)  # DVS_DATA_DIR replaces it (A6)
    fsync: bool = True  # false ONLY in unit tests
    snapshot_every: int = Field(0, ge=0)  # 0 = no snapshots (J-07)


class NodeProcessCfg(_Strict):
    """Section `node`: settings of each storage process."""

    command_queue: int = Field(1000, ge=1)  # per replica; full → overloaded


class GatewayCfg(_Strict):
    status_poll_ms: int = Field(1000, ge=1)  # Status polling to learn the leaders
    leader_retry: int = Field(1, ge=0)  # retries with the not_leader hint within the deadline


class Config(_Strict):
    cluster: ClusterCfg = ClusterCfg()
    timeouts_ms: TimeoutsCfg = TimeoutsCfg()
    limits: LimitsCfg = LimitsCfg()
    admission: AdmissionCfg = AdmissionCfg()
    actors: ActorsCfg = ActorsCfg()
    collections: list[CollectionCfg]
    api_keys: dict[str, ApiKeyCfg] = Field(default_factory=dict)  # sha256(key) → permissions
    fault_injection: FaultInjectionCfg = FaultInjectionCfg()
    # Phase 2 (A2). Optional, so a phase 1 file still validates; `nodes` is empty in phase 1.
    nodes: list[NodeCfg] = Field(default_factory=list)
    raft: RaftCfg = RaftCfg()
    storage: StorageCfg = StorageCfg()
    node: NodeProcessCfg = NodeProcessCfg()
    gateway: GatewayCfg = GatewayCfg()

    @model_validator(mode="after")
    def _native(self) -> Config:
        if not self.nodes:
            return self
        ids = [n.node_id for n in self.nodes]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate node_id")
        addresses = [a for n in self.nodes for a in (n.storage, n.gateway)]
        if len(set(addresses)) != len(addresses):
            raise ValueError("two nodes or processes share an address")
        rf = self.cluster.replication_factor
        if rf != len(self.nodes):
            raise ValueError(
                f"replication_factor ({rf}) must equal the number of nodes ({len(self.nodes)}): "
                "every node hosts a replica of every shard (A1)"
            )
        majority = len(self.nodes) // 2 + 1
        if self.cluster.write_quorum not in (None, majority):
            raise ValueError(
                f"write_quorum must be null or the majority ({majority}): Raft always commits "
                "with a majority"
            )
        return self

    @property
    def node_ids(self) -> tuple[str, ...]:
        return tuple(n.node_id for n in self.nodes)

    def node_by_id(self, node_id: str) -> NodeCfg:
        """The member `node_id` (e.g. from DVS_NODE_ID). Raises ValueError if it is not one."""
        for n in self.nodes:
            if n.node_id == node_id:
                return n
        raise ValueError(f"unknown node_id {node_id!r}; configured: {list(self.node_ids)}")

    def peers_of(self, node_id: str) -> tuple[str, ...]:
        """The other members, as RaftConfig.peers expects."""
        self.node_by_id(node_id)
        return tuple(i for i in self.node_ids if i != node_id)

    @model_validator(mode="after")
    def _consistency(self) -> Config:
        names = [c.name for c in self.collections]
        if not names:
            raise ValueError("at least one collection is required")
        if len(set(names)) != len(names):
            raise ValueError("duplicate collection names")
        known = set(names)
        for digest, perms in self.api_keys.items():
            if not _SHA256_RE.match(digest):
                raise ValueError(f"api_keys entries must be sha256 hex digests: {digest[:12]}…")
            unknown = (set(perms.read) | set(perms.write)) - known
            if unknown:
                raise ValueError(f"api key '{perms.client}' references unknown {sorted(unknown)}")
        return self

    def collection(self, name: str) -> CollectionSpec | None:
        for c in self.collections:
            if c.name == name:
                return c.to_core()
        return None

    @property
    def collection_specs(self) -> tuple[CollectionSpec, ...]:
        return tuple(c.to_core() for c in self.collections)


def load_config(path: str | os.PathLike[str] | None = None) -> Config:
    """Load from `path`, or from the `DVS_CONFIG` environment variable."""
    target = path or os.environ.get("DVS_CONFIG")
    if not target:
        raise ValueError("no config path given and DVS_CONFIG is not set")
    raw = yaml.safe_load(Path(target).read_text(encoding="utf-8"))
    # Experiment override (E1 runs with and without actor restarts on the same mounted config).
    restarts = os.environ.get("DVS_ACTORS_MAX_RESTARTS", "").strip()
    if restarts and isinstance(raw, dict):
        actors = raw.setdefault("actors", {})
        if isinstance(actors, dict):
            actors["max_restarts"] = restarts
    # Phase 2 (A6): each process may keep its log elsewhere, e.g. a temporary dir in local tests.
    data_dir = os.environ.get("DVS_DATA_DIR", "").strip()
    if data_dir and isinstance(raw, dict):
        storage = raw.setdefault("storage", {})
        if isinstance(storage, dict):
            storage["data_dir"] = data_dir
    return Config.model_validate(raw)
