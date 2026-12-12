"""Raft parameters for one group member, in logical ticks (the driver maps ticks to ms)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RaftConfig:
    node_id: str
    peers: tuple[str, ...]  # the other members of the group (not this node)
    heartbeat_ticks: int = 2
    election_ticks: tuple[int, int] = (20, 40)  # random timeout in [min, max)
    max_entries_per_append: int = 256
    max_uncommitted: int = 1000  # proposals not yet committed, per group (backpressure)
    pre_vote: bool = True
    check_quorum: bool = True

    def __post_init__(self) -> None:
        if not self.node_id:
            raise ValueError("node_id must not be empty")
        if self.node_id in self.peers:
            raise ValueError("node_id must not be one of its own peers")
        if len(set(self.peers)) != len(self.peers):
            raise ValueError("duplicate peers")
        lo, hi = self.election_ticks
        if not 1 <= lo < hi:
            raise ValueError("election_ticks must satisfy 1 <= min < max")
        if not 1 <= self.heartbeat_ticks < lo:
            raise ValueError("heartbeat_ticks must be >= 1 and below the election minimum")
        if self.max_entries_per_append < 1:
            raise ValueError("max_entries_per_append must be >= 1")
        if self.max_uncommitted < 1:
            raise ValueError("max_uncommitted must be >= 1")
        # Deterministic iteration order everywhere (REQ-6.1).
        object.__setattr__(self, "peers", tuple(sorted(self.peers)))

    @property
    def members(self) -> tuple[str, ...]:
        return tuple(sorted((self.node_id, *self.peers)))

    @property
    def quorum(self) -> int:
        return len(self.members) // 2 + 1
