"""Server-side fault hooks of a storage node (agreement A9, spec 004 HU-7).

Only active when `fault_injection.enabled` is set in the configuration. They let the campaign
(and local tests without containers) slow down concrete operations of concrete shards, or cut
the Raft traffic with concrete peers in both directions.

Delay modes:
- `async`: the operation waits without blocking anything else (slow network or disk);
- `block`: CPU busy. For reads (`search`, `get`) the shard's state-machine thread sleeps, so
  only that shard is slow; for `write`, `append` and `vote` the node's event loop sleeps, so the
  whole node is slow (and its heartbeats too).
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal

Op = Literal["search", "get", "write", "append", "vote"]
Mode = Literal["block", "async"]
OPS: tuple[Op, ...] = ("search", "get", "write", "append", "vote")


class FaultsDisabled(Exception):
    """Fault injection is not enabled in the configuration."""


@dataclass(frozen=True, slots=True)
class Delay:
    seconds: float
    mode: Mode


class FaultState:
    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled
        self._delays: dict[tuple[int | None, Op], Delay] = {}  # (shard or None = all, op)
        self._dropped: frozenset[str] = frozenset()

    def set_delay(self, shards: Iterable[int], ops: Iterable[str], ms: int, mode: str) -> None:
        self._require()
        if mode not in ("block", "async"):
            raise ValueError(f"unknown delay mode {mode!r}")
        chosen = tuple(ops) or OPS
        unknown = set(chosen) - set(OPS)
        if unknown:
            raise ValueError(f"unknown operations {sorted(unknown)}")
        targets: tuple[int | None, ...] = tuple(shards) or (None,)
        delay = Delay(ms / 1000.0, mode)  # type: ignore[arg-type]
        for shard in targets:
            for op in chosen:
                self._delays[(shard, op)] = delay  # type: ignore[index]

    def drop_peers(self, peers: Iterable[str]) -> None:
        self._require()
        self._dropped = frozenset(peers)

    def clear(self) -> None:
        self._require()
        self._delays.clear()
        self._dropped = frozenset()

    def delay_for(self, shard: int, op: Op) -> Delay | None:
        return self._delays.get((shard, op)) or self._delays.get((None, op))

    def is_dropped(self, peer: str) -> bool:
        return peer in self._dropped

    @property
    def dropped(self) -> frozenset[str]:
        return self._dropped

    def _require(self) -> None:
        if not self.enabled:
            raise FaultsDisabled("fault injection is disabled in the configuration")
