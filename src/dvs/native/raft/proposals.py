"""Outcome of each proposal, as the driver must report it (spec 003, HU-4).

The core returns `(index, term)` from `propose()`. Whether that proposal ended up in the
history can only be decided later, from what the driver sees in each `Ready`:

- the entry applied at `index` has the same `term`   → COMMITTED (REQ-4.2);
- the entry applied at `index` has another term      → UNKNOWN: this one was truncated, but it is
  never reported as failed, because the client may have retried it elsewhere;
- this member is no longer the leader of `term` (stepped down, or leader of a later term) → every
  pending proposal of `term` is UNKNOWN (REQ-4.3): it may still commit under the next leader, or
  be lost. Only the client's retry with the same request_id can tell (dedup, D07).

A proposal is never reported as failed: either it is known to be in the history, or it is not
known. That is exactly what the contract's `deadline_exceeded` (504, outcome unknown) means.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal

from dvs.native.persistence.api import RaftEntry
from dvs.native.raft.node import Ready, SoftState

Outcome = Literal["committed", "unknown"]


@dataclass(frozen=True, slots=True)
class Resolution:
    index: int
    term: int
    outcome: Outcome


class ProposalTracker:
    def __init__(self) -> None:
        self._pending: dict[int, int] = {}  # index → term of the proposal

    def __len__(self) -> int:
        return len(self._pending)

    def add(self, index: int, term: int) -> None:
        if index in self._pending:
            raise ValueError(f"index {index} already tracked")
        self._pending[index] = term

    def resolve(self, rd: Ready) -> list[Resolution]:
        """Outcomes decided by this Ready. Call it once per Ready, after applying it."""
        out = self._on_applied(rd.committed)
        if rd.soft_state is not None:
            out.extend(self._on_soft_state(rd.soft_state))
        return out

    def _on_applied(self, entries: Iterable[RaftEntry]) -> list[Resolution]:
        out: list[Resolution] = []
        for e in entries:
            term = self._pending.pop(e.index, None)
            if term is not None:
                out.append(Resolution(e.index, term, "committed" if term == e.term else "unknown"))
        return out

    def _on_soft_state(self, soft: SoftState) -> list[Resolution]:
        if not self._pending:
            return []
        still_leader_of = soft.term if soft.role == "leader" else None
        lost = [(i, t) for i, t in self._pending.items() if t != still_leader_of]
        for i, _ in lost:
            del self._pending[i]
        return [Resolution(i, t, "unknown") for i, t in sorted(lost)]
