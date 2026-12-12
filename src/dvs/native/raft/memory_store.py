"""In-memory implementation of agreement A5, for tests and simulations.

The object outlives a simulated crash: a "restarted" node calls `load()` on the same store and
gets back only what was handed to it (everything is durable as soon as a call returns).
"""

from __future__ import annotations

from collections.abc import Sequence

from dvs.native.persistence.api import HardState, RaftEntry


class MemoryLogStore:
    def __init__(self) -> None:
        self._hard = HardState()
        self._entries: list[RaftEntry] = []
        self._closed = False
        self.syncs = 0  # durable operations performed (one per call, like one fsync)

    def load(self) -> tuple[HardState, list[RaftEntry]]:
        self._closed = False  # a restarted process reopens its storage
        return self._hard, list(self._entries)

    def save_hard_state(self, state: HardState) -> None:
        self._check_open()
        self._hard = state
        self.syncs += 1

    def append(self, entries: Sequence[RaftEntry]) -> None:
        self._check_open()
        if not entries:
            return
        expected = len(self._entries) + 1
        for offset, e in enumerate(entries):
            want = expected + offset
            if e.index != want:
                raise ValueError(f"non-contiguous append: got {e.index}, expected {want}")
        self._entries.extend(entries)
        self.syncs += 1

    def truncate_from(self, index: int) -> None:
        self._check_open()
        if index < 1:
            raise ValueError("truncate index must be >= 1")
        del self._entries[index - 1 :]
        self.syncs += 1

    def close(self) -> None:
        self._closed = True

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("store is closed")
