"""In-memory view of one replica's Raft log: contiguous entries from index 1, terms non-decreasing.

Durability is not handled here: `RaftNode` decides what to persist and hands it to the driver.
"""

from __future__ import annotations

import bisect
from collections.abc import Iterable, Sequence

from dvs.native.persistence.api import RaftEntry


class RaftLog:
    def __init__(self, entries: Iterable[RaftEntry] = ()) -> None:
        self._entries: list[RaftEntry] = []
        self._terms: list[int] = []  # parallel to _entries, for bisect by term
        self.append(list(entries))

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def last_index(self) -> int:
        return len(self._entries)

    @property
    def last_term(self) -> int:
        return self._terms[-1] if self._terms else 0

    def term_at(self, index: int) -> int:
        """Term of the entry at `index`; 0 for index 0 (the empty prefix)."""
        if index == 0:
            return 0
        if not 1 <= index <= self.last_index:
            raise IndexError(f"no entry at index {index} (last is {self.last_index})")
        return self._terms[index - 1]

    def entry(self, index: int) -> RaftEntry:
        if not 1 <= index <= self.last_index:
            raise IndexError(f"no entry at index {index} (last is {self.last_index})")
        return self._entries[index - 1]

    def slice(self, lo: int, hi: int, max_n: int | None = None) -> tuple[RaftEntry, ...]:
        """Entries lo..hi (inclusive), at most `max_n` of them. Empty if lo > hi."""
        lo = max(lo, 1)
        hi = min(hi, self.last_index)
        if max_n is not None:
            hi = min(hi, lo + max_n - 1)
        if lo > hi:
            return ()
        return tuple(self._entries[lo - 1 : hi])

    def append(self, entries: Sequence[RaftEntry]) -> None:
        for e in entries:
            if e.index != self.last_index + 1:
                nxt = self.last_index + 1
                raise ValueError(f"non-contiguous append: got {e.index}, next is {nxt}")
            if e.term < 1 or e.term < self.last_term:
                last = self.last_term
                raise ValueError(f"invalid term {e.term} at index {e.index} (last term {last})")
            self._entries.append(e)
            self._terms.append(e.term)

    def truncate_from(self, index: int) -> None:
        """Remove every entry with index >= `index`."""
        if index < 1:
            raise ValueError("truncate index must be >= 1")
        del self._entries[index - 1 :]
        del self._terms[index - 1 :]

    def first_index_of_term(self, term: int) -> int | None:
        i = bisect.bisect_left(self._terms, term)
        return i + 1 if i < len(self._terms) and self._terms[i] == term else None

    def last_index_of_term(self, term: int) -> int | None:
        i = bisect.bisect_right(self._terms, term)
        return i if i > 0 and self._terms[i - 1] == term else None

    def is_up_to_date(self, last_log_index: int, last_log_term: int) -> bool:
        """True if a log ending at (index, term) is at least as up to date as this one."""
        return (last_log_term, last_log_index) >= (self.last_term, self.last_index)
