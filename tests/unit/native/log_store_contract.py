"""Contract tests for agreement A5 (RaftLogStore), reusable by every implementation.

Subclass `LogStoreContract` in a `Test...` class and implement:
- `make_store()`: a fresh, empty store;
- `reopen(store)`: what a restarted process would see (same object for the in-memory store; a new
  instance over the same directory for a file store).

Then every test below runs against that implementation (the file store of task J-05 included).
"""

from __future__ import annotations

import pytest

from dvs.native.persistence.api import HardState, RaftEntry, RaftLogStore


def entries(lo: int, hi: int, term: int = 1) -> list[RaftEntry]:
    return [RaftEntry(i, term, f"cmd-{i}".encode()) for i in range(lo, hi + 1)]


class LogStoreContract:
    def make_store(self) -> RaftLogStore:
        raise NotImplementedError

    def reopen(self, store: RaftLogStore) -> RaftLogStore:
        raise NotImplementedError

    def test_empty_store_loads_default_state(self) -> None:
        hard, log = self.make_store().load()
        assert hard == HardState(0, None)
        assert log == []

    def test_hard_state_survives_restart(self) -> None:
        store = self.make_store()
        store.save_hard_state(HardState(7, "n3"))
        store.save_hard_state(HardState(8, None))
        hard, _ = self.reopen(store).load()
        assert hard == HardState(8, None)

    def test_appended_entries_survive_restart_in_order(self) -> None:
        store = self.make_store()
        store.append(entries(1, 3))
        store.append(entries(4, 5, term=2))
        _, log = self.reopen(store).load()
        assert log == entries(1, 3) + entries(4, 5, term=2)

    def test_empty_command_is_kept(self) -> None:
        store = self.make_store()
        store.append([RaftEntry(1, 1, b"")])
        assert self.reopen(store).load()[1] == [RaftEntry(1, 1, b"")]

    def test_non_contiguous_append_is_rejected(self) -> None:
        store = self.make_store()
        store.append(entries(1, 2))
        with pytest.raises(ValueError):
            store.append(entries(4, 4))
        assert self.reopen(store).load()[1] == entries(1, 2)

    def test_truncate_then_append_replaces_the_suffix(self) -> None:
        store = self.make_store()
        store.append(entries(1, 5))
        store.truncate_from(3)
        store.append(entries(3, 4, term=2))
        assert self.reopen(store).load()[1] == entries(1, 2) + entries(3, 4, term=2)

    def test_truncate_beyond_the_end_is_a_no_op(self) -> None:
        store = self.make_store()
        store.append(entries(1, 2))
        store.truncate_from(10)
        assert self.reopen(store).load()[1] == entries(1, 2)

    def test_truncate_everything(self) -> None:
        store = self.make_store()
        store.append(entries(1, 3))
        store.truncate_from(1)
        assert self.reopen(store).load()[1] == []
