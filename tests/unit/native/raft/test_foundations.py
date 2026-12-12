"""R-03: configuration, log, in-memory store (agreement A5) and the purity guard (REQ-6.2)."""

from __future__ import annotations

import ast
import pathlib

import pytest

import dvs.native.raft as raft_pkg
from dvs.native.persistence.api import RaftEntry, RaftLogStore
from dvs.native.raft.config import RaftConfig
from dvs.native.raft.log import RaftLog
from dvs.native.raft.memory_store import MemoryLogStore
from tests.unit.native.log_store_contract import LogStoreContract, entries

# ───────────────────────────── purity (REQ-6.2) ─────────────────────────────

FORBIDDEN = {"asyncio", "grpc", "ray", "time", "threading", "socket", "os"}


def test_raft_core_does_no_io_and_reads_no_clock() -> None:
    root = pathlib.Path(raft_pkg.__file__).parent
    for path in root.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            for name in names:
                assert name.split(".")[0] not in FORBIDDEN, f"{path.name} imports {name}"
                # random only as a type (the generator is injected), never module functions
                assert name != "random" or path.name == "node.py", f"{path.name} imports random"


# ───────────────────────────── RaftConfig ─────────────────────────────


def test_config_sorts_peers_and_computes_quorum() -> None:
    cfg = RaftConfig("n3", ("n5", "n1", "n4", "n2"))
    assert cfg.peers == ("n1", "n2", "n4", "n5")
    assert cfg.members == ("n1", "n2", "n3", "n4", "n5")
    assert cfg.quorum == 3
    assert RaftConfig("solo", ()).quorum == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"peers": ("n1",)},  # itself as peer
        {"peers": ("n2", "n2")},
        {"election_ticks": (10, 10)},
        {"election_ticks": (0, 5)},
        {"heartbeat_ticks": 20},  # not below the election minimum
        {"heartbeat_ticks": 0},
        {"max_entries_per_append": 0},
        {"max_uncommitted": 0},
    ],
)
def test_config_rejects_incoherent_values(kwargs: dict[str, object]) -> None:
    base: dict[str, object] = {"node_id": "n1", "peers": ("n2", "n3")}
    with pytest.raises(ValueError):
        RaftConfig(**(base | kwargs))  # type: ignore[arg-type]


# ───────────────────────────── RaftLog ─────────────────────────────


def _log(*terms: int) -> RaftLog:
    return RaftLog(RaftEntry(i, t, b"x") for i, t in enumerate(terms, start=1))


def test_empty_log() -> None:
    log = RaftLog()
    assert (log.last_index, log.last_term, log.term_at(0)) == (0, 0, 0)
    assert log.slice(1, 5) == ()


def test_term_lookup_and_bounds() -> None:
    log = _log(1, 1, 2, 3, 3)
    assert [log.term_at(i) for i in range(6)] == [0, 1, 1, 2, 3, 3]
    assert (log.last_index, log.last_term) == (5, 3)
    with pytest.raises(IndexError):
        log.term_at(6)
    with pytest.raises(IndexError):
        log.entry(0)


def test_slice_respects_bounds_and_max() -> None:
    log = _log(1, 1, 1, 1, 1)
    assert [e.index for e in log.slice(2, 4)] == [2, 3, 4]
    assert [e.index for e in log.slice(2, 10, max_n=2)] == [2, 3]
    assert [e.index for e in log.slice(0, 1)] == [1]
    assert log.slice(6, 9) == ()


def test_append_must_be_contiguous_with_non_decreasing_terms() -> None:
    log = _log(1, 2)
    with pytest.raises(ValueError):
        log.append([RaftEntry(4, 2, b"")])
    with pytest.raises(ValueError):
        log.append([RaftEntry(3, 1, b"")])
    with pytest.raises(ValueError):
        RaftLog([RaftEntry(1, 0, b"")])


def test_truncate_and_reappend() -> None:
    log = _log(1, 1, 2, 2)
    log.truncate_from(3)
    assert (log.last_index, log.last_term) == (2, 1)
    log.append([RaftEntry(3, 5, b"y")])
    assert log.term_at(3) == 5


def test_first_and_last_index_of_term() -> None:
    log = _log(1, 1, 3, 3, 3, 4)
    assert log.first_index_of_term(3) == 3
    assert log.last_index_of_term(3) == 5
    assert log.first_index_of_term(2) is None
    assert log.last_index_of_term(2) is None
    assert log.last_index_of_term(4) == 6


def test_up_to_date_rule() -> None:
    log = _log(1, 2, 2)
    assert log.is_up_to_date(3, 2)  # same last term and length
    assert log.is_up_to_date(1, 3)  # higher last term wins even if shorter
    assert not log.is_up_to_date(5, 1)  # lower last term loses even if longer
    assert not log.is_up_to_date(2, 2)  # same term, shorter


# ───────────────────────────── MemoryLogStore (A5) ─────────────────────────────


class TestMemoryLogStore(LogStoreContract):
    def make_store(self) -> RaftLogStore:
        return MemoryLogStore()

    def reopen(self, store: RaftLogStore) -> RaftLogStore:
        return store  # the object survives the simulated crash


def test_memory_store_counts_one_sync_per_call() -> None:
    store = MemoryLogStore()
    store.append(entries(1, 50))
    store.truncate_from(10)
    assert store.syncs == 2


def test_closed_memory_store_rejects_writes_until_reloaded() -> None:
    store = MemoryLogStore()
    store.close()
    with pytest.raises(RuntimeError):
        store.append(entries(1, 1))
    store.load()
    store.append(entries(1, 1))
