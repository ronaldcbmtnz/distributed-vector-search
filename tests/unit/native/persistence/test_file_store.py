"""J-05: FileLogStore, the durable Raft log of one replica (agreement A5)."""

from __future__ import annotations

import json
import os
import queue
import stat
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dvs.native.persistence import file_store
from dvs.native.persistence.api import HardState, RaftEntry
from dvs.native.persistence.file_store import (
    HARD_STATE_FILE,
    HEADER,
    LOG_FILE,
    TMP_SUFFIX,
    CorruptLogError,
    FileLogStore,
    encode_record,
)
from dvs.native.raft.memory_store import MemoryLogStore
from tests.unit.native.log_store_contract import LogStoreContract, entries


class TestFileLogStoreContract(LogStoreContract):
    """Ronald's contract tests (A5), run against the file store."""

    @pytest.fixture(autouse=True)
    def _directory(self, tmp_path: Path) -> None:
        self.directory = tmp_path / "s0"

    def make_store(self) -> FileLogStore:
        return FileLogStore(self.directory)

    def reopen(self, store: Any) -> FileLogStore:
        store.close()  # each call was already durable: closing writes nothing more
        return FileLogStore(self.directory)


def _write_and_close(directory: Path, *batches: list[RaftEntry]) -> None:
    store = FileLogStore(directory)
    for batch in batches:
        store.append(batch)
    store.close()


def _load_and_close(directory: Path) -> tuple[HardState, list[RaftEntry], int]:
    store = FileLogStore(directory)
    try:
        hard, log = store.load()
        return hard, log, store.dropped_bytes
    finally:
        store.close()


# ───────────────────────────── crash recovery ─────────────────────────────


def test_a_torn_last_entry_is_dropped_whatever_byte_it_was_cut_at(tmp_path: Path) -> None:
    directory = tmp_path / "s0"
    last = RaftEntry(4, 2, b"the-last-command")
    _write_and_close(directory, entries(1, 3), [last])
    log = directory / LOG_FILE
    full = log.read_bytes()
    start = len(full) - len(encode_record(last))
    for cut in range(start, len(full)):  # every byte of the last record, header included
        log.write_bytes(full[:cut])
        _, recovered, dropped = _load_and_close(directory)
        assert recovered == entries(1, 3), cut
        assert dropped == cut - start
        assert log.stat().st_size == start  # the tail is cut on disk, not only ignored
        _write_and_close(directory, [RaftEntry(4, 3, b"new")])  # the next append lands cleanly
        assert _load_and_close(directory)[1] == [*entries(1, 3), RaftEntry(4, 3, b"new")]


@pytest.mark.parametrize(
    "field", [0, 4, 8, 16, HEADER.size], ids=["length", "crc", "index", "term", "command"]
)
def test_damage_followed_by_valid_entries_refuses_to_start(tmp_path: Path, field: int) -> None:
    directory = tmp_path / "s0"
    _write_and_close(directory, entries(1, 5))
    log = directory / LOG_FILE
    data = bytearray(log.read_bytes())
    second = len(encode_record(entries(1, 1)[0]))  # entry 2 starts where entry 1 ends
    data[second + field] ^= 0xFF
    log.write_bytes(bytes(data))
    with pytest.raises(CorruptLogError, match="valid records after it"):
        FileLogStore(directory).load()
    assert log.read_bytes() == bytes(data)  # nothing was cut: the evidence stays on disk


def test_valid_entries_out_of_sequence_are_corruption(tmp_path: Path) -> None:
    directory = tmp_path / "s0"
    _write_and_close(directory, entries(1, 2))
    with (directory / LOG_FILE).open("ab") as f:
        f.write(encode_record(RaftEntry(4, 1, b"x")))  # 3 is missing
    with pytest.raises(CorruptLogError, match="expected 3"):
        FileLogStore(directory).load()


CHILD = """
import sys
from dvs.native.persistence.api import RaftEntry
from dvs.native.persistence.file_store import FileLogStore

store = FileLogStore(sys.argv[1])
store.load()
i = 0
while True:
    i += 1
    store.append([RaftEntry(i, 1, bytes([i % 251]) * (i % 97)), RaftEntry(i + 1, 1, b"pair")])
    i += 1
    print(i, flush=True)  # printed only after append returned: entries 1..i are durable
"""


def test_a_process_killed_mid_appends_keeps_every_acknowledged_entry(tmp_path: Path) -> None:
    directory = tmp_path / "s0"
    proc = subprocess.Popen(
        [sys.executable, "-c", CHILD, str(directory)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    lines: queue.Queue[str] = queue.Queue()
    assert proc.stdout is not None
    stdout = proc.stdout
    threading.Thread(target=lambda: [lines.put(line) for line in stdout], daemon=True).start()
    acknowledged = 0
    try:
        while acknowledged < 120:
            acknowledged = int(lines.get(timeout=60))
    finally:
        proc.kill()  # SIGKILL on Linux, TerminateProcess on Windows: no clean-up runs
        proc.wait(timeout=60)
        stdout.close()
    _, log, _ = _load_and_close(directory)
    assert len(log) >= acknowledged  # it may have finished a few more before dying
    expected = []
    for i in range(1, len(log) + 1, 2):
        expected += [RaftEntry(i, 1, bytes([i % 251]) * (i % 97)), RaftEntry(i + 1, 1, b"pair")]
    assert log == expected[: len(log)]


# ───────────────────────────── durability ─────────────────────────────


def test_every_call_is_durable_before_it_returns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, int]] = []
    real_fsync = file_store._fsync

    def spy(fd: int) -> None:
        info = os.fstat(fd)  # what is on disk at the moment of the fsync
        calls.append(("file" if stat.S_ISREG(info.st_mode) else "dir", info.st_size))
        real_fsync(fd)

    monkeypatch.setattr(file_store, "_fsync", spy)
    directory = tmp_path / "s0"
    store = FileLogStore(directory)
    store.load()
    log = directory / LOG_FILE

    calls.clear()
    store.append(entries(1, 3))
    assert calls == [("file", log.stat().st_size)]  # one fsync per call, after all the data

    calls.clear()
    store.truncate_from(2)
    assert calls == [("file", log.stat().st_size)]

    calls.clear()
    store.save_hard_state(HardState(3, "n2"))
    state = json.dumps({"term": 3, "voted_for": "n2"}, sort_keys=True).encode()
    assert calls[0] == ("file", len(state))  # the temporary file, complete, before the rename
    if os.name != "nt":  # then the directory, so the rename itself is durable
        assert [kind for kind, _ in calls[1:]] == ["dir"]
    store.close()


def test_fsync_can_be_disabled_for_unit_tests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[int] = []
    monkeypatch.setattr(file_store, "_fsync", calls.append)
    store = FileLogStore(tmp_path / "s0", fsync=False)
    store.append(entries(1, 2))
    store.save_hard_state(HardState(1, None))
    store.close()
    assert calls == []


# ───────────────────────────── hard state ─────────────────────────────


def test_a_damaged_hard_state_refuses_to_start(tmp_path: Path) -> None:
    directory = tmp_path / "s0"
    store = FileLogStore(directory)
    store.save_hard_state(HardState(3, "n2"))
    store.close()
    (directory / HARD_STATE_FILE).write_text("{not json", encoding="utf-8")
    with pytest.raises(CorruptLogError, match="not valid JSON"):
        FileLogStore(directory).load()


def test_a_hard_state_never_renamed_is_ignored(tmp_path: Path) -> None:
    directory = tmp_path / "s0"
    store = FileLogStore(directory)
    store.save_hard_state(HardState(3, "n2"))
    store.close()
    leftover = directory / (HARD_STATE_FILE + TMP_SUFFIX)  # crash between write and rename
    leftover.write_text('{"term": 9, "voted_for": "n5"}', encoding="utf-8")
    assert _load_and_close(directory)[0] == HardState(3, "n2")
    assert not leftover.exists()


# ───────────────────────────── lifecycle ─────────────────────────────


def test_a_closed_store_refuses_writes_until_it_is_loaded_again(tmp_path: Path) -> None:
    store = FileLogStore(tmp_path / "s0")
    store.append(entries(1, 1))
    store.close()
    with pytest.raises(RuntimeError, match="closed"):
        store.append(entries(2, 2))
    assert store.load()[1] == entries(1, 1)  # load reopens it, like a restarted process
    store.append(entries(2, 2))
    store.close()
    assert _load_and_close(tmp_path / "s0")[1] == entries(1, 2)


def test_entries_need_index_and_term_of_at_least_1(tmp_path: Path) -> None:
    store = FileLogStore(tmp_path / "s0")
    with pytest.raises(ValueError, match=">= 1"):
        store.append([RaftEntry(1, 0, b"x")])
    store.close()
    assert _load_and_close(tmp_path / "s0")[1] == []


# ───────────────────────────── model check (extra) ─────────────────────────────

operations = st.lists(
    st.one_of(
        st.tuples(st.just("append"), st.integers(1, 4), st.integers(1, 3), st.binary(max_size=24)),
        st.tuples(st.just("truncate"), st.integers(1, 14)),
        st.tuples(
            st.just("hard"), st.integers(0, 9), st.none() | st.sampled_from(["n1", "n2", "n3"])
        ),
        st.just(("reopen",)),
    ),
    max_size=30,
)


@settings(deadline=None)  # file system timings vary a lot on Windows
@given(operations)
def test_behaves_exactly_like_the_memory_store(ops: list[tuple[Any, ...]]) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp) / "s0"
        model = MemoryLogStore()
        store = FileLogStore(directory, fsync=False)  # behaviour, not durability, is checked here
        length = 0
        try:
            for op in ops:
                if op[0] == "append":
                    _, n, term, payload = op
                    batch = [
                        RaftEntry(length + i, term, payload + bytes([i])) for i in range(1, n + 1)
                    ]
                    model.append(batch)
                    store.append(batch)
                    length += n
                elif op[0] == "truncate":
                    model.truncate_from(op[1])
                    store.truncate_from(op[1])
                    length = min(length, op[1] - 1)
                elif op[0] == "hard":
                    model.save_hard_state(HardState(op[1], op[2]))
                    store.save_hard_state(HardState(op[1], op[2]))
                else:  # a restarted process opens a new store over the same directory
                    store.close()
                    store = FileLogStore(directory, fsync=False)
                assert store.load() == model.load()
        finally:
            store.close()
