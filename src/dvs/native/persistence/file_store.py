"""Durable Raft log of one replica, on disk (task J-05, agreement A5).

A replica directory (A1: `/data/s{shard}/`) holds:
- `raft.log`: one record per entry, `[length u32 | crc32 u32 | index u64 | term u64 | command]`,
  little-endian; the CRC covers length, index, term and command.
- `hardstate.json`: `{"term": ..., "voted_for": ...}`, replaced atomically (temporary file,
  fsync, rename, fsync of the directory), so it is never half written.

Every call returns only once what it wrote is durable: one fsync per call, not per entry. The
replica calls the store from a single disk thread, so there is no locking here.

Recovery (decisions of J-05, 2026-12-13). A crash can only leave the END of the log half written,
so a damaged record with no valid record after it is a torn tail: it is dropped and the file is
cut there. That entry was never acknowledged, because its `append` had not returned. A damaged
record WITH valid records after it is disk corruption: `CorruptLogError`, and the replica does
not start. Silently forgetting entries it already acknowledged would break the guarantee Raft
relies on; the other replicas keep the group running.

That replica stays down: it counts as one of the two failures the design tolerates. Deleting its
directory and starting it empty is NOT a safe repair, because an empty replica votes. Example: an
entry committed on n1, n2 and n3; n3 is wiped; n4, which never got the entry, wins term + 1 with
the votes of n3 and n5 (its log is as up to date as theirs), and the committed entry is lost. A
wiped replica could only come back as a non-voting member until it catches up, which this
project does not implement (membership is static, D11): losing a disk is outside the
crash-recovery model (spec 001), and it is declared.

Failure model of the torn-tail rule: a process crash (`kill -9`, `docker kill`) leaves in the
file exactly the bytes its `write` calls handed to the kernel, a prefix of the last append. A
power loss or a kernel crash could persist the pages of an unfinished append out of order and
would then be reported as corruption (the replica stops; nothing acknowledged is lost). The
campaign only injects process and container failures, which share the host's page cache.

Windows is only a development platform: a directory cannot be fsynced there, so that step is
skipped. The system itself runs on Linux.
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from dvs.native.persistence.api import HardState, RaftEntry

if TYPE_CHECKING:
    from dvs.native.persistence.api import RaftLogStore

LOG_FILE = "raft.log"
HARD_STATE_FILE = "hardstate.json"
TMP_SUFFIX = ".tmp"
HEADER = struct.Struct("<IIQQ")  # length, crc32, index, term
_CRC_FIELDS = struct.Struct("<IQQ")  # length, index, term: covered by the CRC with the command
_O_BINARY = getattr(os, "O_BINARY", 0)  # Windows: no newline translation

_fsync = os.fsync  # module-level so tests can observe every fsync


class CorruptLogError(Exception):
    """The log or the hard state is damaged in a way a crash cannot explain: do not start."""


def encode_record(entry: RaftEntry) -> bytes:
    """The bytes of one entry in `raft.log`."""
    if entry.index < 1 or entry.term < 1:
        raise ValueError(f"entry index and term must be >= 1, got {entry.index}/{entry.term}")
    n = len(entry.command)
    if n >= 2**32:
        raise ValueError(f"command of {n} bytes does not fit a record")
    crc = zlib.crc32(entry.command, zlib.crc32(_CRC_FIELDS.pack(n, entry.index, entry.term)))
    return HEADER.pack(n, crc, entry.index, entry.term) + entry.command


def _record_at(data: bytes, offset: int) -> tuple[RaftEntry, int] | None:
    """The complete, CRC-valid record that starts at `offset` and where it ends; else None."""
    if len(data) - offset < HEADER.size:
        return None
    n, crc, index, term = HEADER.unpack_from(data, offset)
    end = offset + HEADER.size + n
    if end > len(data):
        return None
    command = data[offset + HEADER.size : end]
    if zlib.crc32(command, zlib.crc32(_CRC_FIELDS.pack(n, index, term))) != crc:
        return None
    return RaftEntry(index, term, command), end


def _valid_record_after(data: bytes, start: int) -> bool:
    """Whether a valid record starts anywhere after `start`. It stops at the first one found,
    which in the corruption case is usually the very next record."""
    return any(_record_at(data, at) is not None for at in range(start + 1, len(data)))


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view) :]


def _fsync_dir(path: Path) -> None:
    """Make a new or renamed directory entry durable (not possible on Windows: skipped)."""
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        _fsync(fd)
    finally:
        os.close(fd)


class FileLogStore:
    """RaftLogStore (agreement A5) over one replica directory.

    `fsync=False` (config `storage.fsync`) is only for unit tests that do not test durability.
    `dropped_bytes` tells how many bytes of torn tail the last `load` cut, for the start-up log.
    """

    def __init__(self, directory: str | os.PathLike[str], *, fsync: bool = True) -> None:
        self._dir = Path(directory)
        self._fsync_enabled = fsync
        self._fd: int | None = None
        self._offsets: list[int] = []  # byte offset of entry i + 1
        self._size = 0  # bytes of valid log
        self._hard = HardState()
        self._closed = False
        self._broken = False  # a write failed half way: restart (load) before writing again
        self.dropped_bytes = 0

    # ───────────────────────────── A5 ─────────────────────────────

    def load(self) -> tuple[HardState, list[RaftEntry]]:
        """State after a start: what is durable, minus a torn tail. Reopens a closed store."""
        self._close_fd()
        self._closed = self._broken = False
        entries = self._open()
        return self._hard, entries

    def save_hard_state(self, state: HardState) -> None:
        self._ensure_open()
        if state.term < 0 or state.voted_for == "":
            raise ValueError(f"invalid hard state: {state}")
        data = json.dumps({"term": state.term, "voted_for": state.voted_for}, sort_keys=True)
        tmp = self._dir / (HARD_STATE_FILE + TMP_SUFFIX)
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | _O_BINARY, 0o644)
        try:
            _write_all(fd, data.encode("utf-8"))
            if self._fsync_enabled:
                _fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, self._dir / HARD_STATE_FILE)
        if self._fsync_enabled:
            _fsync_dir(self._dir)
        self._hard = state

    def append(self, entries: Sequence[RaftEntry]) -> None:
        fd = self._ensure_open()
        if not entries:
            return
        first = len(self._offsets) + 1
        for offset, e in enumerate(entries):
            if e.index != first + offset:
                raise ValueError(f"non-contiguous append: got {e.index}, expected {first + offset}")
        records = [encode_record(e) for e in entries]  # validated before writing anything
        try:
            os.lseek(fd, self._size, os.SEEK_SET)
            _write_all(fd, b"".join(records))
            self._sync(fd)
        except BaseException:
            self._broken = True
            raise
        for record in records:
            self._offsets.append(self._size)
            self._size += len(record)

    def truncate_from(self, index: int) -> None:
        fd = self._ensure_open()
        if index < 1:
            raise ValueError("truncate index must be >= 1")
        if index > len(self._offsets):
            return
        cut = self._offsets[index - 1]
        try:
            os.ftruncate(fd, cut)
            self._sync(fd)
        except BaseException:
            self._broken = True
            raise
        del self._offsets[index - 1 :]
        self._size = cut

    def close(self) -> None:
        self._close_fd()
        self._closed = True

    # ───────────────────────────── internals ─────────────────────────────

    def _ensure_open(self) -> int:
        if self._closed:
            raise RuntimeError("store is closed")
        if self._broken:
            raise RuntimeError("a write failed half way: reload the store before writing")
        if self._fd is None:
            self._open()
        assert self._fd is not None
        return self._fd

    def _open(self) -> list[RaftEntry]:
        if not self._dir.exists():
            self._dir.mkdir(parents=True)
            if self._fsync_enabled:
                _fsync_dir(self._dir.parent)
        log = self._dir / LOG_FILE
        created = not log.exists()
        self._fd = os.open(log, os.O_RDWR | os.O_CREAT | _O_BINARY, 0o644)
        try:
            if created and self._fsync_enabled:
                _fsync_dir(self._dir)
            (self._dir / (HARD_STATE_FILE + TMP_SUFFIX)).unlink(missing_ok=True)  # never renamed
            self._hard = self._read_hard_state()
            return self._recover(log)
        except BaseException:
            self._close_fd()
            raise

    def _read_hard_state(self) -> HardState:
        path = self._dir / HARD_STATE_FILE
        try:
            raw: object = json.loads(path.read_bytes())
        except FileNotFoundError:
            return HardState()
        except (UnicodeDecodeError, json.JSONDecodeError) as e:
            raise CorruptLogError(f"{path}: not valid JSON ({e})") from e
        if isinstance(raw, dict) and set(raw) == {"term", "voted_for"}:
            term, voted = raw["term"], raw["voted_for"]
            term_ok = isinstance(term, int) and not isinstance(term, bool) and term >= 0
            if term_ok and (voted is None or (isinstance(voted, str) and voted)):
                return HardState(term, voted)
        raise CorruptLogError(f"{path}: unexpected content {raw!r}")

    def _recover(self, log: Path) -> list[RaftEntry]:
        data = log.read_bytes()
        entries: list[RaftEntry] = []
        offsets: list[int] = []
        offset = 0
        while offset < len(data):
            found = _record_at(data, offset)
            if found is None:
                if _valid_record_after(data, offset):
                    raise CorruptLogError(
                        f"{log}: damaged record at byte {offset} with valid records after it"
                    )
                break  # torn tail: the last append was cut by a crash
            entry, end = found
            if entry.index != len(entries) + 1:
                raise CorruptLogError(
                    f"{log}: entry {entry.index} at byte {offset}, expected {len(entries) + 1}"
                )
            entries.append(entry)
            offsets.append(offset)
            offset = end
        self.dropped_bytes = len(data) - offset
        if self.dropped_bytes:
            assert self._fd is not None
            os.ftruncate(self._fd, offset)
            self._sync(self._fd)
        self._offsets = offsets
        self._size = offset
        return entries

    def _sync(self, fd: int) -> None:
        if self._fsync_enabled:
            _fsync(fd)

    def _close_fd(self) -> None:
        if self._fd is not None:
            fd, self._fd = self._fd, None
            os.close(fd)


if TYPE_CHECKING:
    _conforms: RaftLogStore = FileLogStore(".")  # mypy checks the class implements agreement A5
