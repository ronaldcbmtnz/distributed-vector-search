"""Per-shard replication log bookkeeping, without any transport (phase 1 primary-backup).

PrimaryLog
    Assigns consecutive `seq`, collects acks and commits CONTIGUOUSLY: entry n is committed only
    when it has `quorum` copies (the primary counts as one) AND every entry < n is committed.
    It also keeps the log until every backup holds it and tracks, per backup, the highest
    contiguous `seq` it holds (`match`, like Raft's matchIndex). The next batch for a backup
    always starts right after it (`entries_for`), so a lost or rejected message is simply
    resent: a backup that missed entries catches up instead of stalling behind a gap.

BackupLog
    Buffers entries by `seq` (they may arrive out of order or duplicated: Ray does not order
    calls to async actors) and releases them for application only contiguously and up to the
    known `commit_seq`.

Invariant: every replica applies a PREFIX of the committed history (contract G5 / REQ-4.1).
Phase 2 replaces this module with Raft; the invariant stays the same.
"""

from __future__ import annotations

from collections.abc import Iterable

from dvs.core.model import LogEntry, WriteOp


class PrimaryLog:
    def __init__(
        self,
        replica_id: str,
        quorum: int,
        *,
        epoch: int = 0,
        start_seq: int = 0,
        peers: Iterable[str] = (),
        max_lag: int = 50_000,
    ) -> None:
        if quorum < 1:
            raise ValueError("quorum must be >= 1")
        if max_lag < 1:
            raise ValueError("max_lag must be >= 1")
        self.replica_id = replica_id
        self.quorum = quorum
        self.epoch = epoch
        self.last_seq = start_seq
        self.commit_seq = start_seq
        self.max_lag = max_lag
        self._pending: dict[int, LogEntry] = {}
        self._acks: dict[int, set[str]] = {}
        self._log: dict[int, LogEntry] = {}  # kept until every attached backup holds it
        self.match: dict[str, int] = {peer: start_seq for peer in peers}
        self.detached: set[str] = set()  # backups too far behind: no longer fed (bounded memory)

    @property
    def pending_count(self) -> int:
        return len(self._pending)

    def append(self, op: WriteOp) -> LogEntry:
        self.last_seq += 1
        entry = LogEntry(self.last_seq, self.epoch, op)
        self._pending[entry.seq] = entry
        self._acks[entry.seq] = set()
        if self.match:
            self._log[entry.seq] = entry
            self._detach_laggards()
        return entry

    def entries_for(self, peer: str, limit: int) -> list[LogEntry]:
        """Next batch for `peer`: the entries right after the prefix it is known to hold."""
        if peer in self.detached or peer not in self.match:
            return []
        start = self.match[peer] + 1
        return [self._log[s] for s in range(start, min(self.last_seq, start + limit - 1) + 1)]

    def on_reply(self, peer: str, held: Iterable[int], contiguous: int) -> list[LogEntry]:
        """A backup answered a batch: it holds `held` and every seq <= `contiguous`.

        Counts the acks, advances its `match` (never backwards: a rebuilt, empty backup does
        not erase what was already counted) and frees the log every backup already holds.
        Returns the entries that became committed.
        """
        contiguous = min(contiguous, self.last_seq)
        previous = self.match.get(peer, contiguous)
        if peer in self.match and peer not in self.detached:
            self.match[peer] = max(previous, contiguous)
        # Everything up to `contiguous` is held too, even if this reply does not list it (the
        # reply that did may have been lost): count those copies or they would never commit.
        for seq in {*held, *range(previous + 1, contiguous + 1)}:
            acks = self._acks.get(seq)
            if acks is not None and peer != self.replica_id:
                acks.add(peer)
        self._truncate()
        return self.advance()

    def _attached(self) -> list[int]:
        return [m for p, m in self.match.items() if p not in self.detached]

    def _truncate(self) -> None:
        attached = self._attached()
        low = min(attached) if attached else self.last_seq
        for seq in [s for s in self._log if s <= low]:
            del self._log[seq]

    def _detach_laggards(self) -> None:
        for peer, held in self.match.items():
            if peer not in self.detached and self.last_seq - held > self.max_lag:
                self.detached.add(peer)
        self._truncate()

    def ack(self, seq: int, replica_id: str) -> list[LogEntry]:
        """Record that `replica_id` holds `seq`. Returns the entries that became committed."""
        acks = self._acks.get(seq)
        if acks is not None and replica_id != self.replica_id:
            acks.add(replica_id)
        return self.advance()

    def advance(self) -> list[LogEntry]:
        """Commit every contiguous entry that already has a quorum (needed when quorum == 1)."""
        newly: list[LogEntry] = []
        nxt = self.commit_seq + 1
        while nxt in self._pending and 1 + len(self._acks[nxt]) >= self.quorum:
            newly.append(self._pending.pop(nxt))
            del self._acks[nxt]
            self.commit_seq = nxt
            nxt += 1
        return newly

    def is_committed(self, seq: int) -> bool:
        return seq <= self.commit_seq


class BackupLog:
    def __init__(self, *, start_seq: int = 0) -> None:
        self.applied_seq = start_seq
        self.commit_seq = start_seq
        self._buffer: dict[int, LogEntry] = {}

    @property
    def buffered(self) -> int:
        return len(self._buffer)

    @property
    def contiguous(self) -> int:
        """Highest seq such that this backup holds every seq up to it (applied or buffered)."""
        nxt = self.applied_seq + 1
        while nxt in self._buffer:
            nxt += 1
        return nxt - 1

    def receive(self, entries: Iterable[LogEntry], commit_seq: int | None = None) -> list[int]:
        """Store entries (duplicates/old ones ignored). Returns the seqs it now holds (to ack).

        The commit notice may arrive BEFORE the entry it refers to, so callers must run
        `ready_to_apply()` after `receive()` as well as after `advance_commit()`.
        """
        held: list[int] = []
        for e in entries:
            if e.seq > self.applied_seq:
                self._buffer.setdefault(e.seq, e)
            held.append(e.seq)  # an old/duplicate entry is still held (already applied or buffered)
        if commit_seq is not None:
            self.advance_commit(commit_seq)
        return held

    def holds(self, seq: int) -> bool:
        """True if `seq` is already applied or buffered."""
        return seq <= self.applied_seq or seq in self._buffer

    def advance_commit(self, commit_seq: int) -> None:
        if commit_seq > self.commit_seq:
            self.commit_seq = commit_seq

    def ready_to_apply(self) -> list[LogEntry]:
        """Pop the entries that can be applied now: contiguous and <= commit_seq."""
        out: list[LogEntry] = []
        nxt = self.applied_seq + 1
        while nxt <= self.commit_seq and nxt in self._buffer:
            out.append(self._buffer.pop(nxt))
            self.applied_seq = nxt
            nxt += 1
        return out
