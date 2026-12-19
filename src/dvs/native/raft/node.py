"""RaftNode: one member of one Raft group, as a pure synchronous state machine (feature 003).

Inputs: `tick()`, `step(message)`, `propose(command)`, `read_index(ctx)`.
Outputs: a `Ready` batch. The driver MUST execute it in this order and then call `advance()`:

    1. persist: `hard_state`, then `truncate_from`, then `entries` (A5: durable when they return;
       hard state first, so a crash between the calls never leaves log entries of a term the
       persisted hard state does not reach)
    2. send `messages`            (only now: votes and acks depend on step 1, REQ-1.3 / REQ-2.2)
    3. apply `committed` in order (empty commands are the leaders' no-ops: skip them)
    4. serve `read_states` once applied >= index; fail `dropped_reads`
    5. `advance(ready)`

Between `ready()` and `advance()` no other method may be called: the driver queues incoming
events and steps them afterwards (several steps then one `ready()` batches persistence).

Rules beyond Figure 2 of the Raft paper (all from spec 003):
- pre-vote before raising the term (REQ-1.8, 1.9): an isolated member never inflates its term;
- check quorum (REQ-7.5): a leader that hears from no majority for `election_ticks[0]` steps down;
- ReadIndex for linearizable reads (REQ-5.x), after the leader's no-op of its term commits;
- fast backtracking of `next_index` with conflict hints (REQ-3.4);
- a leader counts its own copy of an entry only after `advance()` (it is persisted, REQ-2.2).
"""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal

from dvs.native.persistence.api import HardState, RaftEntry
from dvs.native.raft.config import RaftConfig
from dvs.native.raft.log import RaftLog
from dvs.native.raft.messages import (
    AppendReply,
    AppendRequest,
    Body,
    Message,
    VoteReply,
    VoteRequest,
)

Role = Literal["follower", "pre_candidate", "candidate", "leader"]


class NotLeader(Exception):
    """Proposal or linearizable read on a member that is not the leader (REQ-4.1)."""

    def __init__(self, leader_hint: str | None) -> None:
        super().__init__(f"not the leader (hint: {leader_hint})")
        self.leader_hint = leader_hint


class TooManyPending(Exception):
    """Too many proposals not yet committed in this group (REQ-4.4)."""


@dataclass(frozen=True, slots=True)
class ReadState:
    ctx: object
    index: int  # serve the read once applied >= index


@dataclass(frozen=True, slots=True)
class SoftState:
    role: Role
    leader_id: str | None
    term: int


@dataclass(frozen=True, slots=True)
class RaftEvent:
    """Something worth logging (agreement A8): raft.election_started, raft.truncated, ..."""

    name: str
    fields: Mapping[str, object] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Ready:
    hard_state: HardState | None = None
    truncate_from: int | None = None
    entries: tuple[RaftEntry, ...] = ()
    messages: tuple[Message, ...] = ()
    committed: tuple[RaftEntry, ...] = ()
    read_states: tuple[ReadState, ...] = ()
    dropped_reads: tuple[object, ...] = ()
    soft_state: SoftState | None = None
    events: tuple[RaftEvent, ...] = ()


@dataclass(frozen=True, slots=True)
class RaftStatus:
    node_id: str
    role: Role
    term: int
    voted_for: str | None
    leader_id: str | None
    last_index: int
    commit_index: int
    applied: int
    elections: int


@dataclass(slots=True)
class _ReadRound:
    index: int
    ctxs: list[object]
    acks: set[str]


class RaftNode:
    def __init__(
        self,
        config: RaftConfig,
        rng: random.Random,
        hard_state: HardState,
        entries: Sequence[RaftEntry] = (),
        applied: int = 0,
    ) -> None:
        self.cfg = config
        self._rng = rng
        self.log = RaftLog(entries)
        if self.log.last_term > hard_state.term:
            raise ValueError("log has entries from a term later than the persisted term")
        if not 0 <= applied <= self.log.last_index:
            raise ValueError("applied must be within the log")
        self.term = hard_state.term
        self.voted_for = hard_state.voted_for
        self.role: Role = "follower"
        self.leader_id: str | None = None
        self.commit_index = applied
        self.applied = applied
        self.elections = 0
        # Highest commit index announced by a valid leader to this incarnation (feature 004 uses it
        # to decide when a restarted replica has caught up and may serve reads).
        self.known_commit = 0

        # Durability bookkeeping (what the driver has already persisted).
        self._persisted_hard = hard_state
        self._stable_index = self.log.last_index  # loaded entries are durable
        self._unstable_from = self.log.last_index + 1
        self._pending_truncate: int | None = None
        self._ready_out = False  # a Ready was handed out and not yet advanced

        # Effects accumulated for the next Ready.
        self._outbox: list[Message] = []
        self._read_states: list[ReadState] = []
        self._dropped_reads: list[object] = []
        self._events: list[RaftEvent] = []
        self._last_soft = SoftState(self.role, self.leader_id, self.term)

        # Timers (logical ticks).
        self._elapsed = 0
        self._timeout = 0
        self._ticks_since_leader = config.election_ticks[1]  # a fresh member may elect at once
        self._reset_election_timer()

        # Candidate state.
        self._votes: set[str] = set()

        # Leader state.
        self._next: dict[str, int] = {}
        self._match: dict[str, int] = {}
        self._recent_active: set[str] = set()
        self._heartbeat_elapsed = 0
        self._noop_index = 0
        self._reads_waiting: list[object] = []
        self._read_rounds: dict[int, _ReadRound] = {}
        self._read_seq = 0

    # ───────────────────────────── public API ─────────────────────────────

    @property
    def noop_index(self) -> int:
        """Index of the no-op this member appended when it last became leader (0: never)."""
        return self._noop_index

    @property
    def status(self) -> RaftStatus:
        return RaftStatus(
            self.cfg.node_id,
            self.role,
            self.term,
            self.voted_for,
            self.leader_id,
            self.log.last_index,
            self.commit_index,
            self.applied,
            self.elections,
        )

    def tick(self) -> None:
        self._check_not_in_ready()
        self._elapsed += 1
        if self.role == "leader":
            self._ticks_since_leader = 0
            self._heartbeat_elapsed += 1
            if self._heartbeat_elapsed >= self.cfg.heartbeat_ticks:
                self._heartbeat_elapsed = 0
                self._broadcast_append()
            if self.cfg.check_quorum and self._elapsed >= self.cfg.election_ticks[0]:
                self._elapsed = 0
                active = len(self._recent_active) + 1  # + itself
                self._recent_active = set()
                if active < self.cfg.quorum:
                    self._become_follower(self.term, None, reason="check_quorum")
            return
        self._ticks_since_leader += 1
        if self._elapsed >= self._timeout:
            if self.cfg.pre_vote:
                self._start_pre_vote()
            else:
                self._start_election()

    def step(self, msg: Message) -> None:
        self._check_not_in_ready()
        if msg.dst != self.cfg.node_id or msg.src not in self.cfg.peers:
            return  # not for this member: ignore (never trust the network to route right)
        body = msg.body
        if body.term > self.term and not self._keeps_term(body):
            leader = msg.src if isinstance(body, AppendRequest) else None
            self._become_follower(body.term, leader)
        if isinstance(body, VoteRequest):
            self._on_vote_request(msg.src, body)
        elif isinstance(body, VoteReply):
            self._on_vote_reply(msg.src, body)
        elif isinstance(body, AppendRequest):
            self._on_append_request(msg.src, body)
        else:
            self._on_append_reply(msg.src, body)

    def propose(self, command: bytes) -> tuple[int, int]:
        """Append `command` to the leader's log. Returns (index, term) to track its outcome."""
        self._check_not_in_ready()
        if self.role != "leader":
            raise NotLeader(self.leader_id)
        if self.log.last_index - self.commit_index >= self.cfg.max_uncommitted:
            raise TooManyPending(f"{self.log.last_index - self.commit_index} uncommitted")
        entry = self._append_own(command)
        self._broadcast_append()
        return entry.index, entry.term

    def read_index(self, ctx: object) -> None:
        """Start a linearizable read. The answer comes as a ReadState (or a dropped read)."""
        self._check_not_in_ready()
        if self.role != "leader":
            raise NotLeader(self.leader_id)
        self._reads_waiting.append(ctx)
        self._flush_reads()

    def has_ready(self) -> bool:
        return bool(
            self._persisted_hard != self._hard_state()
            or self._pending_truncate is not None
            or self._unstable_from <= self.log.last_index
            or self._outbox
            or self.commit_index > self.applied
            or self._read_states
            or self._dropped_reads
            or self._events
            or self._soft_state() != self._last_soft
        )

    def ready(self) -> Ready:
        self._check_not_in_ready()
        hard = self._hard_state()
        soft = self._soft_state()
        rd = Ready(
            hard_state=hard if hard != self._persisted_hard else None,
            truncate_from=self._pending_truncate,
            entries=self.log.slice(self._unstable_from, self.log.last_index),
            messages=tuple(self._outbox),
            committed=self.log.slice(self.applied + 1, self.commit_index),
            read_states=tuple(self._read_states),
            dropped_reads=tuple(self._dropped_reads),
            soft_state=soft if soft != self._last_soft else None,
            events=tuple(self._events),
        )
        self._outbox.clear()
        self._read_states.clear()
        self._dropped_reads.clear()
        self._events.clear()
        self._last_soft = soft
        self._ready_out = True
        return rd

    def advance(self, rd: Ready) -> None:
        """The driver persisted, sent and applied `rd` (in that order)."""
        if not self._ready_out:
            raise RuntimeError("advance() without a pending ready()")
        self._ready_out = False
        if rd.hard_state is not None:
            self._persisted_hard = rd.hard_state
        if rd.truncate_from is not None:
            self._pending_truncate = None
        if rd.entries:
            self._stable_index = rd.entries[-1].index
            self._unstable_from = self._stable_index + 1
        if rd.committed:
            self.applied = rd.committed[-1].index
        if self.role == "leader":
            self._maybe_commit()  # its own copy now counts (REQ-2.2)

    # ───────────────────────────── elections ─────────────────────────────

    def _start_pre_vote(self) -> None:
        self.role = "pre_candidate"
        self.leader_id = None
        self._votes = {self.cfg.node_id}
        self._reset_election_timer()
        self._event("raft.pre_vote_started", term=self.term + 1)
        if len(self._votes) >= self.cfg.quorum:
            self._start_election()
            return
        req = VoteRequest(
            self.term + 1, self.cfg.node_id, self.log.last_index, self.log.last_term, True
        )
        for p in self.cfg.peers:
            self._send(p, req)

    def _start_election(self) -> None:
        self.role = "candidate"
        self.term += 1
        self.voted_for = self.cfg.node_id
        self.leader_id = None
        self.elections += 1
        self._votes = {self.cfg.node_id}
        self._reset_election_timer()
        self._event("raft.election_started", term=self.term)
        if len(self._votes) >= self.cfg.quorum:
            self._become_leader()
            return
        req = VoteRequest(self.term, self.cfg.node_id, self.log.last_index, self.log.last_term)
        for p in self.cfg.peers:
            self._send(p, req)

    def _on_vote_request(self, src: str, req: VoteRequest) -> None:
        up_to_date = self.log.is_up_to_date(req.last_log_index, req.last_log_term)
        if req.pre_vote:
            # Granted only if a real election by this candidate could win now (REQ-1.9).
            heard_leader = self._ticks_since_leader < self.cfg.election_ticks[0]
            grant = req.term > self.term and up_to_date and not heard_leader
            self._send(src, VoteReply(req.term if grant else self.term, grant, True))
            return
        if req.term < self.term:
            self._send(src, VoteReply(self.term, False))
            return
        grant = self.voted_for in (None, req.candidate_id) and up_to_date
        if grant:
            self.voted_for = req.candidate_id  # persisted in the same Ready as the reply
            self._reset_election_timer()
            self._event("raft.vote_granted", term=self.term, candidate=req.candidate_id)
        self._send(src, VoteReply(self.term, grant))

    def _on_vote_reply(self, src: str, rep: VoteReply) -> None:
        if rep.pre_vote:
            if self.role == "pre_candidate" and rep.vote_granted and rep.term == self.term + 1:
                self._votes.add(src)
                if len(self._votes) >= self.cfg.quorum:
                    self._start_election()
            return
        if self.role == "candidate" and rep.term == self.term and rep.vote_granted:
            self._votes.add(src)
            if len(self._votes) >= self.cfg.quorum:
                self._become_leader()

    def _become_leader(self) -> None:
        self.role = "leader"
        self.leader_id = self.cfg.node_id
        self._next = dict.fromkeys(self.cfg.peers, self.log.last_index + 1)
        self._match = dict.fromkeys(self.cfg.peers, 0)
        self._recent_active = set()
        self._elapsed = 0
        self._heartbeat_elapsed = 0
        self._ticks_since_leader = 0
        self._event("raft.leader_elected", term=self.term, last_index=self.log.last_index)
        self._noop_index = self._append_own(b"").index  # REQ-2.6
        self._broadcast_append()

    def _become_follower(self, term: int, leader: str | None, reason: str = "higher_term") -> None:
        was_leader = self.role == "leader"
        if was_leader:
            self._event("raft.stepped_down", reason=reason, term=self.term, new_term=term)
        if term > self.term:
            self.term = term
            self.voted_for = None
        self.role = "follower"
        self.leader_id = leader
        self._votes = set()
        self._reset_election_timer()
        if was_leader:
            self._dropped_reads.extend(self._reads_waiting)
            for rnd in self._read_rounds.values():
                self._dropped_reads.extend(rnd.ctxs)
            self._reads_waiting = []
            self._read_rounds = {}
            self._next = {}
            self._match = {}

    def _keeps_term(self, body: Body) -> bool:
        """Pre-vote traffic never makes the receiver adopt a higher term (REQ-1.9), except a
        rejection: it carries a real, higher term that the candidate must adopt."""
        if isinstance(body, VoteRequest):
            return body.pre_vote
        if isinstance(body, VoteReply):
            return body.pre_vote and body.vote_granted
        return False

    # ───────────────────────────── replication ─────────────────────────────

    def _append_own(self, command: bytes) -> RaftEntry:
        entry = RaftEntry(self.log.last_index + 1, self.term, command)
        self.log.append([entry])
        return entry

    def _broadcast_append(self, read_ctx: int = 0) -> None:
        for p in self.cfg.peers:
            self._send_append(p, read_ctx)

    def _send_append(self, peer: str, read_ctx: int = 0) -> None:
        if not read_ctx and self._read_rounds:
            # A heartbeat (or any append without a round of its own) carries the latest pending
            # ReadIndex round: it was sent after that round started, so its reply proves the
            # leadership that round needs (REQ-5.1). Without this, a lost reply left an isolated
            # strong read waiting until its deadline whenever every live follower was needed.
            read_ctx = max(self._read_rounds)
        nxt = self._next[peer]
        prev = nxt - 1
        batch = self.log.slice(nxt, self.log.last_index, self.cfg.max_entries_per_append)
        req = AppendRequest(
            self.term,
            self.cfg.node_id,
            prev,
            self.log.term_at(prev),
            batch,
            self.commit_index,
            read_ctx,
        )
        if batch:
            self._next[peer] = batch[-1].index + 1  # optimistic; a rejection moves it back
        self._send(peer, req)

    def _on_append_request(self, src: str, req: AppendRequest) -> None:
        if req.term < self.term:
            self._send(src, AppendReply(self.term, False, read_ctx=req.read_ctx))
            return
        # Same term: a candidate or pre-candidate learns that a leader exists (REQ-1.1).
        if self.role != "follower" or self.leader_id != src:
            self._become_follower(req.term, src)
        self._reset_election_timer()
        self._ticks_since_leader = 0
        self.known_commit = max(self.known_commit, req.leader_commit)

        if not self._matches_prev(req.prev_log_index, req.prev_log_term):
            if req.prev_log_index > self.log.last_index:
                self._reject(src, req, self.log.last_index + 1, 0)
                return
            prev_term = self.log.term_at(req.prev_log_index)
            first = self.log.first_index_of_term(prev_term)
            self._reject(src, req, first if first is not None else req.prev_log_index, prev_term)
            return

        for i, e in enumerate(req.entries):
            if e.index <= self.log.last_index:
                if self.log.term_at(e.index) == e.term:
                    continue  # already have it (duplicate or reordered message)
                self._truncate(e.index)
            self.log.append(req.entries[i:])
            break
        match = req.prev_log_index + len(req.entries)
        # An old, reordered message can carry a smaller match: commit never moves back.
        self.commit_index = max(self.commit_index, min(req.leader_commit, match))
        self._send(src, AppendReply(self.term, True, match, read_ctx=req.read_ctx))

    def _matches_prev(self, index: int, term: int) -> bool:
        """AppendEntries consistency check: this log holds (index, term) (REQ-3.1)."""
        return index <= self.log.last_index and self.log.term_at(index) == term

    def _reject(
        self, src: str, req: AppendRequest, conflict_index: int, conflict_term: int
    ) -> None:
        self._event(
            "raft.append_rejected",
            term=self.term,
            prev_log_index=req.prev_log_index,
            conflict_index=conflict_index,
        )
        self._send(
            src,
            AppendReply(
                self.term,
                False,
                conflict_index=conflict_index,
                conflict_term=conflict_term,
                read_ctx=req.read_ctx,
            ),
        )

    def _truncate(self, index: int) -> None:
        # A committed entry is never removed (REQ-3.5): if it happened, it would be a safety bug.
        assert index > self.commit_index, f"truncating committed index {index}"
        self._event("raft.truncated", term=self.term, from_index=index, last=self.log.last_index)
        self.log.truncate_from(index)
        if index <= self._stable_index:
            self._pending_truncate = (
                index if self._pending_truncate is None else min(index, self._pending_truncate)
            )
            self._stable_index = index - 1
        self._unstable_from = min(self._unstable_from, index)

    def _on_append_reply(self, src: str, rep: AppendReply) -> None:
        if self.role != "leader" or rep.term != self.term:
            return  # stale reply (lower term); a higher term was handled in step()
        self._recent_active.add(src)
        if rep.read_ctx:
            self._ack_read(src, rep.read_ctx)
        if rep.success:
            if rep.match_index > self._match[src]:
                self._match[src] = rep.match_index
            self._next[src] = max(self._next[src], self._match[src] + 1)
            self._maybe_commit()
            if self._next[src] <= self.log.last_index:
                self._send_append(src)  # keep feeding a follower that is behind (REQ-3.3)
            return
        self._next[src] = max(self._backtrack(rep, self._next[src]), self._match[src] + 1)
        self._send_append(src)

    def _backtrack(self, rep: AppendReply, current_next: int) -> int:
        """New next_index after a rejection, jumping whole terms (REQ-3.4)."""
        if rep.conflict_term:
            last = self.log.last_index_of_term(rep.conflict_term)
            target = last + 1 if last is not None else rep.conflict_index
        else:
            target = rep.conflict_index
        # Always move back, so every rejection makes progress (the caller keeps it above match).
        return max(min(target, current_next - 1), 1)

    def _maybe_commit(self) -> None:
        copies = sorted([self._stable_index, *self._match.values()], reverse=True)
        n = copies[self.cfg.quorum - 1]
        # Only entries of the current term are committed by counting (REQ-2.3, Figure 8).
        if n > self.commit_index and self.log.term_at(n) == self.term:
            self.commit_index = n
            self._flush_reads()

    # ───────────────────────────── ReadIndex ─────────────────────────────

    def _flush_reads(self) -> None:
        if self.role != "leader" or not self._reads_waiting:
            return
        if self.commit_index < self._noop_index:
            return  # wait until an entry of this term commits (REQ-5.2)
        ctxs, self._reads_waiting = self._reads_waiting, []
        if self.cfg.quorum == 1:
            self._read_states.extend(ReadState(c, self.commit_index) for c in ctxs)
            return
        self._read_seq += 1
        self._read_rounds[self._read_seq] = _ReadRound(self.commit_index, ctxs, {self.cfg.node_id})
        self._broadcast_append(read_ctx=self._read_seq)

    def _ack_read(self, src: str, seq: int) -> None:
        # A reply to round `seq` proves leadership after every round <= seq started (REQ-5.1).
        for s in sorted(self._read_rounds):
            if s > seq:
                break
            self._read_rounds[s].acks.add(src)
        ready = [s for s in sorted(self._read_rounds) if s <= seq]
        if ready and len(self._read_rounds[ready[-1]].acks) >= self.cfg.quorum:
            for s in ready:
                rnd = self._read_rounds.pop(s)
                self._read_states.extend(ReadState(c, rnd.index) for c in rnd.ctxs)

    # ───────────────────────────── helpers ─────────────────────────────

    def _send(self, dst: str, body: Body) -> None:
        self._outbox.append(Message(self.cfg.node_id, dst, body))

    def _event(self, name: str, **fields: object) -> None:
        self._events.append(RaftEvent(name, {"node_id": self.cfg.node_id, **fields}))

    def _reset_election_timer(self) -> None:
        self._elapsed = 0
        lo, hi = self.cfg.election_ticks
        self._timeout = self._rng.randrange(lo, hi)

    def _hard_state(self) -> HardState:
        return HardState(self.term, self.voted_for)

    def _soft_state(self) -> SoftState:
        return SoftState(self.role, self.leader_id, self.term)

    def _check_not_in_ready(self) -> None:
        if self._ready_out:
            raise RuntimeError("call advance() before feeding new events")
