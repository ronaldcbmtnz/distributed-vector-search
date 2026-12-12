"""Raft safety invariants, checked on the whole cluster after every step (R-07a, REQ-6.4).

Works on any cluster view with `members`, `nodes` (member → RaftNode), `down` (set of crashed
members) and `applied` (member → list of entries applied by its current incarnation): both the
randomized `Sim` and the scripted `Net` provide them.

- Election Safety: at most one leader per term, ever.
- Log Matching: if two logs hold an entry with the same index and term, the logs are identical up
  to it. Checked inductively: every (index, term) ever seen must always carry the same command
  and follow an entry with the same term. Then equal (index, term) ⇒ equal prefixes.
- Leader Completeness: when a member is first seen as leader of a term, its log holds every
  entry seen committed so far.
- State Machine Safety: no two applications (any member, any incarnation) of the same index
  differ; a committed index never changes its entry.
- Local order: applied <= commit_index <= last_index on every live member.

Any violation raises `InvariantViolation` (an AssertionError) with the tick and the details.
"""

from __future__ import annotations

from typing import Any

from dvs.native.persistence.api import RaftEntry


class InvariantViolation(AssertionError):
    pass


class InvariantChecker:
    def __init__(self, full_every: int = 50) -> None:
        self.full_every = full_every  # every N checks, re-verify whole logs (not only tails)
        self.leaders: dict[int, str] = {}  # term → leader
        self.seen: dict[tuple[int, int], tuple[bytes, int]] = {}  # (index, term) → (cmd, prev term)
        self.committed: dict[int, RaftEntry] = {}
        self.applied_at: dict[int, tuple[str, RaftEntry]] = {}
        self._applied_pos: dict[str, tuple[int, int]] = {}  # member → (id of list, position)
        self._log_checked: dict[str, tuple[int, int, int]] = {}  # member → (index, term, id)
        self._commit_checked: dict[str, tuple[int, int]] = {}  # member → (id of node, index)
        self._complete_checked: set[tuple[int, int]] = set()  # (id of node, term)
        self.checks = 0

    def __call__(self, cluster: Any) -> None:
        self.check(cluster)

    def check(self, cluster: Any, *, full: bool = False) -> None:
        self.checks += 1
        if full or (self.full_every and self.checks % self.full_every == 0):
            self._log_checked.clear()
            self._commit_checked.clear()
        where = f"at tick {getattr(cluster, 'now', '?')} (seed {getattr(cluster, 'seed', '?')})"
        live = [m for m in cluster.members if m not in cluster.down]
        for m in live:
            node = cluster.nodes[m]
            self._local_order(m, node, where)
            self._log_matching(m, node, where)
            self._committed(m, node, where)
        for m in live:  # after commits are recorded: a new leader must hold all of them
            self._election(m, cluster.nodes[m], where)
        for m in cluster.members:
            self._state_machine(m, cluster.applied[m], where)

    # ───────────────────────────── invariants ─────────────────────────────

    def _local_order(self, m: str, node: Any, where: str) -> None:
        if not node.applied <= node.commit_index <= node.log.last_index:
            raise InvariantViolation(
                f"{m}: applied {node.applied} <= commit {node.commit_index} <= last "
                f"{node.log.last_index} broken {where}"
            )

    def _election(self, m: str, node: Any, where: str) -> None:
        if node.role != "leader":
            return
        holder = self.leaders.setdefault(node.term, m)
        if holder != m:
            raise InvariantViolation(
                f"Election Safety: {holder} and {m} lead term {node.term} {where}"
            )
        if (id(node), node.term) in self._complete_checked:
            return
        for index, entry in self.committed.items():  # Leader Completeness, once per term
            if index > node.log.last_index or node.log.entry(index) != entry:
                raise InvariantViolation(
                    f"Leader Completeness: {m}, leader of term {node.term}, lacks committed "
                    f"entry {entry.index}/t{entry.term} {where}"
                )
        self._complete_checked.add((id(node), node.term))

    def _log_matching(self, m: str, node: Any, where: str) -> None:
        log = node.log
        # Re-check only from the last point known unchanged (logs change at the tail).
        start = 1
        prev = self._log_checked.get(m)
        if prev is not None:
            idx, term, ident = prev
            if ident == id(node) and idx <= log.last_index and log.term_at(idx) == term:
                start = idx + 1
        for e in log.slice(start, log.last_index):
            key = (e.index, e.term)
            prev_term = log.term_at(e.index - 1)
            known = self.seen.setdefault(key, (e.command, prev_term))
            if known != (e.command, prev_term):
                raise InvariantViolation(
                    f"Log Matching: {m} holds {e.index}/t{e.term} with a different command or "
                    f"prefix than another log (prev term {prev_term} vs {known[1]}) {where}"
                )
        if log.last_index:
            self._log_checked[m] = (log.last_index, log.last_term, id(node))

    def _committed(self, m: str, node: Any, where: str) -> None:
        ident, done = self._commit_checked.get(m, (id(node), 0))
        if ident != id(node):
            done = 0
        for index in range(done + 1, node.commit_index + 1):
            entry = node.log.entry(index)
            known = self.committed.setdefault(index, entry)
            if known != entry:
                raise InvariantViolation(
                    f"committed index {index} changed: {known.term}->{entry.term} on {m} {where}"
                )
        self._commit_checked[m] = (id(node), max(done, node.commit_index))

    def _state_machine(self, m: str, applied: list[RaftEntry], where: str) -> None:
        ident, pos = self._applied_pos.get(m, (id(applied), 0))
        if ident != id(applied):  # a restart: a new incarnation applies from the start
            pos = 0
        for e in applied[pos:]:
            first = self.applied_at.setdefault(e.index, (m, e))
            if first[1] != e:
                raise InvariantViolation(
                    f"State Machine Safety: index {e.index} applied as t{first[1].term} by "
                    f"{first[0]} and as t{e.term} by {m} {where}"
                )
        self._applied_pos[m] = (id(applied), len(applied))
