"""Deterministic network simulation for the Raft core (R-06a, REQ-6.1 and REQ-6.3).

Everything that varies comes from ONE seeded generator: message delays (in ticks), losses,
duplicates and the members' election timeouts. The same seed always produces the same run, so
a failure is reproduced by re-running its seed (no sleeps, no threads, no wall clock).

Each logical tick:
  1. every live member gets `tick()`;
  2. messages due at this tick are delivered, in (due tick, send order) order — a message whose
     link is cut (partition) or whose destination is down is dropped at delivery time;
  3. every live member runs the driver contract on its pending `Ready`s: persist to its
     `MemoryLogStore`, enqueue messages (each lost / duplicated / delayed at random), apply,
     resolve proposals, advance;
  4. observers (e.g. the invariant checker of R-07a) look at the whole cluster.

A crash discards the `RaftNode` and keeps only its store (what was persisted); a restart builds a
new `RaftNode` from `store.load()` with `applied = 0`, exactly as a real process would.
"""

from __future__ import annotations

import heapq
import random
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

from dvs.native.persistence.api import RaftEntry
from dvs.native.raft.memory_store import MemoryLogStore
from dvs.native.raft.messages import Message
from dvs.native.raft.node import NotLeader, RaftEvent, RaftNode, Ready, TooManyPending
from dvs.native.raft.proposals import ProposalTracker, Resolution
from tests.unit.native.raft.helpers import MEMBERS, cfg
from tests.unit.native.raft.invariants import InvariantChecker

Observer = Callable[["Sim"], None]


@dataclass(order=True)
class _InFlight:
    due: int
    seq: int
    msg: Message = field(compare=False)


@dataclass(frozen=True)
class TickedEvent:
    tick: int
    event: RaftEvent


class Sim:
    def __init__(
        self,
        members: Iterable[str] = MEMBERS,
        *,
        seed: int = 0,
        delay: tuple[int, int] = (1, 3),
        loss: float = 0.0,
        duplicate: float = 0.0,
        check: bool = True,
        **raft: object,
    ) -> None:
        self.members = tuple(members)
        self.seed = seed
        self.rng = random.Random(seed)
        self.delay = delay
        self.loss = loss
        self.duplicate = duplicate
        self.raft = raft
        self.now = 0
        self._queue: list[_InFlight] = []
        self._seq = 0
        self.stores = {m: MemoryLogStore() for m in self.members}
        self.nodes: dict[str, RaftNode] = {}
        self.trackers: dict[str, ProposalTracker] = {}
        self.down: set[str] = set()
        self.blocked: set[frozenset[str]] = set()
        self.observers: list[Observer] = []
        self.events: list[TickedEvent] = []
        self.outcomes: dict[str, list[Resolution]] = {m: [] for m in self.members}
        # What each member applied, per incarnation (reset on restart) and over its whole life.
        self.applied: dict[str, list[RaftEntry]] = {m: [] for m in self.members}
        self.applied_ever: dict[str, dict[int, RaftEntry]] = {m: {} for m in self.members}
        self.delivered = 0
        self.dropped = 0
        for m in self.members:
            self._start(m)
        # Every simulated run checks the Raft invariants after every tick (R-07a).
        self.checker = InvariantChecker() if check else None
        if self.checker is not None:
            self.observers.append(self.checker)

    # ───────────────────────────── lifecycle ─────────────────────────────

    def _start(self, m: str) -> None:
        hard, entries = self.stores[m].load()
        rng = random.Random(self.rng.getrandbits(64))
        self.nodes[m] = RaftNode(cfg(m, self.members, **self.raft), rng, hard, entries)
        self.trackers[m] = ProposalTracker()
        self.applied[m] = []

    def crash(self, m: str) -> None:
        self.down.add(m)

    def restart(self, m: str) -> None:
        self.down.discard(m)
        self._start(m)

    # ───────────────────────────── network ─────────────────────────────

    def partition(self, *groups: Iterable[str]) -> None:
        self.blocked.clear()
        sets = [set(g) for g in groups]
        for i, a in enumerate(sets):
            for b in sets[i + 1 :]:
                self.blocked.update(frozenset((x, y)) for x in a for y in b)

    def isolate(self, m: str) -> None:
        self.blocked.update(frozenset((m, o)) for o in self.members if o != m)

    def heal(self) -> None:
        self.blocked.clear()

    def can_talk(self, a: str, b: str) -> bool:
        return a not in self.down and b not in self.down and frozenset((a, b)) not in self.blocked

    def _enqueue(self, msg: Message) -> None:
        if self.rng.random() < self.loss:
            self.dropped += 1
            return
        copies = 2 if self.rng.random() < self.duplicate else 1
        for _ in range(copies):
            self._seq += 1
            due = self.now + self.rng.randint(*self.delay)
            heapq.heappush(self._queue, _InFlight(due, self._seq, msg))

    # ───────────────────────────── driver ─────────────────────────────

    def _drive(self, m: str) -> None:
        node = self.nodes[m]
        while node.has_ready():
            rd = node.ready()
            self._execute(m, rd)
            node.advance(rd)

    def _execute(self, m: str, rd: Ready) -> None:
        store = self.stores[m]
        if rd.hard_state is not None:  # same order as the real driver (ShardReplica._persist)
            store.save_hard_state(rd.hard_state)
        if rd.truncate_from is not None:
            store.truncate_from(rd.truncate_from)
        store.append(rd.entries)
        for msg in rd.messages:
            self._enqueue(msg)
        for e in rd.committed:
            self.applied[m].append(e)
            self.applied_ever[m][e.index] = e
        self.outcomes[m].extend(self.trackers[m].resolve(rd))
        self.events.extend(TickedEvent(self.now, e) for e in rd.events)

    # ───────────────────────────── time ─────────────────────────────

    def step(self) -> None:
        self.now += 1
        live = [m for m in self.members if m not in self.down]
        for m in live:
            self.nodes[m].tick()
        while self._queue and self._queue[0].due <= self.now:
            msg = heapq.heappop(self._queue).msg
            # A message already sent still arrives if its sender crashed meanwhile (that is
            # more adversarial than dropping it); a cut link or a dead receiver drops it.
            if msg.dst not in self.down and frozenset((msg.src, msg.dst)) not in self.blocked:
                self.nodes[msg.dst].step(msg)
                self.delivered += 1
            else:
                self.dropped += 1
        for m in live:
            self._drive(m)
        for observe in self.observers:
            observe(self)

    def run(self, ticks: int, until: Callable[[Sim], bool] | None = None) -> int:
        """Run up to `ticks` ticks; stop early when `until(self)` holds. Returns ticks run."""
        for i in range(ticks):
            self.step()
            if until is not None and until(self):
                return i + 1
        return ticks

    # ───────────────────────────── clients ─────────────────────────────

    def propose(self, m: str, command: bytes) -> tuple[int, int] | None:
        """Propose on `m` if it is a live leader with room; None otherwise (like a refused RPC)."""
        if m in self.down:
            return None
        try:
            index, term = self.nodes[m].propose(command)
        except (NotLeader, TooManyPending):
            return None
        self.trackers[m].add(index, term)
        self._drive(m)
        return index, term

    def propose_to_leader(self, command: bytes) -> tuple[str, int, int] | None:
        m = self.leader()
        if m is None:
            return None
        ticket = self.propose(m, command)
        return None if ticket is None else (m, *ticket)

    # ───────────────────────────── views ─────────────────────────────

    def live(self) -> list[str]:
        return [m for m in self.members if m not in self.down]

    def leader(self) -> str | None:
        """The live leader with the highest term (a stale one may coexist with a lower term)."""
        leaders = [m for m in self.live() if self.nodes[m].role == "leader"]
        return max(leaders, key=lambda m: self.nodes[m].term) if leaders else None

    def commands(self, m: str) -> list[bytes]:
        return [e.command for e in self.applied[m] if e.command]

    def confirmed(self) -> set[bytes]:
        """Commands whose proposal was reported COMMITTED to some (simulated) client."""
        out: set[bytes] = set()
        for m in self.members:
            for r in self.outcomes[m]:
                if r.outcome == "committed":
                    out.add(self.applied_ever[m][r.index].command)
        return out

    def event_count(self, name: str, since: int = 0, members: Iterable[str] | None = None) -> int:
        who = set(members) if members is not None else set(self.members)
        return sum(
            1
            for te in self.events
            if te.tick >= since and te.event.name == name and te.event.fields["node_id"] in who
        )
