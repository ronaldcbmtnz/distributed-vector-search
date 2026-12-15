"""Small harness for scripted Raft tests: synchronous delivery, manual control of every step.

`Net` implements the driver contract of plan 003 (persist → send → apply → advance) with
`MemoryLogStore`s. It is NOT the randomized simulation of R-06: here the test decides exactly
which messages arrive, so each test reads like the scenario it checks.
"""

from __future__ import annotations

import random
from collections.abc import Callable, Iterable

from dvs.native.persistence.api import HardState, RaftEntry
from dvs.native.raft.config import RaftConfig
from dvs.native.raft.memory_store import MemoryLogStore
from dvs.native.raft.messages import Message, VoteReply
from dvs.native.raft.node import RaftEvent, RaftNode, ReadState, Ready
from dvs.native.raft.proposals import ProposalTracker, Resolution

MEMBERS = ("n1", "n2", "n3", "n4", "n5")


def cfg(node_id: str, members: Iterable[str] = MEMBERS, **kw: object) -> RaftConfig:
    peers = tuple(m for m in members if m != node_id)
    return RaftConfig(node_id, peers, **kw)  # type: ignore[arg-type]


def log_of(*terms: int) -> list[RaftEntry]:
    return [RaftEntry(i, t, f"c{i}".encode()) for i, t in enumerate(terms, start=1)]


class Net:
    def __init__(
        self,
        members: Iterable[str] = MEMBERS,
        *,
        seed: int = 1,
        logs: dict[str, list[RaftEntry]] | None = None,
        terms: dict[str, int] | None = None,
        **config: object,
    ) -> None:
        self.members = tuple(members)
        self.config = config
        self.seed = seed
        self.stores: dict[str, MemoryLogStore] = {}
        self.nodes: dict[str, RaftNode] = {}
        self.applied: dict[str, list[RaftEntry]] = {m: [] for m in self.members}
        self.reads: dict[str, list[ReadState]] = {m: [] for m in self.members}
        self.dropped: dict[str, list[object]] = {m: [] for m in self.members}
        self.events: list[RaftEvent] = []
        self.trackers: dict[str, ProposalTracker] = {}
        self.outcomes: dict[str, list[Resolution]] = {m: [] for m in self.members}
        self.down: set[str] = set()
        self.blocked: set[frozenset[str]] = set()  # pairs that cannot talk
        self.observers: list[Callable[[Net], None]] = []  # e.g. the invariant checker
        for m in self.members:
            store = MemoryLogStore()
            entries = (logs or {}).get(m, [])
            store.append(entries)
            term = (terms or {}).get(m, entries[-1].term if entries else 0)
            store.save_hard_state(HardState(term, None))
            self.stores[m] = store
            self.restart(m)

    # ── lifecycle ──
    def restart(self, m: str) -> RaftNode:
        hard, entries = self.stores[m].load()
        rng = random.Random(f"{self.seed}-{m}-{len(self.events)}")
        self.nodes[m] = RaftNode(cfg(m, self.members, **self.config), rng, hard, entries)
        self.applied[m] = []
        self.trackers[m] = ProposalTracker()  # in-flight proposals die with the process
        self.down.discard(m)
        return self.nodes[m]

    def crash(self, m: str) -> None:
        self.down.add(m)

    # ── network ──
    def isolate(self, m: str) -> None:
        for o in self.members:
            if o != m:
                self.blocked.add(frozenset((m, o)))

    def partition(self, *groups: Iterable[str]) -> None:
        sets = [set(g) for g in groups]
        for i, a in enumerate(sets):
            for b in sets[i + 1 :]:
                for x in a:
                    for y in b:
                        self.blocked.add(frozenset((x, y)))

    def heal(self) -> None:
        self.blocked.clear()

    def can_talk(self, a: str, b: str) -> bool:
        return a not in self.down and b not in self.down and frozenset((a, b)) not in self.blocked

    # ── driver contract ──
    def process(self, m: str) -> Ready | None:
        """Run one Ready of `m`: persist, (collect) messages, apply, advance."""
        node = self.nodes[m]
        if m in self.down or not node.has_ready():
            return None
        rd = node.ready()
        store = self.stores[m]
        if rd.hard_state is not None:  # same order as the real driver (ShardReplica._persist)
            store.save_hard_state(rd.hard_state)
        if rd.truncate_from is not None:
            store.truncate_from(rd.truncate_from)
        store.append(rd.entries)
        self.applied[m].extend(rd.committed)
        self.outcomes[m].extend(self.trackers[m].resolve(rd))
        self.reads[m].extend(rd.read_states)
        self.dropped[m].extend(rd.dropped_reads)
        self.events.extend(rd.events)
        node.advance(rd)
        for observe in self.observers:
            observe(self)
        return rd

    def flush(self, m: str) -> list[Message]:
        out: list[Message] = []
        while (rd := self.process(m)) is not None:
            out.extend(rd.messages)
        return out

    def deliver(
        self, msgs: Iterable[Message], keep: Callable[[Message], bool] | None = None
    ) -> int:
        n = 0
        for msg in msgs:
            if self.can_talk(msg.src, msg.dst) and (keep is None or keep(msg)):
                self.nodes[msg.dst].step(msg)
                n += 1
        return n

    def settle(
        self, keep: Callable[[Message], bool] | None = None, max_rounds: int = 10_000
    ) -> None:
        """Process and deliver until nothing is left (in member order: deterministic)."""
        for _ in range(max_rounds):
            msgs: list[Message] = []
            for m in self.members:
                msgs.extend(self.flush(m))
            if not msgs:
                return
            self.deliver(msgs, keep)
        raise AssertionError("network did not settle")

    def propose(self, m: str, command: bytes) -> tuple[int, int]:
        """Propose on `m` and track its outcome, as the real driver will (REQ-4.2, 4.3)."""
        index, term = self.nodes[m].propose(command)
        self.trackers[m].add(index, term)
        return index, term

    def outcome(self, m: str, index: int) -> str | None:
        found = [r.outcome for r in self.outcomes[m] if r.index == index]
        return found[-1] if found else None

    def tick(self, m: str, n: int = 1) -> None:
        for _ in range(n):
            if m not in self.down:
                self.nodes[m].tick()

    def tick_all(self, n: int = 1, keep: Callable[[Message], bool] | None = None) -> None:
        for _ in range(n):
            for m in self.members:
                self.tick(m)
            self.settle(keep)

    def elect(self, m: str) -> RaftNode:
        """Let `m` time out (others do not tick) and settle: it becomes leader if it can."""
        node = self.nodes[m]
        for _ in range(node.cfg.election_ticks[1] + 1):
            self.tick(m)
            if node.role != "follower":
                break
        self.settle()
        return node

    def leader(self) -> str | None:
        leaders = [m for m in self.members if m not in self.down and self.nodes[m].role == "leader"]
        assert len(leaders) <= 1 or len({self.nodes[x].term for x in leaders}) == len(leaders)
        return max(leaders, key=lambda x: self.nodes[x].term) if leaders else None

    def commands(self, m: str) -> list[bytes]:
        return [e.command for e in self.applied[m] if e.command]

    def event_names(self) -> list[str]:
        return [e.name for e in self.events]


def force_leader(node: RaftNode) -> list[Ready]:
    """Make an isolated `node` leader by feeding it granted (pre-)votes from its peers."""
    readies: list[Ready] = []

    def run() -> None:
        while node.has_ready():
            rd = node.ready()
            readies.append(rd)
            node.advance(rd)

    while node.role == "follower":
        node.tick()
    run()
    peers = node.cfg.peers
    if node.role == "pre_candidate":
        for p in peers:
            node.step(Message(p, node.cfg.node_id, VoteReply(node.term + 1, True, True)))
            if node.role != "pre_candidate":
                break
    run()
    for p in peers:
        if node.role == "leader":
            break
        node.step(Message(p, node.cfg.node_id, VoteReply(node.term, True)))
    run()
    assert node.role == "leader"
    return readies
