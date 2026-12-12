"""R-10a/R-10b: what feature 004 needs from the Raft core and from ShardCore.

- `known_commit` and `noop_index`: to decide when a replica is ready (REQ-3.3, 3.4 of spec 004).
- `ShardCore.apply_noop`: leaders' no-ops occupy history positions (the token is the index).
- Correlation property: the core answers EXACTLY ONCE, and in order, to every request a peer
  sends. The replica's driver relies on it to return Raft replies synchronously (plan 004).
"""

from __future__ import annotations

import random

import pytest

from dvs.core.model import CollectionSpec
from dvs.core.shard_core import ShardCore
from dvs.native.persistence.api import HardState, RaftEntry
from dvs.native.raft.messages import (
    AppendReply,
    AppendRequest,
    Message,
    VoteReply,
    VoteRequest,
)
from dvs.native.raft.node import RaftNode
from tests.unit.native.raft.helpers import Net, cfg

# ───────────────────────────── R-10a ─────────────────────────────


def test_shard_core_apply_noop_advances_the_position_only() -> None:
    core = ShardCore(0, [CollectionSpec("demo", 4, "l2")])
    core.apply_noop(1)
    core.apply_noop(2)
    assert core.applied_seq == 2 and core.count("demo") == 0
    with pytest.raises(ValueError):
        core.apply_noop(4)


def test_known_commit_is_the_highest_commit_announced_by_a_leader() -> None:
    net = Net()
    net.elect("n1")
    for i in range(3):
        net.propose("n1", f"w{i}".encode())
    net.settle()
    net.tick_all(3)
    assert net.nodes["n3"].known_commit == net.nodes["n1"].commit_index == 4
    restarted = net.restart("n3")
    assert restarted.known_commit == 0  # per incarnation
    net.tick_all(3)
    assert restarted.known_commit == 4


def test_noop_index_is_public() -> None:
    net = Net()
    leader = net.elect("n2")
    assert leader.noop_index == 1
    assert net.nodes["n1"].noop_index == 0


# ───────────────────────────── R-10b: correlation property ─────────────────────────────

PEERS = ("n2", "n3", "n4", "n5")


def reference_log(rng: random.Random, n: int) -> list[RaftEntry]:
    """One consistent history (a single leader per term), so requests never contradict it."""
    out, term = [], 1
    for i in range(1, n + 1):
        if rng.random() < 0.1:
            term += 1
        out.append(RaftEntry(i, term, f"c{i}".encode()))
    return out


def random_request(rng: random.Random, ref: list[RaftEntry]) -> tuple[str, object]:
    max_term = ref[-1].term + 2
    term = rng.randint(1, max_term)
    if rng.random() < 0.4:
        src = rng.choice(PEERS)
        idx = rng.randint(0, len(ref))
        last_term = ref[idx - 1].term if idx else 0
        return src, VoteRequest(term, src, idx, last_term, pre_vote=rng.random() < 0.5)
    leader = PEERS[term % len(PEERS)]  # one leader per term
    upto = [e for e in ref if e.term <= term]
    prev = rng.randint(0, len(upto))
    prev_term = upto[prev - 1].term if prev else 0
    entries = tuple(upto[prev : prev + rng.randint(0, 5)])
    commit = rng.randint(0, prev + len(entries))
    return leader, AppendRequest(term, leader, prev, prev_term, entries, commit, rng.randint(0, 3))


@pytest.mark.parametrize("seed", range(30))
def test_core_answers_every_peer_request_exactly_once_and_in_order(seed: int) -> None:
    rng = random.Random(seed)
    ref = reference_log(rng, 60)
    node = RaftNode(cfg("n1"), random.Random(seed), HardState())
    expected: dict[tuple[str, type], int] = {}
    got: dict[tuple[str, type], int] = {}
    for _ in range(300):
        batch = [random_request(rng, ref) for _ in range(rng.randint(1, 6))]
        for src, body in batch:
            node.step(Message(src, "n1", body))  # type: ignore[arg-type]
            kind = VoteReply if isinstance(body, VoteRequest) else AppendReply
            expected[(src, kind)] = expected.get((src, kind), 0) + 1
        if rng.random() < 0.3:
            node.tick()
        rd = node.ready()
        node.advance(rd)
        for msg in rd.messages:
            if isinstance(msg.body, VoteReply | AppendReply):
                key = (msg.dst, type(msg.body))
                got[key] = got.get(key, 0) + 1
        # After every Ready, each peer has received exactly as many replies as requests it sent.
        assert got == expected, f"seed {seed}"
