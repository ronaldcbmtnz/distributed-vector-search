"""R-05a–c: replication, reconciliation, commit rule and fast backtracking (REQ-2.x, REQ-3.x)."""

from __future__ import annotations

import random

from dvs.native.persistence.api import HardState
from dvs.native.raft.messages import AppendReply, AppendRequest, Message
from dvs.native.raft.node import RaftNode
from tests.unit.native.raft.helpers import Net, cfg, force_leader, log_of


def propose_n(net: Net, leader: str, n: int, prefix: str = "w") -> list[bytes]:
    cmds = [f"{prefix}{i}".encode() for i in range(n)]
    for c in cmds:
        net.nodes[leader].propose(c)
    return cmds


def test_proposals_are_committed_and_applied_identically_everywhere() -> None:
    net = Net()
    net.elect("n1")
    cmds = propose_n(net, "n1", 20)
    net.settle()
    net.tick_all(3)  # heartbeats carry the new commit index to the followers
    for m in net.members:
        assert net.commands(m) == cmds
        assert net.nodes[m].commit_index == 21  # no-op + 20
    assert [e.index for e in net.applied["n3"]] == list(range(1, 22))  # in order, no gaps


def test_new_leader_appends_a_noop_of_its_term() -> None:
    net = Net()
    leader = net.elect("n2")
    entry = leader.log.entry(1)
    assert (entry.term, entry.command) == (1, b"")


def test_follower_that_missed_everything_catches_up_without_new_writes() -> None:
    net = Net()
    net.elect("n1")
    net.isolate("n5")
    cmds = propose_n(net, "n1", 30)
    net.settle()
    net.heal()
    net.tick_all(10)  # only heartbeats: no new proposals (REQ-3.3)
    assert net.commands("n5") == cmds


def test_follower_with_gaps_converges() -> None:
    net = Net()
    net.elect("n1")
    for i in range(10):
        net.nodes["n1"].propose(f"x{i}".encode())
        # every other message to n4 is lost
        net.settle(lambda m, i=i: not (m.dst == "n4" and i % 2 == 0))
    net.tick_all(10)
    assert net.commands("n4") == net.commands("n1")


def test_divergent_entries_are_truncated_and_replaced() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    # n1 (leader of term 1) appends entries that only it and n2 receive: never committed.
    net.partition({"n1", "n2"}, {"n3", "n4", "n5"})
    lost = propose_n(net, "n1", 5, prefix="lost")
    net.settle()
    # The majority side elects a leader in term 2 and commits its own writes.
    for _ in range(300):
        net.tick_all()
        if net.nodes["n3"].role == "leader" or net.nodes["n4"].role == "leader":
            break
    new_leader = "n3" if net.nodes["n3"].role == "leader" else "n4"
    kept = propose_n(net, new_leader, 3, prefix="kept")
    net.settle()
    net.heal()
    net.tick_all(20)
    for m in net.members:
        assert net.commands(m) == kept  # the uncommitted "lost" writes are gone everywhere
        assert not any(c in lost for c in net.commands(m))
    truncs = [e for e in net.events if e.name == "raft.truncated"]
    assert {e.fields["node_id"] for e in truncs} == {"n1", "n2"}
    for m in net.members:  # Log Matching: identical logs
        assert net.nodes[m].log.slice(1, 99) == net.nodes[new_leader].log.slice(1, 99)


def test_duplicated_and_reordered_appends_change_nothing() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    propose_n(net, "n1", 3)
    msgs = net.flush("n1")
    to_n2 = [m for m in msgs if m.dst == "n2"]
    n2 = net.nodes["n2"]
    for m in reversed(to_n2):  # reversed: later ones are rejected (gap), earlier ones accepted
        n2.step(m)
    net.flush("n2")
    assert n2.log.last_index <= 4
    assert all(
        n2.log.entry(i) == net.nodes["n1"].log.entry(i) for i in range(1, n2.log.last_index + 1)
    )
    for m in to_n2:  # in order: complete
        n2.step(m)
    net.flush("n2")
    full = n2.log.slice(1, 99)
    assert full == net.nodes["n1"].log.slice(1, 99)
    for m in reversed(to_n2 + to_n2):  # replays, duplicated and reordered: no change at all
        n2.step(m)
    net.flush("n2")
    assert n2.log.slice(1, 99) == full


def leader_with(terms: tuple[int, ...], hard_term: int, node_id: str = "n1") -> RaftNode:
    n = RaftNode(cfg(node_id), random.Random(0), HardState(hard_term, None), log_of(*terms))
    force_leader(n)
    return n


def test_figure_8_old_term_entry_on_a_majority_is_not_committed_by_counting() -> None:
    # Log [(1,t1),(2,t2)]; becomes leader in term 4 and appends its no-op at index 3.
    n1 = leader_with((1, 2), hard_term=3)
    assert (n1.term, n1.log.last_index) == (4, 3)
    # n2 and n3 report they hold up to index 2 (the term-2 entry): a majority with n1...
    for p in ("n2", "n3"):
        n1.step(Message(p, "n1", AppendReply(4, True, match_index=2)))
    assert n1.commit_index == 0  # ...but it is not from term 4: not committed (REQ-2.3)
    # Once the term-4 no-op is on a majority, both commit (index 2 indirectly).
    for p in ("n2", "n3"):
        n1.step(Message(p, "n1", AppendReply(4, True, match_index=3)))
    assert n1.commit_index == 3


def test_leader_counts_its_own_copy_only_after_persisting_it() -> None:
    net = Net(("solo",))
    net.elect("solo")
    net.settle()
    solo = net.nodes["solo"]
    solo.propose(b"a")
    assert solo.commit_index == 1  # the new entry is not persisted yet
    rd = solo.ready()
    assert rd.entries[-1].command == b"a" and not rd.committed
    solo.advance(rd)  # persisted now
    assert solo.commit_index == 2


def test_messages_and_the_entries_they_depend_on_come_in_the_same_ready() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    net.nodes["n1"].propose(b"a")
    rd = net.nodes["n1"].ready()
    appends = [m.body for m in rd.messages if isinstance(m.body, AppendRequest)]
    assert rd.entries and appends and all(a.entries for a in appends)


def test_fast_backtracking_skips_whole_terms() -> None:
    # Leader: 10 entries of term 1, then 1000 of term 5. Follower: same 10, then 1000
    # divergent entries spread over terms 2, 3 and 4.
    leader_terms = (1,) * 10 + (5,) * 1000
    follower_terms = (1,) * 10 + (2,) * 390 + (3,) * 300 + (4,) * 310
    n1 = leader_with(leader_terms, hard_term=5)
    n2 = RaftNode(cfg("n2"), random.Random(1), HardState(5, None), log_of(*follower_terms))

    def run(node: RaftNode) -> list[Message]:
        rd = node.ready()
        node.advance(rd)
        return list(rd.messages)

    for _ in range(n1.cfg.heartbeat_ticks):
        n1.tick()
    to_n2 = [m for m in run(n1) if m.dst == "n2"]
    rejected = 0
    for _ in range(100):
        for m in to_n2:
            n2.step(m)
        replies = [m for m in run(n2) if m.dst == "n1"]
        bodies = [r.body for r in replies if isinstance(r.body, AppendReply)]
        rejected += sum(not b.success for b in bodies)
        if n2.log.last_index == n1.log.last_index and n2.log.last_term == n1.log.last_term:
            break
        for r in replies:
            n1.step(r)
        to_n2 = [m for m in run(n1) if m.dst == "n2"]
    assert n2.log.slice(1, 2000) == n1.log.slice(1, 2000)  # converged
    assert rejected <= 4, f"{rejected} rejections: backtracking is not skipping whole terms"


def test_restarted_follower_reapplies_the_committed_prefix_exactly_once() -> None:
    net = Net()
    net.elect("n1")
    cmds = propose_n(net, "n1", 5)
    net.settle()
    net.tick_all(3)
    net.crash("n3")
    net.restart("n3")  # memory state lost: applied starts at 0 again
    net.tick_all(5)
    assert net.commands("n3") == cmds
    assert [e.index for e in net.applied["n3"]] == list(range(1, 7))  # once each, in order
