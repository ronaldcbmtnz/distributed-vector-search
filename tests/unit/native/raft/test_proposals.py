"""R-08a: proposals and their honest outcome (REQ-4.1–4.4).

A proposal is reported COMMITTED only when its own entry is applied, and UNKNOWN when this
member can no longer tell. It is never reported as failed, nor as committed by mistake.
"""

from __future__ import annotations

import pytest

from dvs.native.persistence.api import RaftEntry
from dvs.native.raft.node import NotLeader, Ready, SoftState, TooManyPending
from dvs.native.raft.proposals import ProposalTracker, Resolution
from tests.unit.native.raft.helpers import Net

# ───────────────────────────── the tracker alone ─────────────────────────────


def test_tracker_confirms_its_own_entry_and_flags_a_replaced_one() -> None:
    t = ProposalTracker()
    t.add(5, 2)
    t.add(6, 2)
    applied = (RaftEntry(5, 2, b"a"), RaftEntry(6, 3, b"other leader's entry"))
    assert t.resolve(Ready(committed=applied)) == [
        Resolution(5, 2, "committed"),
        Resolution(6, 2, "unknown"),
    ]
    assert len(t) == 0


def test_tracker_marks_everything_unknown_when_leadership_is_lost() -> None:
    t = ProposalTracker()
    t.add(7, 4)
    t.add(8, 4)
    rd = Ready(committed=(RaftEntry(7, 4, b"a"),), soft_state=SoftState("follower", "n2", 5))
    # What was applied before stepping down is a fact; the rest can no longer be told.
    assert t.resolve(rd) == [Resolution(7, 4, "committed"), Resolution(8, 4, "unknown")]


def test_tracker_keeps_waiting_while_still_leader_of_the_same_term() -> None:
    t = ProposalTracker()
    t.add(3, 1)
    assert t.resolve(Ready(soft_state=SoftState("leader", "n1", 1))) == []
    # Leader again, but of a later term: proposals of term 1 are no longer its own.
    assert t.resolve(Ready(soft_state=SoftState("leader", "n1", 2))) == [
        Resolution(3, 1, "unknown")
    ]


def test_tracker_rejects_the_same_index_twice() -> None:
    t = ProposalTracker()
    t.add(1, 1)
    with pytest.raises(ValueError):
        t.add(1, 1)


# ───────────────────────────── in a group ─────────────────────────────


def test_proposal_on_a_follower_is_rejected_with_the_leader_hint() -> None:
    net = Net()
    with pytest.raises(NotLeader) as no_leader_yet:
        net.nodes["n2"].propose(b"x")
    assert no_leader_yet.value.leader_hint is None
    net.elect("n1")
    with pytest.raises(NotLeader) as follower:
        net.nodes["n2"].propose(b"x")
    assert follower.value.leader_hint == "n1"


def test_committed_proposals_report_their_index_and_term() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    tickets = [net.propose("n1", f"w{i}".encode()) for i in range(5)]
    net.settle()
    assert [t[0] for t in tickets] == [2, 3, 4, 5, 6]  # after the leader's no-op
    for index, term in tickets:
        assert term == 1
        assert net.outcome("n1", index) == "committed"


def test_too_many_uncommitted_proposals_are_rejected_at_once() -> None:
    net = Net(max_uncommitted=3)
    net.elect("n1")
    net.settle()
    net.isolate("n1")  # nothing can commit any more
    for i in range(3):
        net.propose("n1", f"w{i}".encode())
    with pytest.raises(TooManyPending):
        net.propose("n1", b"one too many")
    net.settle()
    assert net.nodes["n1"].log.last_index == 4  # no-op + 3: the rejected one never entered


def test_leader_that_loses_leadership_reports_unknown_not_failed() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    net.partition({"n1", "n2"}, {"n3", "n4", "n5"})
    stuck = [net.propose("n1", f"stuck{i}".encode()) for i in range(3)]
    net.settle()
    assert all(net.outcome("n1", i) is None for i, _ in stuck)  # still waiting
    for _ in range(300):  # the majority elects a new leader; n1 steps down (check quorum)
        net.tick_all()
        if net.nodes["n1"].role != "leader":
            break
    assert all(net.outcome("n1", i) == "unknown" for i, _ in stuck)
    net.heal()
    net.tick_all(30)
    for m in net.members:  # and indeed they never made it into the history
        assert not any(c.startswith(b"stuck") for c in net.commands(m))


def test_unknown_can_mean_it_did_commit_under_the_next_leader() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    index, _ = net.propose("n1", b"made it")
    # The entry reaches every follower, but n1 crashes before hearing the acks.
    msgs = net.flush("n1")
    net.deliver(msgs)
    for m in ("n2", "n3", "n4", "n5"):
        net.flush(m)  # their acks are lost: n1 is down
    net.crash("n1")
    for _ in range(300):
        net.tick_all()
        if net.leader() not in (None, "n1"):
            break
    net.tick_all(5)
    new_leader = net.leader()
    assert new_leader not in (None, "n1")
    assert b"made it" in net.commands(new_leader)  # committed by the new leader (REQ-2.4)
    # n1 never learned it: its tracker can only say "unknown" (it died with the process),
    # which is why the client must retry with the same request_id instead of assuming failure.
    assert net.outcome("n1", index) is None
