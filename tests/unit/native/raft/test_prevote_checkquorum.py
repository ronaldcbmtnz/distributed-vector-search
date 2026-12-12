"""R-04c and R-05d: pre-vote (REQ-1.8, 1.9, 7.4) and stepping down without quorum (REQ-7.5)."""

from __future__ import annotations

from dvs.native.persistence.api import HardState
from dvs.native.raft.messages import Message, VoteReply, VoteRequest
from tests.unit.native.raft.helpers import Net, log_of


def test_isolated_member_never_raises_its_term() -> None:
    net = Net()
    net.elect("n1")
    net.isolate("n5")
    net.tick("n5", 500)  # many election timeouts in isolation
    net.settle()
    n5 = net.nodes["n5"]
    assert n5.term == 1 and n5.role == "pre_candidate"
    assert net.stores["n5"].load()[0].term == 1  # nothing was persisted for it
    assert n5.elections == 0


def test_isolated_member_rejoins_without_disturbing_the_leader() -> None:
    net = Net()
    net.elect("n1")
    net.isolate("n5")
    net.tick_all(300)  # the cluster keeps running, n5 keeps trying alone
    net.heal()
    net.tick_all(50)
    assert net.leader() == "n1"
    assert {net.nodes[m].term for m in net.members} == {1}
    assert net.event_names().count("raft.election_started") == 1  # only n1's first election


def test_pre_vote_is_denied_while_the_leader_is_heard() -> None:
    net = Net()
    net.elect("n1")
    net.tick_all(3)  # followers have just heard n1
    n2 = net.nodes["n2"]
    n2.step(Message("n5", "n2", VoteRequest(2, "n5", 99, 1, pre_vote=True)))
    assert net.flush("n2")[0].body == VoteReply(1, False, True)
    assert n2.term == 1


def test_pre_vote_is_denied_to_an_older_log_and_granted_to_an_up_to_date_one() -> None:
    net = Net(logs={m: log_of(1, 2) for m in ("n1", "n2", "n3", "n4", "n5")})
    n2 = net.nodes["n2"]  # never heard a leader since start
    n2.step(Message("n3", "n2", VoteRequest(3, "n3", 5, 1, pre_vote=True)))
    n2.step(Message("n4", "n2", VoteRequest(3, "n4", 2, 2, pre_vote=True)))
    replies = [m.body for m in net.flush("n2")]
    assert replies == [VoteReply(2, False, True), VoteReply(3, True, True)]
    assert (n2.term, n2.voted_for) == (2, None)  # a pre-vote changes neither


def test_rejected_pre_vote_with_a_higher_term_is_adopted() -> None:
    net = Net()
    n1 = net.nodes["n1"]
    while n1.role != "pre_candidate":
        n1.tick()
    net.flush("n1")
    n1.step(Message("n2", "n1", VoteReply(6, False, True)))
    assert (n1.role, n1.term) == ("follower", 6)


def test_majority_of_pre_votes_starts_the_real_election() -> None:
    net = Net()
    n1 = net.nodes["n1"]
    while n1.role != "pre_candidate":
        n1.tick()
    net.flush("n1")
    n1.step(Message("n2", "n1", VoteReply(1, True, True)))
    assert n1.role == "pre_candidate"
    n1.step(Message("n3", "n1", VoteReply(1, True, True)))
    assert (n1.role, n1.term, n1.voted_for) == ("candidate", 1, "n1")
    assert net.process("n1").hard_state == HardState(1, "n1")  # type: ignore[union-attr]


def test_leader_without_a_majority_steps_down_by_itself() -> None:
    net = Net()
    net.elect("n1")
    net.partition({"n1", "n2"}, {"n3", "n4", "n5"})
    # The check runs once per window of `election_ticks[0]`; the window in which the partition
    # starts still had replies, so stepping down takes between one and two windows.
    net.tick_all(2 * net.nodes["n1"].cfg.election_ticks[0])
    n1 = net.nodes["n1"]
    assert n1.role == "follower" and n1.term == 1  # same term: it just stopped claiming
    down = [e for e in net.events if e.name == "raft.stepped_down"]
    assert down and down[0].fields["reason"] == "check_quorum"


def test_healthy_leader_keeps_its_role() -> None:
    net = Net()
    net.elect("n1")
    net.tick_all(200)
    assert net.leader() == "n1" and net.nodes["n1"].term == 1


def test_zombie_leader_does_not_block_the_majority() -> None:
    net = Net()
    net.elect("n1")
    net.partition({"n1", "n2"}, {"n3", "n4", "n5"})
    for _ in range(300):
        net.tick_all()
        majority_leaders = [m for m in ("n3", "n4", "n5") if net.nodes[m].role == "leader"]
        if majority_leaders:
            break
    assert majority_leaders, "the majority side elected nobody"
    assert net.nodes[majority_leaders[0]].term == 2
    net.tick_all(2 * net.nodes["n1"].cfg.election_ticks[0])
    # The zombie stepped down (check quorum) and, still isolated, only pre-votes: term stays 1.
    assert net.nodes["n1"].role in ("follower", "pre_candidate")
    assert net.nodes["n1"].term == 1
    net.heal()
    net.tick_all(20)
    assert net.leader() == majority_leaders[0]
    assert {net.nodes[m].term for m in net.members} == {2}
