"""R-04: election, votes and the term rule (REQ-1.1–1.6). Scripted, deterministic."""

from __future__ import annotations

import random

import pytest

from dvs.native.persistence.api import HardState
from dvs.native.raft.messages import AppendRequest, Message, VoteReply, VoteRequest
from dvs.native.raft.node import RaftNode
from tests.unit.native.raft.helpers import Net, cfg, log_of


def node(node_id: str = "n2", term: int = 0, entries=(), **kw: object) -> RaftNode:  # type: ignore[no-untyped-def]
    return RaftNode(cfg(node_id, **kw), random.Random(0), HardState(term, None), list(entries))


def drain(n: RaftNode):  # type: ignore[no-untyped-def]
    rd = n.ready()
    n.advance(rd)
    return rd


def test_single_member_elects_itself_and_commits_its_noop() -> None:
    net = Net(("solo",))
    leader = net.elect("solo")
    assert leader.role == "leader" and leader.term == 1
    net.settle()
    assert leader.commit_index == 1  # the no-op of term 1, committed once persisted
    assert net.applied["solo"][0].command == b""


def test_five_members_elect_exactly_one_leader() -> None:
    net = Net()
    net.elect("n1")
    assert net.leader() == "n1"
    assert all(net.nodes[m].role == "follower" for m in ("n2", "n3", "n4", "n5"))
    assert {net.nodes[m].term for m in net.members} == {1}
    assert all(net.nodes[m].leader_id == "n1" for m in net.members)
    assert net.stores["n1"].load()[0] == HardState(1, "n1")  # own vote persisted
    assert net.nodes["n1"].elections == 1


def test_election_timeout_is_random_within_range_and_resets() -> None:
    timeouts = set()
    for seed in range(30):
        n = RaftNode(cfg("n1", election_ticks=(10, 20)), random.Random(seed), HardState())
        ticks = 0
        while n.role == "follower":
            n.tick()
            ticks += 1
        assert 10 <= ticks < 20
        timeouts.add(ticks)
    assert len(timeouts) > 3  # really random


def test_vote_is_persisted_in_the_same_ready_as_the_reply() -> None:
    n = node("n2")
    n.step(Message("n1", "n2", VoteRequest(1, "n1", 0, 0)))
    rd = n.ready()
    assert rd.hard_state == HardState(1, "n1")
    assert rd.messages == (Message("n2", "n1", VoteReply(1, True)),)
    n.advance(rd)


def test_one_vote_per_term() -> None:
    n = node("n2")
    n.step(Message("n1", "n2", VoteRequest(1, "n1", 0, 0)))
    n.step(Message("n3", "n2", VoteRequest(1, "n3", 5, 1)))
    n.step(Message("n1", "n2", VoteRequest(1, "n1", 0, 0)))  # the same candidate may ask again
    replies = [m.body for m in drain(n).messages]
    assert replies == [VoteReply(1, True), VoteReply(1, False), VoteReply(1, True)]


def test_no_second_vote_in_the_same_term_after_a_restart() -> None:
    net = Net()
    n2 = net.nodes["n2"]
    n2.step(Message("n1", "n2", VoteRequest(4, "n1", 0, 0)))
    net.flush("n2")  # persisted: term 4, voted for n1
    restarted = net.restart("n2")
    restarted.step(Message("n3", "n2", VoteRequest(4, "n3", 0, 0)))
    assert net.flush("n2")[0].body == VoteReply(4, False)


def test_candidate_with_an_older_log_gets_no_vote() -> None:
    n = node("n2", term=2, entries=log_of(1, 2))
    n.step(Message("n1", "n2", VoteRequest(3, "n1", 9, 1)))  # longer, but older last term
    n.step(Message("n3", "n2", VoteRequest(4, "n3", 1, 2)))  # same last term, shorter
    n.step(Message("n4", "n2", VoteRequest(5, "n4", 1, 3)))  # newer last term: granted
    replies = [m.body for m in drain(n).messages]
    assert replies == [VoteReply(3, False), VoteReply(4, False), VoteReply(5, True)]


def test_lower_term_vote_request_is_rejected_with_the_current_term() -> None:
    n = node("n2", term=7)
    n.step(Message("n1", "n2", VoteRequest(6, "n1", 0, 0)))
    assert drain(n).messages[0].body == VoteReply(7, False)


@pytest.mark.parametrize(
    "body",
    [
        AppendRequest(9, "n1", 0, 0, (), 0),
        VoteRequest(9, "n1", 0, 0),
        VoteReply(9, False),
    ],
)
def test_any_higher_term_turns_the_member_into_a_follower(body: object) -> None:
    net = Net()
    net.elect("n3")
    leader = net.nodes["n3"]
    leader.step(Message("n1", "n3", body))  # type: ignore[arg-type]
    assert (leader.role, leader.term) == ("follower", 9)
    rd = net.process("n3")
    assert rd is not None and rd.hard_state is not None and rd.hard_state.term == 9
    assert "raft.stepped_down" in net.event_names()


def test_split_vote_retries_and_eventually_elects_one_leader() -> None:
    net = Net(pre_vote=False, seed=3)
    for m in ("n1", "n2"):  # two candidates in the same term
        while net.nodes[m].role == "follower":
            net.tick(m)
    assert net.nodes["n1"].term == net.nodes["n2"].term == 1
    # n3 and n4 hear n1 first, n5 hears only n2: 3 votes for n1 would win, so split by hand:
    # n3 votes n1, n4 votes n2, n5 gets nothing.
    msgs = net.flush("n1") + net.flush("n2")

    def split(m: Message) -> bool:
        return (m.src, m.dst) in {("n1", "n3"), ("n2", "n4")} or m.dst in ("n1", "n2")

    net.deliver(msgs, split)
    net.settle(lambda m: m.dst not in ("n5",) or m.src in ("n3", "n4"))
    assert net.leader() is None  # nobody won term 1
    for _ in range(200):  # randomized timeouts break the tie
        net.tick_all()
        if net.leader():
            break
    assert net.leader() is not None


def test_driver_contract_is_enforced_between_ready_and_advance() -> None:
    n = node("n2")
    n.step(Message("n1", "n2", VoteRequest(1, "n1", 0, 0)))
    rd = n.ready()
    for call in (n.tick, n.ready, lambda: n.step(Message("n1", "n2", VoteReply(1, True)))):
        with pytest.raises(RuntimeError):
            call()
    n.advance(rd)
    assert not n.has_ready()  # nothing lost, nothing repeated
    with pytest.raises(RuntimeError):
        n.advance(rd)
