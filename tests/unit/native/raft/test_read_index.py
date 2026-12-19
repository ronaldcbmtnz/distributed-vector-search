"""R-09a: linearizable (`strong`) reads with ReadIndex (REQ-5.1–5.3).

A ReadState(ctx, index) means: serve the read once applied >= index, and it will include every
write committed before the read started. A leader that cannot prove its leadership to a majority
after the request never emits one; if it loses leadership, the read is dropped.
"""

from __future__ import annotations

import pytest

from dvs.native.raft.messages import AppendRequest, Message
from dvs.native.raft.node import NotLeader
from tests.unit.native.raft.helpers import Net


def read_indexes(net: Net, m: str) -> dict[object, int]:
    return {r.ctx: r.index for r in net.reads[m]}


def test_read_on_a_healthy_leader_covers_every_committed_write() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    for i in range(4):
        net.propose("n1", f"w{i}".encode())
    net.settle()
    committed = net.nodes["n1"].commit_index
    net.nodes["n1"].read_index("r1")
    assert "r1" not in read_indexes(net, "n1")  # needs a round of acks after the request
    net.settle()
    assert read_indexes(net, "n1")["r1"] == committed == 5
    assert net.nodes["n1"].applied >= committed  # the driver can serve it right away


def test_read_on_a_follower_is_rejected_with_the_leader_hint() -> None:
    net = Net()
    net.elect("n1")
    with pytest.raises(NotLeader) as err:
        net.nodes["n4"].read_index("r")
    assert err.value.leader_hint == "n1"


def test_new_leader_waits_for_the_noop_of_its_term() -> None:
    net = Net()
    n1 = net.nodes["n1"]
    while n1.role == "follower":
        n1.tick()

    def no_appends(m: Message) -> bool:
        return not isinstance(m.body, AppendRequest)

    net.settle(no_appends)  # n1 wins, but its no-op reaches nobody
    assert n1.role == "leader" and n1.commit_index == 0
    n1.read_index("early")
    net.settle(no_appends)
    assert "early" not in read_indexes(net, "n1")  # REQ-5.2: not before the no-op commits
    net.tick_all(3)  # heartbeats deliver the no-op, it commits, then the read round runs
    assert read_indexes(net, "n1")["early"] == 1


def test_several_reads_share_rounds_and_all_get_answered_in_order() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    n1 = net.nodes["n1"]
    n1.read_index("a")
    n1.read_index("b")  # two rounds in flight before any reply arrives
    net.settle()
    assert list(read_indexes(net, "n1")) == ["a", "b"]


def test_a_lost_reply_of_a_read_round_is_made_up_by_the_next_heartbeat() -> None:
    """Review of phase 2: with two members down the leader needs BOTH live followers. Its round
    went out in one AppendEntries; if a reply was lost, the read waited until its deadline. Now
    the heartbeats carry the pending round, so the next one completes it."""
    net = Net()
    net.elect("n1")
    net.settle()
    net.crash("n4")
    net.crash("n5")  # quorum 3 = n1 + n2 + n3: every live follower counts
    n1 = net.nodes["n1"]
    n1.read_index("r")
    first_round = [m for m in net.flush("n1") if isinstance(m.body, AppendRequest)]
    assert first_round and all(m.body.read_ctx for m in first_round)
    for m in first_round:  # the round never reaches n2 (as if its reply were lost)
        if m.dst == "n3":
            net.deliver([m])
    net.settle()
    assert "r" not in read_indexes(net, "n1")  # n2's ack never came back
    net.tick("n1", n1.cfg.heartbeat_ticks)  # one heartbeat later
    net.settle()
    assert read_indexes(net, "n1")["r"] == n1.commit_index


def test_stale_leader_never_serves_a_strong_read() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    net.partition({"n1", "n2"}, {"n3", "n4", "n5"})
    # The majority elects a new leader and commits a write n1 knows nothing about.
    for _ in range(300):
        net.tick_all()
        if any(net.nodes[m].role == "leader" for m in ("n3", "n4", "n5")):
            break
    new = next(m for m in ("n3", "n4", "n5") if net.nodes[m].role == "leader")
    net.propose(new, b"newer")
    net.settle()
    assert net.nodes["n1"].role == "leader"  # still believes it (check quorum has not fired)
    net.nodes["n1"].read_index("stale?")
    for _ in range(3 * net.nodes["n1"].cfg.election_ticks[0]):
        net.tick_all()
    assert "stale?" not in read_indexes(net, "n1")  # REQ-5.3: no ReadState without a majority
    assert "stale?" in net.dropped["n1"]  # dropped when it stepped down


def test_read_is_dropped_when_a_higher_term_deposes_the_leader() -> None:
    net = Net()
    net.elect("n1")
    net.settle()
    net.isolate("n1")
    net.nodes["n1"].read_index("r")
    net.settle()
    net.nodes["n1"].step(Message("n2", "n1", AppendRequest(9, "n2", 0, 0, (), 0)))
    net.process("n1")
    assert net.dropped["n1"] == ["r"] and "r" not in read_indexes(net, "n1")


def test_single_member_group_answers_after_its_noop() -> None:
    net = Net(("solo",))
    net.elect("solo")
    net.settle()
    net.nodes["solo"].read_index("r")
    net.settle()
    assert read_indexes(net, "solo") == {"r": 1}
