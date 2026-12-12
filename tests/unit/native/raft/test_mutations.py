"""R-07c: deliberate protocol bugs that the invariant checker MUST detect (REQ-6.5).

If the checker stayed green with any of these mutations, the fuzz and scenario runs would prove
nothing. Each scenario is also run WITHOUT the mutation: the real protocol must pass it.

1. Commit by counting replicas regardless of the entry's term (breaks the Figure 8 rule).
2. Vote twice in the same term (breaks Election Safety).
3. Accept AppendEntries without checking prev_log_term (breaks Log Matching).
"""

from __future__ import annotations

from collections.abc import Callable

import pytest

from dvs.native.raft.messages import AppendReply, AppendRequest, Message, VoteRequest
from dvs.native.raft.node import RaftNode
from tests.unit.native.raft.helpers import Net
from tests.unit.native.raft.invariants import InvariantChecker, InvariantViolation

# ───────────────────────────── the mutations ─────────────────────────────


def commit_any_term(self: RaftNode) -> None:
    copies = sorted([self._stable_index, *self._match.values()], reverse=True)
    n = copies[self.cfg.quorum - 1]
    if n > self.commit_index:  # BUG: no `term_at(n) == self.term` check
        self.commit_index = n
        self._flush_reads()


_original_vote = RaftNode._on_vote_request


def vote_twice(self: RaftNode, src: str, req: VoteRequest) -> None:
    if not req.pre_vote and req.term >= self.term:
        self.voted_for = None  # BUG: forgets who it already voted for in this term
    _original_vote(self, src, req)


def accept_any_prev(self: RaftNode, index: int, term: int) -> bool:
    return index <= self.log.last_index  # BUG: ignores the term of the previous entry


MUTATIONS: dict[str, tuple[str, Callable[..., object]]] = {
    "figure8": ("_maybe_commit", commit_any_term),
    "double_vote": ("_on_vote_request", vote_twice),
    "no_prev_check": ("_matches_prev", accept_any_prev),
}


def checked_net(**config: object) -> Net:
    net = Net(**config)
    net.observers.append(InvariantChecker())
    return net


# ───────────────────────────── the scenarios ─────────────────────────────


def win_without_appends(net: Net, m: str, attempts: int = 10) -> None:
    """`m` times out and collects votes, but its AppendEntries (no-op included) reach nobody."""

    def no_appends(msg: Message) -> bool:
        return not isinstance(msg.body, AppendRequest)

    node = net.nodes[m]
    for _ in range(attempts):
        term = node.term
        while node.term == term:  # tick until it starts its next election
            net.tick(m)
        net.settle(no_appends)
        if node.role == "leader":
            return
    raise AssertionError(f"{m} could not win an election")


def figure_8() -> None:
    """The scenario of Figure 8 in the Raft paper, step by step, on 5 members."""
    net = checked_net(pre_vote=False, check_quorum=False, max_entries_per_append=1)
    # (a) n1 leads term 1; X is appended at index 2 and reaches only n2.
    net.elect("n1")
    net.tick_all(3)
    net.partition({"n1", "n2"}, {"n3", "n4", "n5"})
    net.propose("n1", b"X")
    net.settle()
    # (b) n1 crashes; n5 wins term 2 with n3 and n4. Its no-op (index 2, term 2) reaches nobody.
    net.crash("n1")
    net.heal()
    win_without_appends(net, "n5")
    # (c) n5 crashes; n1 restarts and wins term 3, then sends index 2 (X, term 1) to n3 and n4,
    #     but not its own no-op (index 3, term 3). X is now on a majority: n1, n2, n3, n4.
    net.crash("n5")
    net.restart("n1")
    win_without_appends(net, "n1")

    def only_up_to_index_2(msg: Message) -> bool:
        body = msg.body
        if isinstance(body, AppendRequest):
            return msg.dst in ("n3", "n4") and all(e.index <= 2 for e in body.entries)
        return isinstance(body, AppendReply) and msg.src in ("n3", "n4")

    for _ in range(3):
        net.tick("n1", net.nodes["n1"].cfg.heartbeat_ticks)
        net.settle(only_up_to_index_2)
    # Correct Raft: X is NOT committed (term 1 != 3). The mutation commits and applies it here.
    # (d) n1 crashes; n5 restarts and wins term 4 with n2, n3, n4 (their last term, 1, is older
    #     than its 2). It overwrites index 2 with its own entry.
    net.crash("n1")
    net.restart("n5")
    win_without_appends(net, "n5")
    net.tick_all(10)


def double_vote() -> None:
    net = checked_net(pre_vote=False)
    for m in ("n1", "n2"):  # two candidates in the same term
        while net.nodes[m].role == "follower":
            net.tick(m)
    net.settle()
    net.tick_all(5)


def divergent_logs() -> None:
    net = checked_net()
    net.elect("n1")
    net.settle()
    net.partition({"n1", "n2"}, {"n3", "n4", "n5"})
    for i in range(3):
        net.propose("n1", f"lost{i}".encode())
    net.settle()
    for _ in range(300):
        net.tick_all()
        if any(net.nodes[m].role == "leader" for m in ("n3", "n4", "n5")):
            break
    new = next(m for m in ("n3", "n4", "n5") if net.nodes[m].role == "leader")
    for i in range(3):
        net.propose(new, f"kept{i}".encode())
    net.settle()
    net.heal()
    net.tick_all(30)


SCENARIOS = {"figure8": figure_8, "double_vote": double_vote, "no_prev_check": divergent_logs}


# ───────────────────────────── the tests ─────────────────────────────


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_scenario_is_safe_with_the_real_protocol(name: str) -> None:
    SCENARIOS[name]()


EXPECTED = {
    "figure8": "Leader Completeness",
    "double_vote": "Election Safety",
    "no_prev_check": "Log Matching",
}


@pytest.mark.parametrize("name", sorted(MUTATIONS))
def test_checker_detects_the_mutation(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    method, bug = MUTATIONS[name]
    monkeypatch.setattr(RaftNode, method, bug)
    with pytest.raises(InvariantViolation, match=EXPECTED[name]):
        SCENARIOS[name]()
