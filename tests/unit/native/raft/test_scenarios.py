"""R-06a/R-06b: the simulated network and the failure scenarios of the spec (REQ-1.7, 3.3, 7.x).

Every scenario runs with random delays (1–3 ticks) on a fixed seed and several seeds, so the
outcome does not depend on one lucky interleaving.
"""

from __future__ import annotations

import pytest

from tests.unit.native.raft.sim import Sim

SEEDS = [1, 2, 3]
ELECTION_MAX = 40  # default election_ticks = (20, 40)


def elect(sim: Sim, limit: int = 20 * ELECTION_MAX) -> str:
    sim.run(limit, until=lambda s: s.leader() is not None)
    leader = sim.leader()
    assert leader is not None, f"no leader after {limit} ticks (seed {sim.seed})"
    sim.run(10)  # let its no-op commit
    return leader


def write(sim: Sim, prefix: str, n: int, spacing: int = 1) -> list[bytes]:
    """Send n writes to whoever is leader, one every `spacing` ticks. Returns the accepted ones."""
    sent: list[bytes] = []
    for i in range(n):
        cmd = f"{prefix}{i}".encode()
        if sim.propose_to_leader(cmd) is not None:
            sent.append(cmd)
        sim.run(spacing)
    return sent


def committed_everywhere(sim: Sim, members: list[str]) -> set[bytes]:
    return set.intersection(*(set(sim.commands(m)) for m in members))


# ───────────────────────────── R-06a: the simulation itself ─────────────────────────────


def test_same_seed_same_run() -> None:
    def trace(seed: int) -> list[tuple[int, str]]:
        sim = Sim(seed=seed, loss=0.1, duplicate=0.1)
        elect(sim)
        write(sim, "w", 20)
        sim.run(50)
        return [(e.tick, e.event.name) for e in sim.events]

    assert trace(7) == trace(7)
    assert trace(7) != trace(8)


@pytest.mark.parametrize("seed", SEEDS)
def test_smoke_five_members_commit_100_writes_on_a_lossy_network(seed: int) -> None:
    sim = Sim(seed=seed, loss=0.05, duplicate=0.05)
    elect(sim)
    sent = write(sim, "w", 100)
    sim.run(200)  # retransmission through heartbeats fills every gap
    assert len(sent) == 100
    for m in sim.members:
        assert sim.commands(m) == sent, f"{m} diverged (seed {seed})"
    assert sim.confirmed() == set(sent)


# ───────────────────────────── R-06b: scenarios ─────────────────────────────


@pytest.mark.parametrize("seed", SEEDS)
def test_leader_crash_elects_a_new_leader_and_keeps_every_committed_write(seed: int) -> None:
    sim = Sim(seed=seed)
    old = elect(sim)
    before = write(sim, "a", 30)
    sim.run(20)
    confirmed = sim.confirmed()
    assert confirmed == set(before)
    sim.crash(old)
    new = elect(sim)
    assert new != old and sim.nodes[new].term > sim.nodes[old].term
    after = write(sim, "b", 10)
    sim.run(20)
    for m in sim.live():
        assert sim.commands(m) == before + after  # nothing confirmed was lost (REQ-2.4)


@pytest.mark.parametrize("seed", SEEDS)
def test_minority_with_the_old_leader_commits_nothing_majority_keeps_going(seed: int) -> None:
    sim = Sim(seed=seed)
    old = elect(sim)
    minority = [old, next(m for m in sim.members if m != old)]
    majority = [m for m in sim.members if m not in minority]
    sim.partition(minority, majority)
    commit_before = sim.nodes[old].commit_index
    for i in range(10):  # the old leader keeps accepting proposals for a while
        sim.propose(old, f"lost{i}".encode())
        sim.run(1)
    sim.run(4 * ELECTION_MAX, until=lambda s: any(s.nodes[m].role == "leader" for m in majority))
    new = next(m for m in majority if sim.nodes[m].role == "leader")
    kept = []
    for i in range(10):
        cmd = f"kept{i}".encode()
        if sim.propose(new, cmd):
            kept.append(cmd)
        sim.run(1)
    sim.run(20)
    assert sim.nodes[old].commit_index == commit_before  # REQ-7.1: nothing new on that side
    assert kept and committed_everywhere(sim, majority) >= set(kept)  # REQ-7.2


@pytest.mark.parametrize("seed", SEEDS)
def test_heal_old_leader_adopts_the_new_term_and_truncates_its_uncommitted_entries(
    seed: int,
) -> None:
    sim = Sim(seed=seed)
    old = elect(sim)
    minority = [old, next(m for m in sim.members if m != old)]
    majority = [m for m in sim.members if m not in minority]
    sim.partition(minority, majority)
    for i in range(5):
        sim.propose(old, f"lost{i}".encode())
        sim.run(1)
    sim.run(4 * ELECTION_MAX, until=lambda s: any(s.nodes[m].role == "leader" for m in majority))
    new = next(m for m in majority if sim.nodes[m].role == "leader")
    kept = [f"kept{i}".encode() for i in range(5) if sim.propose(new, f"kept{i}".encode())]
    sim.run(20)
    healed_at = sim.now
    sim.heal()
    sim.run(4 * ELECTION_MAX)
    term = sim.nodes[new].term
    assert all(sim.nodes[m].term == term for m in sim.members)  # REQ-7.3
    assert sim.leader() == new
    for m in sim.members:
        assert not any(c.startswith(b"lost") for c in sim.commands(m))
        assert set(kept) <= set(sim.commands(m))
    assert sim.event_count("raft.truncated", since=healed_at, members=minority) >= 1


@pytest.mark.parametrize("seed", SEEDS)
def test_zombie_leader_steps_down_while_the_majority_elects_a_legitimate_one(seed: int) -> None:
    sim = Sim(seed=seed)
    old = elect(sim)
    minority = [old, next(m for m in sim.members if m != old)]
    majority = [m for m in sim.members if m not in minority]
    sim.partition(minority, majority)
    ticks = sim.run(
        10 * ELECTION_MAX, until=lambda s: any(s.nodes[m].role == "leader" for m in majority)
    )
    assert ticks < 10 * ELECTION_MAX  # pre-vote + check quorum do not block the majority
    sim.run(3 * ELECTION_MAX)
    assert sim.nodes[old].role != "leader"  # REQ-7.5
    assert sim.event_count("raft.stepped_down", members=[old]) >= 1


@pytest.mark.parametrize("seed", SEEDS)
def test_isolated_member_rejoins_without_causing_an_election(seed: int) -> None:
    sim = Sim(seed=seed)
    leader = elect(sim)
    loner = next(m for m in sim.members if m != leader)
    sim.isolate(loner)
    write(sim, "w", 20)
    sim.run(10 * ELECTION_MAX)  # many timeouts in isolation
    assert sim.nodes[loner].term == sim.nodes[leader].term  # never inflated (REQ-7.4)
    healed_at = sim.now
    sim.heal()
    sim.run(5 * ELECTION_MAX)
    assert sim.leader() == leader
    assert sim.event_count("raft.election_started", since=healed_at) == 0
    assert sim.commands(loner) == sim.commands(leader)


@pytest.mark.parametrize("seed", SEEDS)
def test_follower_far_behind_catches_up_without_new_writes(seed: int) -> None:
    sim = Sim(seed=seed)
    leader = elect(sim)
    lagging = next(m for m in sim.members if m != leader)
    sim.crash(lagging)
    sent = write(sim, "w", 600, spacing=0)  # more than two AppendEntries batches (256)
    sim.run(20)
    sim.restart(lagging)
    sim.run(5 * ELECTION_MAX)  # no new writes: only heartbeats and replies (REQ-3.3)
    assert sim.commands(lagging) == sent


@pytest.mark.parametrize("seed", SEEDS)
def test_more_than_two_down_nothing_advances_nothing_is_lost(seed: int) -> None:
    sim = Sim(seed=seed)
    leader = elect(sim)
    sent = write(sim, "w", 10)
    sim.run(20)
    others = [m for m in sim.members if m != leader]
    for m in others[:3]:
        sim.crash(m)  # 3 of 5 down: no majority
    stuck = [sim.propose(leader, f"stuck{i}".encode()) for i in range(5)]
    sim.run(5 * ELECTION_MAX)
    survivors = sim.live()
    commits = {m: sim.nodes[m].commit_index for m in survivors}
    sim.run(5 * ELECTION_MAX)
    assert {m: sim.nodes[m].commit_index for m in survivors} == commits  # nothing advances
    assert sim.leader() is None  # the old leader stepped down (check quorum)
    sim.restart(others[0])  # majority again
    sim.run(10 * ELECTION_MAX, until=lambda s: s.leader() is not None)
    more = write(sim, "after", 5)
    sim.run(30)
    leader2 = sim.leader()
    assert leader2 is not None
    assert sim.commands(leader2)[: len(sent)] == sent  # what was committed survived
    assert set(more) <= set(sim.commands(leader2))
    del stuck
