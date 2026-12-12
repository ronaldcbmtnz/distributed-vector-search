"""R-07d: liveness and cost targets of spec 003 (RNF-1, RNF-3).

RNF-1: after the leader crashes, a new one exists within 3 × the election maximum in >= 99 % of
the seeds (simulation without losses, a majority connected).
RNF-3: in steady state a write commits after ONE round trip leader → majority.
"""

from __future__ import annotations

import pytest

from tests.unit.native.raft.sim import Sim

ELECTION_MAX = 40
N_SEEDS = 200


def ticks_to_new_leader(seed: int) -> int:
    sim = Sim(seed=seed, check=False)
    sim.run(20 * ELECTION_MAX, until=lambda s: s.leader() is not None)
    old = sim.leader()
    assert old is not None
    sim.run(10)
    sim.crash(old)
    return sim.run(20 * ELECTION_MAX, until=lambda s: s.leader() not in (None, old))


def test_new_leader_within_three_election_timeouts_in_99_percent_of_seeds() -> None:
    times = sorted(ticks_to_new_leader(seed) for seed in range(N_SEEDS))
    within = sum(t <= 3 * ELECTION_MAX for t in times)
    assert within >= 0.99 * N_SEEDS, f"only {within}/{N_SEEDS}; slowest {times[-5:]}"
    # Detection needs at least one election minimum (20 ticks) without the leader.
    assert times[0] >= 20


@pytest.mark.parametrize("delay", [1, 2, 3])
def test_a_write_commits_after_one_round_trip(delay: int) -> None:
    sim = Sim(seed=1, delay=(delay, delay))
    sim.run(20 * ELECTION_MAX, until=lambda s: s.leader() is not None)
    sim.run(10)
    leader = sim.leader()
    assert leader is not None
    index, _ = sim.propose(leader, b"w") or (0, 0)
    ticks = sim.run(
        10 * delay,
        until=lambda s: any(
            r.index == index and r.outcome == "committed" for r in s.outcomes[leader]
        ),
    )
    assert ticks == 2 * delay  # request to the followers + their acks: one round trip
