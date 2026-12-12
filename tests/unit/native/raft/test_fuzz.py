"""R-07a/R-07b: randomized runs with the invariant checker on every tick (REQ-6.4, RNF-5).

Each seed draws its own network (delay, loss, duplicates, batch size) and a random sequence of
proposals, crashes (up to 3 members down: beyond what is tolerated), restarts, partitions and
heals. The checker runs after every tick. At the end the faults stop and the run must converge:
one leader, every member with the same history, and every write ever confirmed in it.

`make test` runs a few seeds; `make test-raft-long` runs DVS_RAFT_SEEDS (500) of them.
A failure prints its seed: `DVS_RAFT_SEED=<n> pytest tests/unit/native/raft/test_fuzz.py`.
"""

from __future__ import annotations

import os
import random

import pytest

from tests.unit.native.raft.invariants import InvariantChecker
from tests.unit.native.raft.sim import Sim

N_SEEDS = int(os.environ.get("DVS_RAFT_SEEDS", "20"))
ONLY = os.environ.get("DVS_RAFT_SEED")
SEEDS = [int(ONLY)] if ONLY else list(range(N_SEEDS))
FAULT_TICKS = 1200
ELECTION_MAX = 40


def fuzz(seed: int, fault_ticks: int = FAULT_TICKS) -> tuple[Sim, InvariantChecker]:
    rng = random.Random(f"fuzz-{seed}")
    sim = Sim(
        seed=seed,
        delay=(1, rng.choice([2, 4, 8])),
        loss=rng.choice([0.0, 0.05, 0.2]),
        duplicate=rng.choice([0.0, 0.05, 0.2]),
        max_entries_per_append=rng.choice([1, 3, 256]),
    )
    checker = sim.checker
    assert checker is not None
    writes = 0
    for _ in range(fault_ticks):
        r = rng.random()
        live = sim.live()
        if r < 0.30 and live:
            target = sim.leader() if rng.random() < 0.8 else rng.choice(live)
            if target is not None:
                sim.propose(target, f"w{writes}".encode())
                writes += 1
        elif r < 0.31 and len(sim.down) < 3 and live:
            sim.crash(rng.choice(live))
        elif r < 0.33 and sim.down:
            sim.restart(rng.choice(sorted(sim.down)))
        elif r < 0.34:
            members = list(sim.members)
            rng.shuffle(members)
            cut = rng.randint(1, len(members) - 1)
            sim.partition(members[:cut], members[cut:])
        elif r < 0.36:
            sim.heal()
        sim.step()
    # Faults stop: the run must converge (liveness once a majority is back).
    sim.heal()
    for m in sorted(sim.down):
        sim.restart(m)
    sim.loss = sim.duplicate = 0.0

    def converged(s: Sim) -> bool:
        leader = s.leader()
        if leader is None:
            return False
        lead = s.nodes[leader]
        if s.nodes[leader].commit_index < lead.log.last_index:
            return False
        return all(
            s.nodes[m].applied == lead.commit_index and s.nodes[m].term == lead.term
            for m in s.members
        )

    sim.run(60 * ELECTION_MAX, until=converged)
    checker.check(sim, full=True)
    return sim, checker


@pytest.mark.parametrize("seed", SEEDS)
def test_fuzz_keeps_every_invariant_and_converges(seed: int) -> None:
    sim, checker = fuzz(seed)
    leader = sim.leader()
    assert leader is not None, f"no leader after the faults stopped (seed {seed})"
    final = sim.commands(leader)
    for m in sim.members:
        assert sim.commands(m) == final, f"{m} did not converge (seed {seed})"
    assert sim.confirmed() <= set(final), f"a confirmed write was lost (seed {seed})"
    assert checker.checks >= FAULT_TICKS
