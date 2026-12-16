"""The RJ scripts' reading of /v1/admin/status (A7), including unreachable replicas."""

from __future__ import annotations

from typing import Any

from experiments import native_status as ns


def rep(shard: int, node: str, role: str, **kw: Any) -> dict[str, Any]:
    base = {"replica_id": f"s{shard}/{node}", "shard": shard, "node_id": node, "role": role}
    base.update(ready=True, incarnation=f"inc-{node}", applied_seq=10, commit_seq=10, term=2)
    base.update(kw)
    return base


def status(*replicas: dict[str, Any]) -> dict[str, Any]:
    return {"replicas": list(replicas), "nodes": []}


def test_summary_and_leader_node_skip_unreachable_replicas() -> None:
    st = status(
        rep(0, "n1", "leader"),
        rep(1, "n1", "leader"),
        rep(2, "n2", "leader"),
        {"replica_id": "s0/n3", "shard": 0, "error": "unreachable"},
    )
    s = ns.summary(st)
    assert s["ready"] == 3 and s["unreachable"] == ["s0/n3"]
    assert s["leaders_per_node"] == {"n1": 2, "n2": 1} and s["terms"] == [2]
    assert ns.leader_node(st) == "n1"


def test_restarted_needs_a_new_incarnation_and_every_replica_ready() -> None:
    down = status({"replica_id": "s0/n3", "shard": 0, "error": "unreachable"})
    assert not ns.restarted(down, "n3", "inc-n3")
    assert not ns.restarted(status(rep(0, "n3", "follower")), "n3", "inc-n3")  # same process
    back = status(
        rep(0, "n3", "follower", incarnation="new"),
        rep(1, "n3", "follower", ready=False, incarnation="new"),
    )
    assert not ns.restarted(back, "n3", "inc-n3")  # one replica still catching up
    assert ns.restarted(status(rep(0, "n3", "follower", incarnation="new")), "n3", "inc-n3")


def test_caught_up_compares_with_the_leaders_commit() -> None:
    lead = rep(0, "n1", "leader", commit_seq=20, applied_seq=20)
    assert not ns.caught_up(status(lead, rep(0, "n3", "follower", applied_seq=19)), "n3")
    assert ns.caught_up(status(lead, rep(0, "n3", "follower", applied_seq=20)), "n3")
