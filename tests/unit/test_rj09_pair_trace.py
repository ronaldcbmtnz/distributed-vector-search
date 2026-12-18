"""RJ-09: the time line of the representative pair, from synthetic logs, events and pairs."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from dvs.core.hashing import shard_for
from experiments import rj09_pair_trace as rj

T1 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC).timestamp()  # first death, containers' clock
OFFSET = 2.0  # the containers run 2 s ahead of the host (Docker Desktop)


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, UTC).isoformat(timespec="milliseconds")


def log(dt: float, component: str, event: str, **fields: Any) -> dict[str, Any]:
    return {"_t": T1 + dt, "ts": iso(T1 + dt), "component": component, "event": event, **fields}


def pair(i: int, start: float, write: str, took: float = 0.05, **extra: Any) -> rj.Pair:
    """A pair that started `start` s after the first death, stamped on the HOST clock."""
    t = T1 + start - OFFSET
    p = rj.Pair(i, f"pair-{i}", t, t_write_end=t + took, write=write, t_end=t + took + 0.05)
    if write == "ok":
        p.token = {"shard": 3, "seq": 100 + i}
        p.search, p.search_token, p.partial, p.coverage, p.hits_own = "ok", "own", False, 1.0, True
    for key, value in extra.items():
        setattr(p, key, value)
    return p


def test_ids_belong_to_the_requested_shard() -> None:
    ids = rj.ids_in_shard(3, 20, 8)
    assert len(set(ids)) == 20 and all(shard_for("demo", i, 8) == 3 for i in ids)


def test_cristian_keeps_the_shortest_round_trip() -> None:
    samples = [
        (100.0, 102.9, 101.0),  # round trip 1.0 s
        (200.0, 202.2, 200.2),  # 0.2 s: the tightest bound
        (300.0, 303.0, 300.6),
    ]
    offset, error = rj.cristian(samples)
    assert offset == pytest.approx(2.1) and error == pytest.approx(0.1)


def test_docker_events_keep_the_project_nodes_kill_die_and_start() -> None:
    def event(service: str, action: str, nanos: int, **attrs: str) -> str:
        attrs |= {"com.docker.compose.service": service, "name": f"dvs-f2-{service}-1"}
        return json.dumps({"Action": action, "timeNano": nanos, "Actor": {"Attributes": attrs}})

    lines = [
        event("n3", "start", 3_000_000_000),
        event("n1", "die", 1_500_000_000),
        event("n1", "kill", 1_400_000_000, signal="9"),
        event("n1", "create", 1_000_000_000),  # not kill, die or start: ignored
        event("other", "die", 1_000_000_000),  # not a node of the cluster
        "",
    ]
    assert rj.parse_docker_events(lines) == [
        {"t": 1.4, "node": "n1", "action": "kill", "signal": "9"},
        {"t": 1.5, "node": "n1", "action": "die"},
        {"t": 3.0, "node": "n3", "action": "start"},
    ]


def test_the_time_line_puts_kills_logs_and_client_on_one_clock() -> None:
    docker = [  # the daemon's clock = the containers' clock
        {"t": T1, "node": "n1", "action": "kill", "signal": "9"},
        {"t": T1 + 0.3, "node": "n2", "action": "kill", "signal": "9"},
        {"t": T1 + 0.3, "node": "n4", "action": "kill", "signal": "9"},  # not a victim
        {"t": T1 + 1.1, "node": "n1", "action": "die"},  # torn down later
        {"t": T1 + 1.4, "node": "n2", "action": "die"},
        {"t": T1 + 15.0, "node": "n1", "action": "start"},
        {"t": T1 + 15.4, "node": "n2", "action": "start"},
    ]
    journal = [{"event": "fault_applied", "ts": iso(T1 + 0.9 - OFFSET)}]  # later: not used
    logs = [
        log(-5.0, "storage-n2", "raft.election_started", shard=3),  # start-up: before t1
        log(1.1, "storage-n3", "raft.pre_vote_started", shard=3),
        log(1.2, "storage-n3", "raft.election_started", shard=3),
        log(1.3, "storage-n3", "raft.leader_elected", shard=3, term=2),
        log(1.3, "storage-n4", "raft.leader_elected", shard=5, term=2),  # another shard
        log(1.6, "gateway-n3", "leader.changed", shard=3, old="n1", new="n3", term=2),
        log(1.9, "gateway-n4", "leader.changed", shard=3, old="n1", new="n3", term=2),
        log(2.0, "storage-n3", "write.committed", shard=3, term=2, seq=120),
        log(16.0, "storage-n1", "storage.started", recovered_entries=420, recovery_ms=35.0),
        log(17.5, "storage-n1", "replica.ready", shard=0),
        log(18.2, "storage-n2", "replica.ready", shard=3),
        log(19.0, "storage-n4", "replica.ready", shard=1),  # not a victim
    ]
    stale_read = {"shard": 3, "replica": "s3/n2", "status": "ok", "applied_seq": 101}
    pairs = [
        pair(0, -0.4, "ok"),
        pair(
            1,
            -0.1,
            "unavailable",
            took=0.2,
            write_attempts=[["8081", "connection_lost"]],
            search="ok",
            search_token="previous",
            partial=False,
            coverage=1.0,
            shard_s=stale_read,
        ),
        pair(
            2,
            0.3,
            "deadline_exceeded",
            took=2.0,
            search="ok",
            search_token="previous",
            partial=True,
            coverage=0.875,
            missing=[{"shard": 1, "reason": "unserved"}],
            shard_s=stale_read,
        ),
        pair(3, 2.4, "ok", took=0.1),
        pair(4, 2.8, "ok"),
    ]
    probes = [  # host clock, like the pairs
        rj.Probe(T1 - 0.2 - OFFSET, T1 - 0.15 - OFFSET, "ok"),
        rj.Probe(T1 + 0.1 - OFFSET, T1 + 0.15 - OFFSET, "unavailable"),
        rj.Probe(T1 + 1.9 - OFFSET, T1 + 1.95 - OFFSET, "unavailable"),
        rj.Probe(T1 + 2.0 - OFFSET, T1 + 2.05 - OFFSET, "ok"),
    ]
    tl = rj.timeline(pairs, logs, journal, 3, ["n1", "n2"], OFFSET, docker, probes)
    assert tl["first_commit_in_shard"] == {"s": 2.0, "node": "n3", "term": 2, "seq": 120}
    assert tl["probe"] == {
        "writes": 4,
        "last_ok_before_kill_s": -0.15,
        "first_failed_s": 0.1,
        "first_ok_again_s": 2.05,
        "gap_s": 2.2,
        "failed_by_status": {"unavailable": 2},
    }
    assert tl["kill_source"] == "docker kill events (SIGKILL)"
    assert tl["kills_s"] == [0.0, 0.3] and tl["restarts_s"] == [15.0, 15.4]
    assert tl["torn_down_s"] == [1.1, 1.4]
    assert tl["last_write_ok_before_kill_s"] == pytest.approx(-0.35)
    assert (tl["pre_vote_s"], tl["election_s"]) == (1.1, 1.2)
    assert tl["leader_elected"] == {"s": 1.3, "node": "n3", "term": 2}
    assert tl["gateways_learned_s"] == [("n3", 1.6), ("n4", 1.9)]
    # pair 1 started before the death but was answered after it: it is in the window
    assert tl["first_write_failed"]["status"] == "unavailable"
    assert tl["first_write_failed"]["attempts"] == [["8081", "connection_lost"]]
    assert tl["first_write_ok_again"]["started_s"] == 2.4
    assert tl["first_write_ok_again"]["answered_s"] == pytest.approx(2.5)
    assert tl["client_write_gap_s"] == pytest.approx(2.85)
    assert tl["writes_in_window"] == {
        "total": 4,
        "ok": 2,
        "failed_by_status": {"unavailable": 1, "deadline_exceeded": 1},
        "unknown_outcome": 1,  # a 504 may have been applied
    }
    reads = tl["reads_while_writes_fail"]
    assert reads["tried"] == 2 and reads["answered"] == 2 and reads["partial"] == 1
    assert reads["min_coverage"] == 0.875 and reads["missing_reasons"] == {"unserved": 1}
    assert reads["shard_s_status"] == {"ok": 2}
    assert tl["storage_restarted"]["n1"] == {
        "s": 16.0,
        "recovered_entries": 420,
        "recovery_ms": 35.0,
    }
    assert tl["storage_restarted"]["n2"] is None
    assert tl["replicas_ready_again"] == 2 and tl["all_ready_s"] == 18.2
    table = rj.timeline_md(tl, 3, ["n1", "n2"])
    assert "Líder nuevo de s3 | n3 (término 2) a 1.3 s" in table
    assert "Fuente de los instantes del fallo: docker kill events (SIGKILL)." in table


def test_without_docker_events_the_journal_is_the_fallback() -> None:
    journal = [{"event": "fault_applied", "ts": iso(T1 - OFFSET)}]
    tl = rj.timeline([], [], journal, 3, ["n1"], OFFSET)
    assert tl["kill_source"] == "injector journal" and tl["kills_s"] == [0.0]
    with pytest.raises(ValueError, match="no kill found"):
        rj.timeline([], [], [{"event": "faults_started", "ts": iso(T1)}], 3, ["n1"], 0.0)
