"""experiments/rj_analysis.py on a synthetic run directory (what RJ-05..RJ-07 report)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from experiments import rj_analysis as rja

T0, T1 = 100.0, 110.0  # fault in place, first recovery action


def write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in records))


def op(op: str, t: float, gateway: str, outcome: str = "ok", **kw: Any) -> dict[str, Any]:
    return {
        "op": op,
        "t_inv_mono": t,
        "t_resp_mono": t + 0.05,
        "gateway": gateway,
        "outcome": outcome,
        "http_status": 200 if outcome == "ok" else 503,
        **kw,
    }


def ev(event: str, node: str, mono: float, **kw: Any) -> dict[str, Any]:
    return {"event": event, "node_id": node, "mono": mono, **kw}


def make_run(tmp_path: Path, faults: list[dict[str, Any]], **run: Any) -> Path:
    d = tmp_path / "run"
    (d / "run.json").parent.mkdir(parents=True, exist_ok=True)
    (d / "run.json").write_text(json.dumps({"status": "completed", **run}))
    journal = [{"event": "fault_applied", "mono": T0, **f} for f in faults]
    journal += [{"event": "fault_recovered", "mono": T1, **f} for f in faults]
    write_jsonl(d / "faults.jsonl", journal)
    return d


GW1, GW3 = "http://127.0.0.1:8081", "http://127.0.0.1:8083"


def test_pairs_split_failover_and_count_the_window(tmp_path: Path) -> None:
    d = make_run(
        tmp_path,
        [
            {"kind": "node-kill", "target": "n1", "fault": "node-kill:n1"},
            {"kind": "proc-kill", "target": "n2/gateway", "fault": "proc-kill:n2/gateway"},
        ],
        faults_applied=["node-kill:n1", "proc-kill:n2/gateway"],
        leaders_at_fault={"0": "n1", "1": "n3"},
        failover={"per_shard": {"s0": {"failover_s": 1.4}, "s1": {"failover_s": 0.1}}},
        history_check={"ok": True, "total_violations": 0, "writes": {"ok": 3}},
        durability_check={"lost": 0},
        ready_after_recovery={"seconds": 4.2},
    )
    write_jsonl(
        d / "client" / "history-a.jsonl",
        [
            op("search", T0 + 1, GW3, result_summary={"coverage": 1.0}),
            op("search", T0 + 2, GW3, result_summary={"coverage": 0.875}),
            op("upsert", T0 + 3, GW3),
            op("upsert", T0 + 4, GW3, outcome="timeout"),
            op("upsert", T1 + 1, GW3),  # after the window
        ],
    )
    write_jsonl(d / "logs" / "storage-n3-1.jsonl", [ev("raft.election_started", "n3", T0 + 1)])
    row = rja.pairs(rja.Run(d))
    assert row["storage_hit"] == ["n1"] and row["gateways_hit"] == ["n1", "n2"]
    assert row["leaderless_shards"] == [0]
    assert (row["failover_s_leaderless"], row["failover_s_others"]) == (1.4, 0.1)
    s, w = row["searches_during"], row["writes_during"]
    assert (s["complete"], s["partial"], s["min_coverage"]) == (1, 1, 0.875)
    assert (w["writes"], w["confirmed"]) == (2, 1)
    assert row["elections"] == 1 and row["lost"] == 0
    assert "1 / 1 (0.875)" in rja.pairs_markdown([row], {"run": "E"})


def test_partition_checks(tmp_path: Path) -> None:
    d = make_run(
        tmp_path,
        [{"kind": "partition", "target": "n1,n2|n3,n4,n5", "fault": "partition:n1,n2|n3,n4,n5"}],
        leaders_at_fault={"0": "n1", "1": "n4"},
        history_check={"ok": True, "total_violations": 0},
        durability_check={"lost": 0},
    )
    write_jsonl(
        d / "client" / "history-b.jsonl",
        [
            op("upsert", T0 + 3, GW1, outcome="timeout"),
            op("upsert", T0 + 9.99, GW1) | {"t_resp_mono": T1 + 2},  # answered after the heal
            op("search", T0 + 4, GW1, result_summary={"coverage": 1.0}),
            op(
                "get",
                T0 + 5,
                GW1,
                outcome="error",
                consistency="strong",
                client_id="r-minority-8081",
            ),
            op("get", T0 + 5, GW1, consistency="eventual", client_id="r-minority-8081"),
        ],
    )
    write_jsonl(
        d / "logs" / "storage-n1-1.jsonl",
        [
            ev("write.committed", "n1", T0 + 0.5),  # before the step-down: not counted
            ev("raft.stepped_down", "n1", T0 + 1.2, shard=0, reason="check_quorum"),
            ev("raft.pre_vote_started", "n1", T0 + 3),
            ev("raft.truncated", "n1", T1 + 1, shard=0, from_index=7),
        ],
    )
    write_jsonl(
        d / "logs" / "storage-n4-1.jsonl",
        [
            ev("raft.leader_elected", "n4", T0 + 1.5, shard=0, term=2),
        ],
    )
    out = rja.partition(rja.Run(d))
    assert out["minority"] == ["n1", "n2"] and out["leaders_isolated"] == [0]
    assert out["minority_commits_after_2s"] == 0
    assert out["confirmed_by_minority_before_heal"] == 0
    assert out["step_downs_check_quorum"] == [{"shard": 0, "node": "n1", "at_s": 1.2}]
    assert out["majority_new_leaders"][0]["term"] == 2
    assert (out["minority_pre_votes"], out["minority_elections"]) == (1, 0)
    assert out["searches_through_minority_after_2s"]["complete"] == 1
    assert out["probe_strong_gets"] == {"error/503": 1}
    assert out["probe_eventual_gets"] == {"ok/200": 1}
    assert out["truncated_after_heal"][0]["from_index"] == 7
    assert out["elections_after_heal"] == 0


def test_recovery_reads_the_restarted_incarnation(tmp_path: Path) -> None:
    d = make_run(
        tmp_path,
        [{"kind": "node-kill", "target": "n2", "fault": "node-kill:n2"}],
        ready_after_recovery={"seconds": 6.0},
        history_check={"ok": True},
        vectors=100,
    )
    write_jsonl(
        d / "logs" / "storage-n2-1.jsonl",
        [
            ev("storage.started", "n2", 1.0, incarnation="old", recovered_entries=0),
            ev(
                "storage.started",
                "n2",
                T1 + 2,
                incarnation="new",
                recovered_entries=500,
                recovery_ms=40,
            ),
            ev("replica.not_ready", "n2", T1 + 2, incarnation="new", shard=0, torn_tail_bytes=12),
            ev("replica.ready", "n2", T1 + 3, incarnation="new", shard=0, recovery_ms=900),
        ],
    )
    (d / "status_after.json").write_text(
        json.dumps(
            {
                "body": {
                    "replicas": [
                        {
                            "replica_id": "s0/n1",
                            "shard": 0,
                            "role": "leader",
                            "commit_seq": 9,
                            "applied_seq": 9,
                            "ready": True,
                        },
                        {
                            "replica_id": "s0/n2",
                            "shard": 0,
                            "role": "follower",
                            "applied_seq": 9,
                            "ready": True,
                        },
                    ]
                }
            }
        )
    )
    out = rja.recovery(rja.Run(d))
    node = out["nodes"]["n2"]
    assert (node["recovered_entries"], node["torn_tail_bytes"], node["replicas_ready"]) == (
        500,
        12,
        1,
    )
    assert node["ready_ms_max"] == 900 and out["caught_up_at_end"] is True


def test_gateways_split_searches_and_hedges_by_gateway(tmp_path: Path) -> None:
    """RJ-12: netem on n2 delays the replies of n2's gateway; G8 is checked per gateway."""
    d = make_run(tmp_path, [{"fault": "netem:n2;delay_ms=200", "kind": "netem", "target": "n2"}])
    gw2 = "http://127.0.0.1:8082"
    full = {"result_summary": {"coverage": 1.0}}
    slow = op("search", T0 + 1, gw2, **full) | {"t_resp_mono": T0 + 1.45}  # 450 ms
    write_jsonl(
        d / "client" / "history-c00.jsonl",
        [
            op("search", T0 - 1, gw2, **full),  # before the fault
            slow,
            op("search", T0 + 2, GW1, **full),
            op("search", T0 + 3, GW1, result_summary={"coverage": 0.875}),
            op("upsert", T0 + 4, GW1),  # not a search
            op("search", T1 + 1, gw2, **full),  # after: not counted
        ],
    )
    write_jsonl(
        d / "logs" / "gateway-n2-24.jsonl",
        [{"event": "search.hedge", "mono": T0 + 1.1}, {"event": "search.hedge", "mono": T1 + 1}],
    )
    write_jsonl(d / "logs" / "storage-n1-23.jsonl", [ev("raft.election_started", "n1", T0 - 5)])
    out = rja.gateways(rja.Run(d))
    assert out["over_g8_bound_during"] == 1
    n2, n1 = out["gateways"]["n2"], out["gateways"]["n1"]
    assert n2["during"]["over_g8_bound"] == 1 and n2["during"]["max_ms"] == 450.0
    assert n2["before"]["searches"] == 1 and n2["hedges_during"] == 1
    assert n1["during"]["searches"] == 2 and n1["during"]["partial"] == 1
    assert n1["during"]["over_g8_bound"] == 0 and n1["hedges_during"] == 0
    assert out["elections"] == {"raft.election_started": 0}  # before the fault: not counted


def test_reads_during_a_partition_against_the_predictions(tmp_path: Path) -> None:
    from experiments.runner_native import probe_ids

    ids = probe_ids("t", 2, "demo")  # one id in shard 0 (its leader is cut off), one in shard 1

    def get(shard: int, level: str, t: float, gateway: str, seq: int | None) -> dict[str, Any]:
        outcome = "error" if seq is None else "ok"
        extra = {"collection": "demo", "id": ids[shard], "consistency": level}
        return op("get", t, gateway, outcome, result_summary={"seq": seq}, **extra)

    d = make_run(
        tmp_path,
        [{"kind": "partition", "target": "n1,n2|n3,n4,n5"}],
        reads_in_fault={
            "window_s": 9.0,
            "num_shards": 2,
            "leaderless_shards": [0],
            "cut_off_nodes": ["n1", "n2"],
        },
    )
    ryw, dead = "read_your_writes", None
    write_jsonl(
        d / "client" / "history-reads-s0.jsonl",
        [
            get(0, "strong", T0 - 1, GW3, 5),  # before the fault
            get(0, "strong", T0 + 0.5, GW3, dead),
            get(0, ryw, T0 + 0.6, GW3, dead),  # no live replica reached the token...
            get(0, ryw, T0 + 0.7, GW1, 5),  # ...but one cut off had it: not a client of GW3
            get(0, "strong", T0 + 1.5, GW3, 6),
            get(0, ryw, T0 + 1.6, GW3, 6),
            get(1, "strong", T0 + 1, GW1, dead),
            get(1, "eventual", T0 + 0.5, GW1, 7),  # still settling
            get(1, "eventual", T0 + 2, GW1, 8),
            get(1, "eventual", T0 + 6, GW1, 8),
            get(0, "eventual", T0 + 2, GW1, 5),
            get(0, "eventual", T0 + 6, GW1, 9),  # the minority must not move on
            get(1, "strong", T0 + 9.5, GW1, 9),  # the heal has begun
            op("search", T0 + 1, GW3, result_summary={"coverage": 0.0}),
            op("search", T0 + 1, GW3, result_summary={"coverage": 0.5}),
        ],
    )

    def put(shard: int, t: float, seq: int) -> dict[str, Any]:
        return op("upsert", t, GW3, id=ids[shard], token={"shard": shard, "seq": seq})

    write_jsonl(
        d / "client" / "history-probe.jsonl",
        [put(0, T0 - 2, 5), put(0, T0 + 1.2, 6), put(1, T0 + 0.8, 8), put(1, T0 + 3, 9)],
    )
    write_jsonl(
        d / "logs" / "storage-n1-1.jsonl",
        [ev("raft.stepped_down", "n1", T0 + 1.3, shard=0, reason="check_quorum")],
    )
    write_jsonl(
        d / "logs" / "storage-n3-1.jsonl",
        [
            ev("raft.leader_elected", "n3", T0 - 50, shard=0, term=1),
            ev("raft.leader_elected", "n3", T0 + 0.9, shard=0, term=2),
        ],
    )
    write_jsonl(
        d / "logs" / "gateway-n3-1.jsonl",
        [
            ev("leader.changed", "n3", T0 + 1.1, shard=0, old="n1", new="n3"),
            ev("search.stale_redirect", "n3", T0 + 2, shard=0),
            ev("search.stale_redirect", "n3", T0 + 2, shard=0, query_id="q-1"),  # a search
        ],
    )
    write_jsonl(  # what a cut-off gateway knows does not count
        d / "logs" / "gateway-n1-1.jsonl",
        [ev("leader.changed", "n1", T0 + 5, shard=0, old="n1", new="n3")],
    )
    [r] = [rja.reads(rja.Run(d))]
    assert r["leaderless"] == {
        "s0": {
            "last_gateway_knew_s": 1.1,
            "strong_again_s": 1.55,
            "leader_elected_s": 0.9,
            "ryw_asked_before": 1,
            "ryw_answered_before": 0,
            "ryw_blocked": True,
        }
    }
    assert r["ryw_blocked_shards"] == 1
    # both answers of shard 0 through GW3 came after the write of position 6
    assert r["could_be_wrong"] == {"read_your_writes": 1, "strong": 1}
    assert r["stale_redirects_of_gets"] == 1
    assert r["minority"] == {
        "strong_asked": 1,
        "strong_answered": 0,
        "strong_while_the_old_leader_led": 0,
        "strong_an_answer_would_be_stale": 1,  # position 8 was confirmed at +0.85
        "two_leaders_at_once_s_max": 0.4,
        "eventual_after_1s": 4,
        "eventual_after_1s_stale": 2,  # position 5 at +2 (6 was confirmed), and 8 at +6 (9 was)
        "eventual_confirmed_writes_missed_max": 1,
        "ryw_answered": 1,
        "ryw_last_answer_s": 0.75,
        "ryw_answered_after_4s": 0,
        "ids_read_after_1s": 2,
        "ids_whose_version_changed_after_1s": 1,
    }
    assert r["searches_during"]["partial"] == 2 and r["searches_with_no_shard"] == 1
