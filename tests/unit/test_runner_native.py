"""J-16: the analysis pieces of the phase 2 runner. The full run against Docker is recorded in
docs/PLAN_FASE2.md (J-16)."""

from __future__ import annotations

import argparse
import json
import threading
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import pytest

from dvs.core.hashing import shard_for
from experiments import runner_native as rn
from experiments.history_checker import check_histories

ROOT = Path(__file__).resolve().parents[2]


def write(item: str, shard: int, start: float, end: float, outcome: str = "ok") -> dict[str, Any]:
    return {
        "op": "upsert",
        "collection": "demo",
        "id": item,
        "t_inv_mono": start,
        "t_resp_mono": end,
        "outcome": outcome,
        "token": {"shard": shard, "seq": 1} if outcome == "ok" else None,
    }


def test_failover_counts_only_writes_started_after_the_fault() -> None:
    histories = [
        write("a", 0, 9.0, 12.5),  # in flight at the fault (t=10): not counted
        write("b", 0, 10.5, 13.0),
        write("c", 0, 11.0, 11.4),  # started later, confirmed first
        write("d", 1, 10.2, 10.3),
        write("e", 1, 10.1, 10.6, outcome="timeout"),
    ]
    result = rn.failover_per_shard(histories, fault_mono=10.0, shards=[0, 1, 2])
    assert result["per_shard"]["s0"]["failover_s"] == pytest.approx(1.4)
    assert result["per_shard"]["s1"]["failover_s"] == pytest.approx(0.3)
    assert result["per_shard"]["s2"] == {
        "failover_s": None,
        "writes_after": 0,
        "failed_writes_after_fault_all_shards": 1,
    }
    assert result["max_failover_s"] == pytest.approx(1.4)


def test_events_are_counted_inside_the_run_window(tmp_path: Path) -> None:
    def event(name: str, ts: str, **extra: Any) -> str:
        return json.dumps({"event": name, "ts": ts, **extra})

    (tmp_path / "storage-n1-19.jsonl").write_text(
        "\n".join(
            [
                event("raft.election_started", "2026-12-16T10:00:01+00:00"),
                event("raft.leader_elected", "2026-12-16T10:00:02+00:00"),
                event("raft.stepped_down", "2026-12-16T10:00:03+00:00", reason="check_quorum"),
                event("raft.stepped_down", "2026-12-16T10:00:04+00:00", reason="higher_term"),
                event("raft.election_started", "2026-12-16T09:00:00+00:00"),  # an older run
                event("storage.started", "2026-12-16T10:00:01+00:00"),  # not counted
                "{not json",
            ]
        ),
        encoding="utf-8",
    )
    (tmp_path / "gateway-n1-20.jsonl").write_text(
        event("raft.truncated", "2026-12-16T10:00:01+00:00"), encoding="utf-8"
    )  # only storage logs count
    counted = rn.count_events(tmp_path, "2026-12-16T09:59:59.000Z", "2026-12-16T10:01:00.000Z")
    assert counted["events"]["raft.election_started"] == 1
    assert counted["events"]["raft.leader_elected"] == 1
    assert counted["events"]["raft.truncated"] == 0
    assert counted["stepped_down_by_reason"] == {"check_quorum": 1, "higher_term": 1}


def test_elections_from_status_survive_a_restarted_replica() -> None:
    def status(**elections: int) -> dict[str, Any]:
        return {
            "body": {"replicas": [{"replica_id": r, "elections": n} for r, n in elections.items()]}
        }

    before = status(**{"s0/n1": 2, "s0/n2": 1})
    after = status(**{"s0/n1": 5, "s0/n2": 0, "s1/n3": 1})  # s0/n2 restarted, s1/n3 is new
    assert rn.elections_from_status(before, after) == 3 + 0 + 1


def test_written_ids_include_every_attempt() -> None:
    histories = [
        write("a", 0, 1, 2),
        write("b", 0, 1, 2, outcome="timeout"),
        {**write("c", 0, 1, 2, outcome="error"), "op": "delete"},
        {"op": "get", "collection": "demo", "id": "d"},
        {**write("e", 0, 1, 2), "collection": "other"},
    ]
    assert rn.written_ids(histories, "demo") == ["a", "b", "c"]


def test_nodes_hit_by_the_faults() -> None:
    tokens = [
        {"kind": "node-kill", "target": "n2"},
        {"kind": "proc-kill", "target": "n1/storage"},
        {"kind": "proc-kill", "target": "n4/gateway"},  # the storage of n4 keeps running
        {"kind": "native-delay", "target": "all"},
    ]
    assert rn.hit_nodes(tokens) == ["n1", "n2"]
    assert rn.hit_nodes([{"kind": "partition", "target": "n1,n2|n3,n4,n5"}]) == [
        "n1",
        "n2",
        "n3",
        "n4",
        "n5",
    ]


def test_leaders_from_an_admin_status() -> None:
    body = {
        "replicas": [
            {"shard": 0, "node_id": "n3", "role": "leader"},
            {"shard": 0, "node_id": "n1", "role": "follower"},
            {"shard": 1, "node_id": "n5", "role": "leader"},
        ]
    }
    assert rn.leaders({"body": body}) == {0: "n3", 1: "n5"}
    assert rn.leaders(None) == {}


def args(**overrides: Any) -> argparse.Namespace:
    parsed = rn._parser().parse_args(["--run-id", "t", "--output-dir", str(ROOT / "runs")])
    for key, value in overrides.items():
        setattr(parsed, key, value)
    return parsed


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"run_id": "bad id!"}, "run id"),
        ({"scenario": "e1", "clients": 3}, "even"),
        ({"k": 101}, "at most k = 100"),
        ({"scenario": "mix"}, "needs it"),
        ({"scenario": "e1", "write_percent": 20}, "goes with --scenario mix"),
        ({"scenario": "mix", "write_percent": 100}, "1..99"),
        ({"scenario": "e1", "hot_shard": 0}, "for --scenario mix, e3, duplicate or replay"),
        ({"scenario": "duplicate"}, "duplicate or replay, which need it"),
        ({"scenario": "replay"}, "duplicate or replay, which need it"),
        ({"scenario": "e1", "resend_after": 0}, "goes with --scenario duplicate"),
        ({"scenario": "duplicate", "resend_after": -1}, "0..10000 ms"),
        ({"scenario": "duplicate", "resend_after": 0, "filter_percent": 9}, "search"),
        ({"scenario": "e3", "hot_shard": -1}, "a shard number"),
        ({"scenario": "e3", "filter_percent": 90}, "with searches"),
        ({"filter_percent": 0}, "1..100"),
        ({"client_timeout": 0.0}, "client-timeout"),
        ({"scenario": "load", "clients": 4}, "--clients 1"),
        ({"scenario": "load", "clients": 1, "filter_percent": 9}, "with searches"),
        ({"scenario": "load", "clients": 1, "hot_shard": 0}, "duplicate or replay"),
        ({"scenario": "read-back", "clients": 3}, "needs it"),
        ({"scenario": "e1", "read_after": [0]}, "goes with --scenario read-back"),
        ({"scenario": "read-back", "clients": 4, "read_after": [0]}, "multiple of 3"),
        (
            {"scenario": "read-back", "clients": 3, "read_after": [0], "fault": ["node-kill:n1"]},
            "without other writes",
        ),
        ({"scenario": "read-back", "clients": 3, "read_after": [0], "filter_percent": 9}, "search"),
        ({"fault": ["explode:n1"]}, "bad fault"),
        ({"fault": ["node-kill:n1"], "fault_duration": 0}, "duration"),
        ({"fault": ["node-kill:n1"], "output_dir": Path("/elsewhere")}, "under runs"),
        ({"probe_reads": True}, "give a --fault"),
    ],
)
def test_bad_arguments_are_refused_before_anything_runs(
    overrides: dict[str, Any], message: str
) -> None:
    with pytest.raises(Exception, match=message):
        rn._validate(args(**overrides))


def test_the_default_run_uses_the_five_gateways_with_retries() -> None:
    parsed = args()
    assert parsed.gateways.split(",") == [f"http://127.0.0.1:808{i}" for i in range(1, 6)]
    assert parsed.max_retries == 3 and parsed.final_reads is True
    assert parsed.probe_reads is False  # the runs of phase 2 do not change
    assert parsed.client_timeout == 10.0
    assert parsed.write_percent is parsed.hot_shard is parsed.filter_percent is None
    assert rn._validate(args(fault=["proc-kill:leader:s0/storage", "node-kill:n4"]))
    # F12 with the fall of the leader of the shard where the writes meet
    assert rn._validate(args(scenario="e3", hot_shard=0, fault=["node-kill:leader:s0"]))


def test_the_native_report_section() -> None:
    run = {
        "gateways": ["http://127.0.0.1:8081"],
        "max_retries": 3,
        "faults": ["node-kill:leader:s0"],
        "faults_applied": ["node-kill:n3"],
        "fault_status": "recovered",
        "leaders_at_fault": {"0": "n3"},
        "failover": {
            "per_shard": {"s0": {"failover_s": 1.2, "writes_after": 9}},
            "max_failover_s": 1.2,
        },
        "ready_after_recovery": {"nodes": ["n3"], "seconds": 6.5},
        "raft_events": {"events": {"raft.election_started": 2}, "stepped_down_by_reason": {}},
        "elections_from_status": 2,
        "history_check": {
            "ok": True,
            "total_violations": 0,
            "invalid": 0,
            "writes": {"ok": 9},
            "reads": {"final": 9},
            "violations": {"lost_write": 0},
        },
        "final_reads": {"ids": 9, "found": 9, "not_found": 0, "failed": 0},
    }
    text = rn.native_report(run)
    assert "| s0 | n3 | 1.2 | 9 |" in text
    assert "every replica ready 6.5 s" in text
    assert "ok: **True**" in text and "node-kill:n3" in text


def test_the_write_probe_has_one_id_in_every_shard() -> None:
    ids = rn.probe_ids("run-1", 8, "demo")
    assert [shard_for("demo", item, 8) for item in ids] == list(range(8))
    assert len(set(ids)) == 8


class FlakyBatches:
    """The first time each item is sent it fails as unknown; afterwards it is confirmed."""

    def __init__(self, always_fail: set[str] = frozenset()) -> None:  # type: ignore[assignment]
        self.sent: list[tuple[str, str]] = []
        self.always_fail = always_fail

    def batch(self, collection: str, items: list[dict[str, Any]]) -> dict[str, Any]:
        results = []
        for item in items:
            first = all(i != item["id"] for i, _ in self.sent)
            self.sent.append((item["id"], item["request_id"]))
            ok = not first and item["id"] not in self.always_fail
            results.append({"id": item["id"], "ok": ok})
        return {"results": results}


def dataset(tmp_path: Path, n: int = 5) -> Path:
    import numpy as np

    np.save(tmp_path / "vectors.npy", np.zeros((n, 2), dtype=np.float32))
    (tmp_path / "ids.txt").write_text("\n".join(f"v{i}" for i in range(n)), encoding="utf-8")
    (tmp_path / "metadata.jsonl").write_text("\n".join("{}" for _ in range(n)), encoding="utf-8")
    return tmp_path


def test_the_loader_retries_unconfirmed_items_with_the_same_request_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(rn.time, "sleep", lambda s: None)
    client = FlakyBatches()
    result = rn.load_with_retries(client, "demo", dataset(tmp_path), "r1", batch_size=2)  # type: ignore[arg-type]
    assert result == {"loaded": 5, "retried_items": 5}
    for item in {i for i, _ in client.sent}:
        assert len({rid for i, rid in client.sent if i == item}) == 1  # one request_id per item


def test_the_loader_gives_up_after_its_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(rn.time, "sleep", lambda s: None)
    client = FlakyBatches(always_fail={"r1-v3"})
    with pytest.raises(RuntimeError, match="not confirmed"):
        rn.load_with_retries(client, "demo", dataset(tmp_path), "r1", batch_size=10)  # type: ignore[arg-type]


# ───────────────────────────── RJ-14: reads during the fault ─────────────────────────────

SHARDS = 8
ITEMS = rn.probe_ids("t", SHARDS, "demo")  # ITEMS[s] lives in shard s
PARTITION = [{"kind": "partition", "target": "n1,n2|n3,n4,n5"}]


def probe(gateways: str, out: Path, seconds: float) -> dict[str, list[dict[str, Any]]]:
    """Both probes together, as the runner starts them; the read histories by file name."""
    confirmed, stop = rn.ConfirmedSeqs(), threading.Event()
    common: dict[str, Any] = {"num_shards": SHARDS, "stop": stop, "confirmed": confirmed}
    threads = [
        threading.Thread(
            target=rn.write_probe,
            args=(gateways, "dev-key-rw", "demo", "t", 128),
            kwargs={"history_path": out / "history-probe.jsonl", "interval_s": 0.05, **common},
        ),
        threading.Thread(
            target=rn.read_probe,
            args=(gateways, "dev-key-rw", "demo", "t"),
            kwargs={"history_path": out / "history-reads.jsonl", "interval_s": 0.05, **common},
        ),
    ]
    for thread in threads:
        thread.start()
    time.sleep(seconds)
    stop.set()
    for thread in threads:
        thread.join(timeout=20)
        assert not thread.is_alive()
    return {
        path.name: [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        for path in sorted(out.glob("history-reads-*.jsonl"))
    }


def test_the_read_probe_asks_every_shard_for_the_three_levels(
    stub_port: int, tmp_path: Path
) -> None:
    # three names of one stub: three gateways for the SDK, as many as are left with two nodes down
    gateways = [f"http://{host}:{stub_port}" for host in ("127.0.0.1", "localhost", "LOCALHOST")]
    histories = probe(",".join(gateways), tmp_path, 2.0)
    assert set(histories) == {
        f"history-reads-s{s}-{level}.jsonl" for s in range(SHARDS) for level in rn.READ_LEVELS
    }
    seen: dict[str, set[str]] = defaultdict(set)
    for name, records in histories.items():
        shard, level = name.removeprefix("history-reads-s").removesuffix(".jsonl").split("-")
        assert records and {r["consistency"] for r in records} == {level}
        assert {r["id"] for r in records} == {ITEMS[int(shard)]}
        assert all(r["outcome"] == "ok" for r in records)  # nothing read before it was written
        if level == "read_your_writes":  # a real token: with 0 any replica would do
            assert all(r["min_seq"] > 0 for r in records)
            assert all(r["result_summary"]["seq"] >= r["min_seq"] for r in records)
        else:
            assert all(r["min_seq"] is None for r in records)
        seen[level] |= {r["gateway"] for r in records}
    # each level takes its own turn: none is stuck to one gateway
    assert all(seen[level] == set(gateways) for level in rn.READ_LEVELS), seen
    report = check_histories([tmp_path])
    assert report["ok"] is True, report["examples"]
    assert all(report["reads"][level] > 0 for level in rn.READ_LEVELS)


def test_the_read_probe_does_not_retry_on_another_gateway(stub_port: int, tmp_path: Path) -> None:
    """A gateway that cannot serve a read must be seen failing, not hidden by a retry."""
    dead = "http://127.0.0.1:1"
    histories = probe(f"{dead},http://127.0.0.1:{stub_port}", tmp_path, 3.0)
    records = [r for rs in histories.values() for r in rs]
    failed = [r for r in records if r["outcome"] != "ok"]
    assert failed and len(failed) < len(records)
    assert all([a["gateway"] for a in r["failed_attempts"]] == [dead] for r in failed)
    assert all(r["failed_attempts"] == [] for r in records if r["outcome"] == "ok")


def read(
    shard: int,
    level: str,
    start: float,
    seq: int | None = 1,
    *,
    took: float = 0.01,
    status: int | None = 200,
    error: str | None = None,
    gateway: str = "n3",
) -> dict[str, Any]:
    url = rn.GATEWAYS[gateway]
    answered = status is not None
    return {
        "client_id": "reads",
        "op": "get",
        "collection": "demo",
        "id": ITEMS[shard],
        "t_inv_mono": start,
        "t_resp_mono": start + took,
        "outcome": "ok" if status == 200 else "error",
        "http_status": status,
        "error_code": error,
        "result_summary": {"seq": seq} if status == 200 else None,
        "consistency": level,
        "min_seq": seq if level == "read_your_writes" else None,
        "gateway": url if answered else None,
        "failed_attempts": [] if answered else [{"gateway": url, "error": "connect_error"}],
    }


def confirmed_write(shard: int, seq: int, start: float, end: float) -> dict[str, Any]:
    return {
        **write(ITEMS[shard], shard, start, end),
        "request_id": f"r{shard}-{seq}",
        "token": {"shard": shard, "seq": seq},
    }


LEADERS = {s: "n1" if s == 0 else "n4" for s in range(SHARDS)}
KILLED = [{"kind": "node-kill", "target": "n1"}]


def in_fault(histories: list[dict[str, Any]], tokens: list[dict[str, Any]]) -> dict[str, Any]:
    return rn.reads_in_fault(histories, tokens, LEADERS, 10.0, 20.0, SHARDS)


def counts(answered: int = 0, http_503: int = 0, other: int = 0, unmatched: int = 0) -> Any:
    return {
        "answered": answered,
        "http_503": http_503,
        "other": other,
        "unmatched": unmatched,
    }


def test_only_reads_inside_the_fault_are_counted_by_level_and_outcome() -> None:
    histories = [
        confirmed_write(0, 1, 1, 2),
        confirmed_write(1, 1, 1, 2),
        read(0, "strong", 9.99, took=0.5),  # started before the fault was in place
        read(0, "strong", 19.9, took=0.5),  # answered once the recovery had begun
        read(0, "strong", 25.0),  # a final read
        read(0, "strong", 10.5, status=503, error="unavailable"),
        read(0, "strong", 12.0),
        read(0, "read_your_writes", 11.0),
        read(0, "eventual", 11.0),
        read(0, "eventual", 11.5, seq=7),  # no confirmed write left version 7
        read(0, "eventual", 12.0, status=404, error="not_found"),  # an answer: it can be judged
        read(1, "eventual", 12.0, status=504, error="deadline_exceeded"),
        read(1, "eventual", 13.0, status=None, gateway="n1"),  # a dead gateway
        {"op": "search", "t_inv_mono": 11.0, "t_resp_mono": 11.1, "outcome": "ok"},
    ]
    result = in_fault(histories, KILLED)
    assert result["leaderless_shards"] == [0] and result["window_s"] == 10.0
    assert result["leaderless"] == {
        "eventual": counts(answered=3, unmatched=1),
        "read_your_writes": counts(answered=1),
        "strong": counts(answered=1, http_503=1),
    }
    assert result["all"]["eventual"] == counts(answered=3, other=2, unmatched=1)
    assert result["checked"] is True
    assert "via_cut_off_gateways" not in result  # nothing is cut off when a node dies


def test_a_level_with_no_answer_in_the_leaderless_shards_is_not_checked() -> None:
    """What went wrong before RJ-14: 0 violations, but no read the checker could judge."""
    histories = [
        confirmed_write(0, 1, 1, 2),
        read(0, "eventual", 11.0),
        read(0, "read_your_writes", 11.0),
        read(0, "strong", 11.0, status=503, error="unavailable"),
        read(1, "strong", 11.0),  # answered, but its shard never lost its leader
    ]
    assert in_fault(histories, KILLED)["checked"] is False
    assert in_fault([*histories, read(0, "strong", 12.0)], KILLED)["checked"] is True
    # without leaderless shards (two gateways, say) every shard counts
    gateway = [{"kind": "proc-kill", "target": "n1/gateway"}]
    assert in_fault(histories, gateway)["checked"] is True
    assert in_fault(histories, gateway)["leaderless_shards"] == []


def test_without_a_majority_only_eventual_has_to_be_answered() -> None:
    """With three nodes down `strong` cannot answer: that is the right behaviour, not a run that
    proves nothing."""
    three = [{"kind": "node-kill", "target": n} for n in ("n1", "n4", "n5")]
    histories = [
        confirmed_write(0, 1, 1, 2),
        read(0, "eventual", 11.0),
        read(0, "read_your_writes", 11.0, status=503, error="unavailable"),
        read(0, "strong", 11.0, status=503, error="unavailable"),
    ]
    found = in_fault(histories, three)
    assert (found["majority"], found["checked"]) == (False, True)
    assert in_fault(histories[2:], three)["checked"] is False
    assert in_fault(histories, three[:2])["majority"] is True
    assert in_fault(histories, three[:2])["checked"] is False


def test_a_partition_counts_the_reads_by_the_side_of_their_gateway() -> None:
    assert rn.nodes_without_leadership(PARTITION) == ["n1", "n2"]  # not the majority
    histories = [
        confirmed_write(0, 1, 1, 2),
        read(0, "strong", 11.0, status=503, error="unavailable", gateway="n2"),
        read(0, "strong", 11.0, gateway="n3"),
        read(0, "eventual", 11.0, gateway="n1"),
        read(0, "eventual", 11.0, status=None, gateway="n1"),
    ]
    result = in_fault(histories, PARTITION)
    assert result["cut_off_nodes"] == ["n1", "n2"] and result["leaderless_shards"] == [0]
    assert result["via_cut_off_gateways"]["strong"] == counts(http_503=1)
    assert result["via_cut_off_gateways"]["eventual"] == counts(answered=1, other=1)
    assert result["via_other_gateways"]["strong"] == counts(answered=1)


def test_a_stopped_gateway_takes_no_leader_with_it() -> None:
    tokens = [
        {"kind": "node-kill", "target": "n5"},
        {"kind": "proc-pause", "target": "n2/storage"},
        {"kind": "proc-kill", "target": "n4/gateway"},
        {"kind": "netem", "target": "n3"},
    ]
    assert rn.nodes_without_leadership(tokens) == ["n2", "n5"]


@pytest.mark.parametrize(
    ("level", "kind"),
    [("strong", "stale_strong_read"), ("read_your_writes", "read_your_writes")],
)
def test_a_late_read_during_the_fault_fails_the_checker(
    level: str, kind: str, tmp_path: Path
) -> None:
    """The new leader confirmed version 5 and then a read, in the fault, still shows version 1."""
    late = {**read(0, level, 13.0, seq=1), "min_seq": 5 if level == "read_your_writes" else None}
    histories = [
        confirmed_write(0, 1, 1, 2),
        confirmed_write(0, 5, 11, 12),
        late,
        confirmed_write(0, 6, 21, 22),  # the workload goes on: `late` is not a final read
    ]
    path = tmp_path / "history-reads-s0.jsonl"
    path.write_text("".join(json.dumps(h) + "\n" for h in histories), encoding="utf-8")
    report = check_histories([tmp_path])
    assert report["ok"] is False and report["violations"][kind] == 1, report["violations"]
    assert in_fault(histories, KILLED)["leaderless"][level]["answered"] == 1  # and it was counted


def test_the_report_shows_the_reads_of_the_fault() -> None:
    histories = [confirmed_write(0, 1, 1, 2), read(0, "strong", 11.0, gateway="n3")]
    text = rn.native_report({"reads_in_fault": in_fault(histories, PARTITION)})
    assert "| leaderless | `strong` | 1 | 0 | 0 | 0 |" in text
    assert "| via_cut_off_gateways | `strong` | 0 | 0 | 0 | 0 |" in text
    assert "every level answered where it matters: **False**" in text
    assert "Reads during the fault" not in rn.native_report({})
