"""J-16: the analysis pieces of the phase 2 runner. The full run against Docker is recorded in
docs/PLAN_FASE2.md (J-16)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import pytest

from experiments import runner_native as rn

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
        ({"scenario": "e3", "fault": ["node-kill:n1"]}, "without fault"),
        ({"fault": ["explode:n1"]}, "bad fault"),
        ({"fault": ["node-kill:n1"], "fault_duration": 0}, "duration"),
        ({"fault": ["node-kill:n1"], "output_dir": Path("/elsewhere")}, "under runs"),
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
    assert rn._validate(args(fault=["proc-kill:leader:s0/storage", "node-kill:n4"]))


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
    from dvs.core.hashing import shard_for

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
