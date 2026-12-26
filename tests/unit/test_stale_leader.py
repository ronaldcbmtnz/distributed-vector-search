"""F10: what it costs that a gateway still believes in the old leader, from logs made by hand."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from experiments import record_f3
from experiments.exp_native import verdict
from experiments.stale_leader import stale_leader
from tests.unit.test_catalog_f3 import catalog
from tests.unit.test_exp_native import GOOD_FAULT

T0 = datetime(2026, 12, 26, 10, tzinfo=UTC).timestamp()
GATEWAYS = ["http://127.0.0.1:8081", "http://127.0.0.1:8082"]


def ts(at: float) -> str:
    return datetime.fromtimestamp(T0 + at, UTC).isoformat(timespec="milliseconds")


def learned(at: float, new: str | None, version: int, shard: int = 0) -> dict[str, Any]:
    event = {"ts": ts(at), "event": "leader.changed", "shard": shard, "old": None}
    return {**event, "new": new, "map_version": version}


def refused(at: float, event: str = "write.not_leader_retry") -> dict[str, Any]:
    return {"ts": ts(at), "event": event, "shard": 0, "replica": "s0/n1"}


def elected(at: float, node: str, shard: int = 0) -> dict[str, Any]:
    return {"ts": ts(at), "event": "raft.leader_elected", "shard": shard, "node_id": node}


def write(sent: float, answered: float, by: int, failed: Sequence[int] = ()) -> dict[str, Any]:
    return {
        "request_id": f"r{sent}",
        "outcome": "ok",
        "token": {"shard": 0, "seq": 1},
        "t_inv_wall": ts(sent),
        "t_inv_mono": 500.0 + sent,
        "t_resp_mono": 500.0 + answered,
        "gateway": GATEWAYS[by - 1],
        "failed_attempts": [{"gateway": GATEWAYS[n - 1], "error": "unavailable"} for n in failed],
    }


def measure(
    tmp_path: Path, gateways: dict[int, list[Any]], elections: list[Any], writes: list[Any]
) -> dict[str, Any]:
    for n, events in gateways.items():
        lines = [json.dumps({"component": f"gateway-n{n}", **e}) for e in events]
        text = "\n".join([*lines, '{"ts": "2026-12-26T10:00:09", "event": "leader.chan'])
        (tmp_path / f"gateway-n{n}-24.jsonl").write_text(text, encoding="utf-8")
    text = "\n".join(json.dumps(e) for e in elections)
    (tmp_path / "storage-n1-9.jsonl").write_text(text, encoding="utf-8")
    found = stale_leader(tmp_path, ts(1), ts(60), writes, GATEWAYS)
    assert found is not None
    return found


def test_a_refused_write_teaches_its_gateway_and_is_confirmed(tmp_path: Path) -> None:
    found = measure(
        tmp_path,
        {
            1: [learned(0, "n1", 2), learned(10.050, "n2", 3), refused(10.050)],
            2: [learned(0, "n1", 2), learned(10.300, "n2", 3)],  # the poll told it
        },
        [elected(-5, "n1"), elected(10, "n2")],
        [write(10.045, 10.070, by=1), write(10.046, 10.060, by=2)],  # the other one went well
    )
    assert (found["redirected_writes"], found["by_gateway"]) == (1, {"n1": 1})
    assert (found["confirmed"], found["elsewhere"], found["sent_after_learning"]) == (1, 0, 0)
    assert found["answer_ms"] == {"p50": 20.0, "max": 20.0}
    # the first idea of a gateway corrects nothing
    assert (found["corrections"], found["by_refusal"]) == (2, 1)
    assert found["wrong_ms"] == {"p50": 175.0, "max": 300.0}


def test_each_redirection_takes_a_different_write(tmp_path: Path) -> None:
    found = measure(
        tmp_path,
        {1: [learned(0, "n1", 2), learned(10.05, "n2", 3), refused(10.05), refused(10.051)]},
        [elected(10, "n2")],
        [write(10.045, 10.070, by=1)],
    )
    assert (found["redirected_writes"], found["confirmed"]) == (2, 1)


def test_the_second_try_fails_and_another_gateway_confirms_it(tmp_path: Path) -> None:
    found = measure(
        tmp_path,
        {1: [learned(0, "n1", 2), learned(10.05, "n2", 3), refused(10.05)]},
        [elected(10, "n2")],
        [write(10.045, 10.070, by=2, failed=[1])],
    )
    assert (found["confirmed"], found["elsewhere"], found["answer_ms"]) == (0, 1, None)


def test_a_write_that_goes_to_the_old_leader_after_its_gateway_learned(tmp_path: Path) -> None:
    """What a copy of the shard map with an expiry time does."""
    found = measure(
        tmp_path,
        {1: [learned(0, "n1", 2), learned(10.05, "n2", 3), refused(10.4)]},
        [elected(10, "n2")],
        [write(10.395, 10.420, by=1)],
    )
    assert (found["confirmed"], found["sent_after_learning"], found["by_refusal"]) == (1, 1, 0)


def test_a_later_write_is_not_blamed_when_an_earlier_one_explains_it(tmp_path: Path) -> None:
    """Both are in flight at the redirection, and the later one, sent straight to the new leader,
    is answered first."""
    found = measure(
        tmp_path,
        {1: [learned(0, "n1", 2), learned(10.05, "n2", 3), refused(10.1)]},
        [elected(10, "n2")],
        [write(10.06, 10.12, by=1), write(10.04, 10.2, by=1)],
    )
    assert (found["confirmed"], found["sent_after_learning"]) == (1, 0)
    assert found["answer_ms"] == {"p50": 100.0, "max": 100.0}


def test_a_gateway_that_starts_again_had_no_old_leader(tmp_path: Path) -> None:
    """In the container that comes back, the gateway may even have the same pid."""
    found = measure(
        tmp_path,
        {1: [learned(0, "n1", 2), learned(0, "n1", 3, shard=1), learned(30, "n2", 2)]},
        [elected(10, "n2")],
        [],
    )
    assert (found["corrections"], found["wrong_ms"]) == (0, None)


def test_a_gateway_that_first_hears_of_no_leader_was_wrong_until_the_new_one(
    tmp_path: Path,
) -> None:
    found = measure(
        tmp_path,
        {1: [learned(0, "n1", 2), learned(9.9, None, 3), learned(10.2, "n2", 4)]},
        [elected(10, "n2")],
        [],
    )
    assert (found["corrections"], found["wrong_ms"]) == (1, {"p50": 200.0, "max": 200.0})


def test_what_happened_before_the_run_is_not_counted(tmp_path: Path) -> None:
    found = measure(
        tmp_path,
        {1: [learned(0, "n1", 2), learned(0.5, "n2", 3), refused(0.5)]},
        [elected(0.4, "n2")],
        [write(0.4, 0.6, by=1)],
    )
    assert (found["redirected_writes"], found["corrections"], found["confirmed"]) == (0, 0, 0)


def test_strong_reads_teach_too_and_are_counted_apart(tmp_path: Path) -> None:
    events = [learned(0, "n1", 2), learned(10.05, "n2", 3), refused(10.05, "search.leader_retry")]
    found = measure(tmp_path, {1: events}, [elected(10, "n2")], [])
    assert (found["redirected_reads"], found["redirected_writes"]) == (1, 0)
    assert found["by_refusal"] == 1


def test_a_history_line_without_a_time_does_not_lose_the_run(tmp_path: Path) -> None:
    events = [learned(0, "n1", 2), learned(10.05, "n2", 3), refused(10.05)]
    incomplete = {**write(10.045, 10.070, by=1), "t_inv_wall": None}
    found = measure(tmp_path, {1: events}, [elected(10, "n2")], [incomplete])
    assert (found["redirected_writes"], found["confirmed"]) == (1, 0)


def test_without_logs_it_is_unknown(tmp_path: Path) -> None:
    assert stale_leader(tmp_path, ts(0), ts(1), [], GATEWAYS) is None


FOUND: dict[str, Any] = {
    "redirected_writes": 9,
    "by_gateway": {"n1": 4, "n3": 5},
    "confirmed": 8,
    "elsewhere": 1,
    "answer_ms": {"p50": 7.3, "max": 64.0},
    "sent_after_learning": 0,
    "redirected_reads": 2,
    "corrections": 20,
    "by_refusal": 9,
    "wrong_ms": None,
}


def test_the_verdict_of_f10(tmp_path: Path) -> None:
    (tmp_path / "client").mkdir()

    def judge(course: str, found: dict[str, Any] | None) -> dict[str, list[str]]:
        faults = ["proc-kill:leader:s0/storage"]
        s = catalog(x={"course": [course], "args": {"scenario": "e1"}, "faults": faults})["x"]
        return verdict(s, tmp_path, {**GOOD_FAULT, "stale_leader": found})

    assert judge("F10", FOUND) == {"unusable": [], "broken": [], "review": []}
    nothing = {**FOUND, "redirected_writes": 0}
    assert "F10" in judge("F10", nothing)["unusable"][0]
    assert "F10" in judge("F10", None)["unusable"][0]
    assert judge("F1", nothing)["unusable"] == judge("F1", None)["unusable"] == []
    assert "3 escrituras" in judge("F1", {**FOUND, "sent_after_learning": 3})["review"][0]


def test_the_record_has_its_table() -> None:
    table = "\n".join(record_f3._stale_leader_table(FOUND))
    assert "| 9 (n1: 4, n3: 5) |" in table and "| 8 / 1 |" in table
    assert "| 7,3 / 64,0 |" in table and "| – / – |" in table.replace(record_f3.NONE, "–")
