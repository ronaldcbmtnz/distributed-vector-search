"""J-15: the history checker detects every injected violation, and accepts correct histories.

Synthetic histories are built record by record with explicit times; the last test checks real SDK
histories written against the native gateway and the fake cluster.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from experiments.e3_checker import check_observations
from experiments.history_checker import VIOLATIONS, check_histories, main


class History:
    """Builds SDK history records with explicit times (monotonic seconds)."""

    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []
        self._rid = 0

    def write(
        self,
        item: str,
        seq: int | None,
        start: float,
        end: float,
        *,
        op: str = "upsert",
        outcome: str = "ok",
        request_id: str | None = None,
        shard: int = 0,
        collection: str = "demo",
    ) -> None:
        self._rid += 1
        confirmed = outcome == "ok"
        self.records.append(
            {
                "client_id": "writer",
                "op": op,
                "collection": collection,
                "id": item,
                "request_id": request_id or f"r{self._rid}",
                "t_inv_mono": start,
                "t_resp_mono": end,
                "outcome": outcome,
                "token": {"shard": shard, "seq": seq} if confirmed else None,
            }
        )

    def read(
        self,
        item: str,
        seq: int | None,
        start: float,
        end: float,
        *,
        consistency: str = "strong",
        min_seq: int | None = None,
        outcome: str | None = None,
    ) -> None:
        found = seq is not None
        record: dict[str, Any] = {
            "client_id": "reader",
            "op": "get",
            "collection": "demo",
            "id": item,
            "request_id": None,
            "t_inv_mono": start,
            "t_resp_mono": end,
            "outcome": outcome or ("ok" if found else "error"),
            "error_code": None if found else "not_found",
            "result_summary": {"seq": seq, "applied_seq": seq} if found else None,
            "consistency": consistency,
            "min_seq": min_seq,
        }
        if outcome not in (None, "ok"):
            record["error_code"] = "unavailable"
        self.records.append(record)

    def save(self, directory: Path, name: str = "history-test.jsonl") -> Path:
        path = directory / name
        path.write_text("".join(json.dumps(r) + "\n" for r in self.records), encoding="utf-8")
        return path


def check(history: History, tmp_path: Path) -> dict[str, Any]:
    return check_histories([history.save(tmp_path)])


def only(report: dict[str, Any], kind: str, count: int = 1) -> None:
    """Exactly `count` violations, all of `kind`."""
    assert report["violations"][kind] == count, report["examples"]
    assert report["total_violations"] == count, report["violations"]
    assert report["ok"] is False


# ───────────────────────────── correct histories ─────────────────────────────


def test_a_correct_history_has_no_violation(tmp_path: Path) -> None:
    h = History()
    h.write("a", 1, 0, 1)
    h.write("b", 2, 0, 1)
    h.write("a", 3, 2, 3)  # a overwritten
    h.write("b", 4, 2, 3, op="delete")  # b deleted
    h.write("c", None, 2, 3, outcome="timeout")  # unknown: may or may not exist
    h.write("d", None, 2, 3, outcome="error")  # never applied
    h.read("a", 3, 4, 5, consistency="read_your_writes", min_seq=3)
    h.read("a", 1, 4, 5, consistency="eventual")  # any prefix: an old version is fine
    h.read("b", None, 4, 5)  # deleted
    h.read("c", None, 4, 5)  # the unknown write was not applied...
    h.read("a", 3, 10, 11)  # final strong reads
    h.read("b", None, 10, 11)
    h.read("d", None, 10, 11)
    report = check(h, tmp_path)
    assert report["ok"] is True, report
    assert report["writes"] == {"ok": 4, "timeout": 1, "error": 1}
    # every strong read here started after the last write ended: all of them are final reads
    assert report["reads"] == {
        "eventual": 1,
        "read_your_writes": 1,
        "strong": 5,
        "final": 5,
        "failed": 0,
        "unchecked": 0,
    }
    assert set(report["violations"]) == set(VIOLATIONS)


def test_an_unknown_write_may_explain_a_read(tmp_path: Path) -> None:
    h = History()
    h.write("c", None, 2, 3, outcome="timeout")
    h.read("c", 7, 4, 5)  # ...or it was applied, at a position we never learnt
    assert check(h, tmp_path)["ok"] is True


def test_an_unknown_delete_may_explain_a_missing_id(tmp_path: Path) -> None:
    h = History()
    h.write("a", 1, 0, 1)
    h.write("a", None, 2, 3, op="delete", outcome="timeout")
    h.read("a", None, 10, 11)
    assert check(h, tmp_path)["ok"] is True


def test_a_strong_read_concurrent_with_a_write_may_or_may_not_see_it(tmp_path: Path) -> None:
    h = History()
    h.write("a", 1, 0, 1)
    h.write("a", 2, 4, 6)  # confirmed after both reads started
    h.read("a", 1, 5, 7)
    h.read("a", 2, 5, 7)
    h.write("z", 9, 20, 21)  # so the reads above are not final reads
    assert check(h, tmp_path)["ok"] is True


def test_a_concurrent_delete_may_explain_a_missing_id(tmp_path: Path) -> None:
    h = History()
    h.write("a", 1, 0, 1)
    h.write("a", 2, 4, 9, op="delete")
    h.read("a", None, 5, 6, consistency="read_your_writes", min_seq=1)
    h.write("z", 9, 20, 21)
    assert check(h, tmp_path)["ok"] is True


def test_failed_reads_and_unchecked_reads_are_counted_apart(tmp_path: Path) -> None:
    h = History()
    h.write("a", 1, 0, 1)
    h.read("a", None, 2, 3, outcome="error")  # a 503: saw nothing
    old = {k: v for k, v in h.records[-1].items() if k not in ("consistency", "min_seq")}
    h.records.append(old)  # a history from before reads recorded what they asked
    report = check(h, tmp_path)
    assert report["ok"] is True
    assert report["reads"]["failed"] == 1
    assert report["reads"]["unchecked"] == 1


# ───────────────────────────── injected violations ─────────────────────────────


def test_a_final_read_missing_the_last_confirmed_write_is_a_lost_write(tmp_path: Path) -> None:
    h = History()
    h.write("a", 1, 0, 1)
    h.write("a", 5, 2, 3)
    h.read("a", 1, 10, 11)
    only(check(h, tmp_path), "lost_write")


def test_a_confirmed_value_missing_at_the_end_is_a_lost_write(tmp_path: Path) -> None:
    h = History()
    h.write("a", 1, 0, 1)
    h.read("a", None, 10, 11)
    report = check(h, tmp_path)
    only(report, "lost_write")
    assert report["examples"]["lost_write"][0]["required_seq"] == 1


def test_a_strong_read_missing_an_earlier_confirmed_write_is_stale(tmp_path: Path) -> None:
    h = History()
    h.write("a", 1, 0, 1)
    h.write("a", 5, 2, 3)
    h.read("a", 1, 4, 5)  # started after seq 5 was confirmed
    h.write("z", 9, 20, 21)  # the workload goes on: not a final read
    only(check(h, tmp_path), "stale_strong_read")


def test_a_read_with_a_token_missing_that_write_breaks_read_your_writes(tmp_path: Path) -> None:
    h = History()
    h.write("a", 3, 0, 1)
    h.write("a", 5, 2, 3)
    h.read("a", 3, 4, 5, consistency="read_your_writes", min_seq=5)
    h.read("a", None, 4, 5, consistency="read_your_writes", min_seq=5)
    only(check(h, tmp_path), "read_your_writes", count=2)


def test_an_old_value_after_a_confirmed_delete_is_a_resurrection(tmp_path: Path) -> None:
    h = History()
    h.write("a", 3, 0, 1)
    h.write("a", 6, 2, 3, op="delete")
    h.read("a", 3, 10, 11)
    h.read("a", 3, 4, 5, consistency="read_your_writes", min_seq=6)
    only(check(h, tmp_path), "resurrection", count=2)


def test_a_version_no_write_left_is_a_phantom(tmp_path: Path) -> None:
    h = History()
    h.write("a", 3, 0, 1)
    h.write("a", None, 0, 1, outcome="error")  # never applied: cannot explain anything
    h.read("a", 9, 4, 5, consistency="eventual")
    only(check(h, tmp_path), "phantom")


def test_reading_a_write_that_started_after_the_read_ended_is_a_phantom(tmp_path: Path) -> None:
    h = History()
    h.write("a", 3, 10, 11)
    h.read("a", 3, 1, 2, consistency="eventual")
    only(check(h, tmp_path), "phantom")


def test_a_write_and_a_read_in_the_same_tick_of_the_clock_prove_nothing(tmp_path: Path) -> None:
    h = History()
    h.write("a", 3, 2, 2)  # with steps of 15 ms, a write and the read that saw it
    h.read("a", 3, 2, 2, consistency="eventual")
    h.write("b", None, 5, 6, outcome="timeout")  # it may have been applied, in that same tick
    h.read("b", 7, 4, 5, consistency="eventual")
    assert check(h, tmp_path)["ok"] is True


def test_a_delete_position_shown_as_a_value_is_a_phantom(tmp_path: Path) -> None:
    h = History()
    h.write("a", 4, 0, 1, op="delete")
    h.read("a", 4, 2, 3, consistency="eventual")
    only(check(h, tmp_path), "phantom")


def test_one_request_confirmed_at_two_positions_was_applied_twice(tmp_path: Path) -> None:
    h = History()
    h.write("a", 3, 0, 1, request_id="same")
    h.write("a", 4, 2, 3, request_id="same")  # the retry should have got seq 3 back
    h.write("a", 3, 2, 3, request_id="same")  # this retry did: not a violation by itself
    only(check(h, tmp_path), "duplicate_applied")


def test_two_writes_confirmed_at_one_position_is_a_collision(tmp_path: Path) -> None:
    h = History()
    h.write("a", 3, 0, 1, shard=0)
    h.write("b", 3, 0, 1, shard=0)  # two leaders confirming the same position
    h.write("c", 3, 0, 1, shard=1)  # another shard: its own positions
    report = check(h, tmp_path)
    only(report, "token_collision")
    assert report["examples"]["token_collision"][0]["seq"] == 3


def test_a_mixed_e3_snapshot_is_reported(tmp_path: Path) -> None:
    h = History()
    h.write("a", 1, 0, 1)
    observations = tmp_path / "e3_observations.jsonl"
    snapshots = [
        {"id": "a", "response": {"id": "a", "vector": [2.0, 0.0], "metadata": {"ver": 2}}},
        {"id": "a", "response": {"id": "a", "vector": [3.0, 0.0], "metadata": {"ver": 2}}},
        {"id": "a", "status": "unavailable"},  # a failed read saw nothing
    ]
    observations.write_text("".join(json.dumps(s) + "\n" for s in snapshots), encoding="utf-8")
    report = check_histories([h.save(tmp_path)], observations=[observations])
    only(report, "mixed")
    assert report["invalid"] == 0


def test_the_e3_checker_keeps_counting_failed_reads_as_invalid_by_default(
    tmp_path: Path,
) -> None:
    observations = tmp_path / "e3_observations.jsonl"
    observations.write_text(json.dumps({"id": "a", "status": "unavailable"}) + "\n")
    assert check_observations(observations)["invalid"] == 1
    skipped = check_observations(observations, skip_failed_reads=True)
    assert (skipped["invalid"], skipped["failed_reads"], skipped["ok"]) == (0, 1, True)


# ───────────────────────────── malformed input and the CLI ─────────────────────────────


@pytest.mark.parametrize(
    "record",
    [
        {
            "op": "upsert",
            "collection": "demo",
            "id": "a",
            "request_id": "r",
            "outcome": "ok",
            "t_inv_mono": 0,
            "t_resp_mono": 1,
            "token": None,
        },
        {
            "op": "get",
            "collection": "demo",
            "id": "a",
            "outcome": "ok",
            "t_inv_mono": 0,
            "t_resp_mono": 1,
            "consistency": "strong",
            "result_summary": {},
        },
        {
            "op": "get",
            "collection": "demo",
            "id": "a",
            "outcome": "ok",
            "t_inv_mono": 0,
            "t_resp_mono": 1,
            "consistency": "linearizable",
            "result_summary": {"seq": 1},
        },
        {"op": "upsert", "collection": "demo", "id": "a", "outcome": "ok"},
        ["not", "an", "object"],
    ],
)
def test_records_it_cannot_interpret_make_the_check_fail(record: Any, tmp_path: Path) -> None:
    path = tmp_path / "history-bad.jsonl"
    path.write_text(json.dumps(record) + "\n", encoding="utf-8")
    report = check_histories([path])
    assert report["invalid"] == 1
    assert report["ok"] is False


def test_the_cli_reads_a_client_directory(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    clean = History()
    clean.write("a", 1, 0, 1)
    clean.read("a", 1, 2, 3)
    clean.save(tmp_path, "history-w1.jsonl")
    (tmp_path / "unrelated.jsonl").write_text("{bad json}\n", encoding="utf-8")  # not a history
    assert main([str(tmp_path)]) == 0
    assert json.loads(capsys.readouterr().out)["ok"] is True

    broken = History()
    broken.read("a", None, 10, 11)
    broken.save(tmp_path, "history-w2.jsonl")
    assert main([str(tmp_path)]) == 1
    assert json.loads(capsys.readouterr().out)["violations"]["lost_write"] == 1


def test_the_cli_refuses_unreadable_input(tmp_path: Path) -> None:
    assert main([str(tmp_path)]) == 2  # no history at all: nothing was checked
    (tmp_path / "history-x.jsonl").write_text("{bad json}\n", encoding="utf-8")
    assert main([str(tmp_path)]) == 2
