"""J-06: the fsync cost script measures every durable call of a Ready and leaves no files."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from experiments import fsync_cost

KINDS = ("append_1", "append_batch", "hard_state", "ready_new_term", "truncate_append")


def test_measures_every_kind_of_durable_call(tmp_path: Path) -> None:
    result = fsync_cost.measure(tmp_path / "bench", fsync=True, iterations=5, batch=8)
    assert result["fsync"] is True and result["batch"] == 8
    assert result["entry_command_bytes"] > 128 * 4  # a real dimension-128 WriteOp
    for kind in KINDS:
        assert result[kind]["n"] == 5 and result[kind]["p50_ms"] >= 0
    assert not (tmp_path / "bench").exists()  # it cleans up after itself


def test_main_writes_both_runs(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    out = tmp_path / "fsync.json"
    args = [
        "--dir",
        str(tmp_path / "d"),
        "--iterations",
        "3",
        "--batch",
        "4",
        "--json-out",
        str(out),
    ]
    assert fsync_cost.main(args) == 0
    result = json.loads(out.read_text(encoding="utf-8"))
    assert result["with_fsync"]["fsync"] is True and result["without_fsync"]["fsync"] is False
    assert json.loads(capsys.readouterr().out) == result
