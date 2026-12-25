"""The phase 3 catalog: the real file is valid, and a bad entry is refused before any run."""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from experiments import catalog_f3 as c

TEXTS = {key: f"texto de {key}" for key in c.TEXTS}


def catalog(**entries: dict[str, Any]) -> dict[str, c.Scenario]:
    full = {name: {"course": ["F1"], **TEXTS, **raw} for name, raw in entries.items()}
    return c.parse_catalog(yaml.safe_dump({"scenarios": full}, sort_keys=False))


def test_the_real_catalog_is_valid_and_has_the_test_scenario() -> None:
    entries = c.load_catalog()  # checks every entry with the parser of its tool
    trial = entries["F0-prueba"]
    assert trial.course == ("F0",) and not trial.campaign and not trial.faults
    assert trial.run_id == "f3-F0-prueba"


def test_the_arguments_become_the_command_line_of_the_runner() -> None:
    s = catalog(
        x={
            "args": {"scenario": "e1", "queries": 2000, "beyond-tolerance": True},
            "faults": ["node-kill:leader:most", "proc-kill:idle:1/storage"],
        }
    )["x"]
    assert s.argv() == [
        *["--scenario", "e1", "--queries", "2000", "--beyond-tolerance", "--probe-reads"],
        *["--fault", "node-kill:leader:most", "--fault", "proc-kill:idle:1/storage"],
    ]
    assert s.idle_nodes == 1


def test_the_loads_of_phase_3_are_combinations_of_options() -> None:
    entries = catalog(
        W2={"args": {"scenario": "mix", "write-percent": 20, "client-timeout": 2.5}},
        W3={"args": {"scenario": "mix", "write-percent": 50, "hot-shard": 0}},
        W5={"args": {"scenario": "e2", "k": 100, "filter-percent": 90}},
        F12={
            "args": {"scenario": "e3", "hot-shard": 0, "clients": 8},
            "faults": ["node-kill:leader:s0"],
        },
    )
    assert entries["W3"].argv()[-2:] == ["--hot-shard", "0"]  # shard 0 is not "no shard"
    assert entries["F12"].probes_reads


def test_reads_are_probed_during_a_fault_unless_the_entry_says_no() -> None:
    entries = catalog(
        a={"faults": ["node-kill:n1"]},
        b={"faults": ["node-kill:n1"], "args": {"probe-reads": False}},
        c={},
    )
    assert [entries[n].probes_reads for n in "abc"] == [True, False, False]
    assert "--probe-reads" not in entries["b"].argv()


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ({"prediction": "  "}, "empty fields"),
        ({"refuted_if": None}, "empty fields"),
        ({"course": []}, "course"),
        ({"predicion": "x"}, "unknown fields"),
        ({"tool": "magic"}, "unknown tool"),
        ({"args": {"querys": 5}}, "querys"),
        ({"args": {"clients": 3, "scenario": "e1"}}, "even client count"),
        ({"args": {"run-id": "other"}}, "cannot go in"),
        ({"faults": ["explode:n1"]}, "bad fault"),
        ({"args": {"scenario": "mix"}}, "write-percent"),
        ({"args": {"scenario": "e1", "hot-shard": 0}}, "hot-shard"),
        ({"minority_probe": ["n1"]}, "minority_probe"),
        ({"minority_probe": ["n9"], "faults": ["partition:n1,n2|n3,n4,n5"]}, "minority_probe"),
        ({"tool": "cluster_restart", "faults": ["node-kill:n1"]}, "takes no `faults`"),
        ({"tool": "cluster_restart", "args": {"queries": 5}}, "queries"),
    ],
)
def test_a_bad_entry_is_refused(raw: dict[str, Any], message: str) -> None:
    with pytest.raises(c.CatalogError, match=message):
        catalog(x=raw)


def test_a_repeated_name_is_refused_instead_of_losing_the_first_prediction() -> None:
    with pytest.raises(c.CatalogError, match="repeated"):
        c.parse_catalog("scenarios:\n  F1: {line: R}\n  F1: {line: J}\n")
    with pytest.raises(c.CatalogError, match="upper and lower"):
        catalog(**{"F1-a": {}, "f1-A": {}})


def test_select_by_name_or_by_course_id_in_catalog_order() -> None:
    entries = catalog(**{"P1-b": {"course": ["P1"]}, "F1": {}, "P1-a": {"course": ["P1", "F1"]}})
    names = [s.name for s in c.select(entries, ["P1-a", "P1"])]
    assert names == ["P1-b", "P1-a"]
    assert [s.name for s in c.select(entries, ["F1"])] == ["F1"]  # an exact name wins
    with pytest.raises(c.CatalogError, match="unknown scenario 'F9'"):
        c.select(entries, ["F9"])


# ───────────────────────────── the proof of the prediction ─────────────────────────────


class FakeGit:
    """`git log` and `git show` of a history of versions of the file, newest first."""

    def __init__(self, *versions: str | None) -> None:
        self.versions = versions

    def __call__(self, *args: str) -> str:
        if args[0] == "log":
            return "".join(f"c{i} 2026-12-2{i}T10:00:00\n" for i in range(len(self.versions)))
        text = self.versions[int(args[1][1:].partition(":")[0])]
        if text is None:
            raise subprocess.CalledProcessError(128, "git show")
        return text


def version(prediction: str, other: str = "x") -> str:
    entries = {"F1": {"prediction": prediction}, "F2": {"prediction": other}}
    return yaml.safe_dump({"scenarios": entries})


@pytest.fixture
def path(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    monkeypatch.setattr(c, "ROOT", tmp_path.resolve())
    file = tmp_path / "catalog.yaml"
    file.write_text(version("0 parciales"), encoding="utf-8")
    return file


def test_the_prediction_dates_from_the_commit_that_last_changed_its_entry(path: Path) -> None:
    git = FakeGit(
        version("0 parciales", "changed later"),  # c0, newest: only another entry changed
        version("0 parciales"),  # c1: this one fixed the prediction
        version("5 parciales"),  # c2
        version("0 parciales"),  # c3: the same text, but it was changed after it
    )
    assert c.prediction_commit("F1", path, git)["commit"] == "c1"


def test_an_entry_that_is_not_committed_as_it_is_cannot_be_run(path: Path) -> None:
    for git in (FakeGit(), FakeGit(version("5 parciales")), FakeGit(None)):
        with pytest.raises(c.CatalogError, match="commit its entry"):
            c.prediction_commit("F1", path, git)
    with pytest.raises(c.CatalogError):
        c.prediction_commit("F9", path, FakeGit(version("0 parciales")))
