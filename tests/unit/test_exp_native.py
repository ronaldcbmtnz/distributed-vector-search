"""make exp-native and make campaign-f3 against a scripted Docker and scripted tools."""

from __future__ import annotations

import json
import subprocess
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from experiments import catalog_f3
from experiments import exp_native as x
from tests.unit.test_catalog_f3 import catalog

COMMIT = {"commit": "a" * 40, "date": "2026-12-24"}
GOOD: dict[str, Any] = {
    "status": "completed",
    "started_at": "2026-12-24T10:00:00.000Z",
    "finished_at": "2026-12-24T10:01:00.000Z",
    "history_check": {"ok": True, "total_violations": 0, "invalid": 0},
    "durability_check": {"lost": 0},
    "deadline_check": {"ok": True, "violations": 0},
}
GOOD_FAULT = {**GOOD, "fault_status": "recovered", "reads_in_fault": {"checked": True, "all": {}}}
Result = dict[str, Any] | Exception | None


class Lab:
    """Stands for Docker and the tools: writes the run.json that each scenario is told to leave."""

    def __init__(self, runs: Path) -> None:
        self.runs, self.steps = runs, []
        self.results: dict[str, Result] = {}
        self.fail_up = False

    def sh(
        self, command: Sequence[str], env: Mapping[str, str], out: Path, timeout_s: float
    ) -> int:
        run_id = env["DVS_RUN_ID"]
        if command[0] == "docker":
            verb = next(v for v in ("down", "up", "exec") if v in command)
            self.steps.append(f"{verb} {run_id}")
            return 1 if verb == "up" and self.fail_up else 0
        tool = command[2].removeprefix("experiments.")
        self.steps.append(f"{tool} {run_id}")
        result = self.results.get(run_id)
        if isinstance(result, Exception):
            raise result
        if result is not None:
            (self.runs / run_id / "client").mkdir(parents=True, exist_ok=True)
            (self.runs / run_id / "run.json").write_text(json.dumps(result))
        return 0


@pytest.fixture
def lab(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Lab:
    lab = Lab(tmp_path / "runs")
    monkeypatch.setattr(x, "RUNS", lab.runs)
    monkeypatch.setattr(x, "RESULTS", tmp_path / "f3")
    monkeypatch.setattr(x, "_sh", lab.sh)
    monkeypatch.setattr(x, "HostWatch", lambda: SimpleNamespace(finish=lambda: {"seconds": 1.0}))
    monkeypatch.setattr(x, "preflight", lambda ss, **kw: {s.name: COMMIT for s in ss})
    archive = x.archive
    monkeypatch.setattr(x, "archive", lambda s: (lab.steps.append(f"archive {s.name}"), archive(s)))
    return lab


def use(monkeypatch: pytest.MonkeyPatch, **entries: dict[str, Any]) -> None:
    monkeypatch.setattr(x, "load_catalog", lambda: catalog(**entries))


def archived(name: str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((x.RESULTS / name / "run.json").read_text(encoding="utf-8"))
    return data


# ───────────────────────────── one scenario ─────────────────────────────


def test_a_scenario_runs_on_a_fresh_cluster_and_leaves_its_record(
    lab: Lab, monkeypatch: pytest.MonkeyPatch
) -> None:
    use(monkeypatch, F0={"args": {"scenario": "e1", "clients": 4}})
    lab.results["f3-F0"] = GOOD
    assert x.main(["run", "F0"]) == 0
    assert lab.steps == [
        *["down f3-F0", "up f3-F0", "exec f3-F0"],
        *["runner_native f3-F0", "down f3-F0", "archive F0"],
    ]
    run = archived("F0")
    assert run["host"] == {"seconds": 1.0}
    assert run["ready_too_early"]["replicas_restarted"] == 0
    assert run["campaign"]["prediction"] == COMMIT
    assert run["campaign"]["command"][:4] == [
        "python",
        "-m",
        "experiments.runner_native",
        "--run-id",
    ]
    assert (run["campaign"]["unusable"], run["campaign"]["broken"]) == ([], [])
    files = {p.name for p in (x.RESULTS / "F0").iterdir()}
    assert {"run.json", "record.md", "config.native.yaml"} <= files
    assert "## 4. Predicción" in (x.RESULTS / "F0" / "record.md").read_text(encoding="utf-8")


def test_a_rehearsal_archives_nothing_and_says_that_it_is_not_evidence(
    lab: Lab, monkeypatch: pytest.MonkeyPatch
) -> None:
    use(monkeypatch, F0={})
    monkeypatch.setattr(x, "preflight", lambda ss, **kw: {s.name: None for s in ss})
    lab.results["f3-F0"] = GOOD
    assert x.main(["run", "F0", "--rehearsal"]) == 0
    assert not x.RESULTS.exists()
    record = (lab.runs / "f3-F0" / "record.md").read_text(encoding="utf-8")
    assert "No vale como evidencia" in record


def test_another_cluster_is_started_until_enough_nodes_lead_nothing(
    lab: Lab, monkeypatch: pytest.MonkeyPatch
) -> None:
    use(monkeypatch, P1={"faults": ["proc-kill:idle:1/storage", "proc-kill:idle:2/storage"]})
    leaders = iter([["n1", "n2", "n3", "n4", "n5"], ["n1", "n2", "n3", "n4"], ["n1", "n2", "n1"]])

    def status(urls: Sequence[str], key: str) -> dict[str, Any]:
        led = next(leaders)
        return {
            "replicas": [
                {"node_id": n, "shard": s, "ready": True, "role": role}
                for s, leader in enumerate(led)
                for n in x.GATEWAYS
                for role in ["leader" if n == leader else "follower"]
            ]
        }

    monkeypatch.setattr(x, "fetch", status)
    lab.results["f3-P1"] = GOOD_FAULT
    assert x.main(["run", "P1"]) == 0
    assert archived("P1")["campaign"]["clusters_tried"] == 3
    monkeypatch.setattr(x, "idle_nodes", lambda: 1)
    monkeypatch.setattr(x, "MAX_CLUSTERS", 2)
    assert x.main(["run", "P1"]) == 1  # gives up, and says it


def test_the_configuration_of_an_entry_is_mounted_and_archived(
    lab: Lab, monkeypatch: pytest.MonkeyPatch
) -> None:
    use(monkeypatch, F17={"config": {"timeouts_ms.attempt": 299}})
    lab.results["f3-F17"] = GOOD
    assert x.main(["run", "F17"]) == 0
    assert "attempt: 299" in (x.RESULTS / "F17" / "config.native.yaml").read_text("utf-8")
    assert "`timeouts_ms.attempt` = 299" in (x.RESULTS / "F17" / "record.md").read_text("utf-8")


# ───────────────────────────── several scenarios ─────────────────────────────


def test_a_bad_run_does_not_stop_the_rest_and_everything_is_archived_at_the_end(
    lab: Lab, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    use(monkeypatch, crash={}, silent={}, empty={}, broken={}, good={})
    violated = {**GOOD, "history_check": {"ok": False, "total_violations": 2, "invalid": 0}}
    lab.results = {
        "f3-crash": RuntimeError("boom"),
        "f3-silent": None,  # the tool died without a run.json
        "f3-empty": {"status": "failed", "error": {"message": "loaded 3 vectors"}},
        "f3-broken": violated,
        "f3-good": GOOD,
    }
    assert x.main(["run", "crash", "silent", "empty", "broken", "good"]) == 1
    assert lab.steps[-2:] == ["archive broken", "archive good"]  # after every run
    assert lab.steps.count("down f3-crash") == 2  # the cluster never stays up
    assert sorted(p.name for p in x.RESULTS.iterdir()) == ["broken", "good"]
    assert (lab.runs / "f3-empty" / "run.json").exists()  # kept to look into it
    text = capsys.readouterr().out
    assert "GUARANTEE BROKEN: 2 violaciones del checker" in text
    assert "loaded 3 vectors" in text and "done: 1 of 5 good" in text


def test_the_campaign_warms_up_first_and_leaves_out_the_trial_entries(
    lab: Lab, monkeypatch: pytest.MonkeyPatch
) -> None:
    use(monkeypatch, trial={"campaign": False}, F1={})
    lab.results["f3-F1"] = GOOD
    assert x.main(["campaign", "--warmup", "5"]) == 0
    tools = [s for s in lab.steps if s.split()[0] not in ("down", "up", "exec")]
    assert tools == [
        *["rj04_calibration f3-warmup"] * 2,
        *["runner_native f3-F1", "archive F1"],
    ]
    (summary,) = x.RESULTS.glob("campaign-*.json")
    data = json.loads(summary.read_text(encoding="utf-8"))
    assert data["warm_up"] == {"seconds": 1.0} and data["scenarios"]["F1"]["good"]


def test_an_earlier_try_is_kept_when_the_scenario_runs_again(
    lab: Lab, monkeypatch: pytest.MonkeyPatch
) -> None:
    use(monkeypatch, F0={})
    lab.results["f3-F0"] = {"status": "failed"}
    assert x.main(["run", "F0"]) == 1
    lab.results["f3-F0"] = GOOD
    assert x.main(["run", "F0"]) == 0
    (old,) = lab.runs.glob("f3-F0.2*")
    assert json.loads((old / "run.json").read_text())["status"] == "failed"


# ───────────────────────────── what is refused ─────────────────────────────


@pytest.fixture
def docker_answers(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(x.shutil, "which", lambda name: name)
    done = subprocess.CompletedProcess([], 0)
    monkeypatch.setattr(x.subprocess, "run", lambda *a, **kw: done)
    monkeypatch.setattr(x, "RESULTS", tmp_path / "f3")
    monkeypatch.setattr(x, "_git", lambda *a: "")
    monkeypatch.setattr(x, "prediction_commit", lambda name: COMMIT)


def test_nothing_runs_without_a_committed_prediction_and_a_clean_tree(
    docker_answers: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    scenarios = list(catalog(F1={}).values())
    assert x.preflight(scenarios, rehearsal=False, replace=False) == {"F1": COMMIT}

    def not_committed(name: str) -> dict[str, str]:
        raise catalog_f3.CatalogError(f"{name}: commit its entry before running it")

    monkeypatch.setattr(x, "prediction_commit", not_committed)
    with pytest.raises(catalog_f3.CatalogError, match="commit its entry"):
        x.preflight(scenarios, rehearsal=False, replace=False)
    monkeypatch.setattr(x, "_git", lambda *a: " M src/dvs/x.py")
    with pytest.raises(x.ExpError, match="uncommitted"):
        x.preflight(scenarios, rehearsal=False, replace=False)
    assert x.preflight(scenarios, rehearsal=True, replace=False) == {"F1": None}


def test_archived_evidence_is_not_replaced_by_accident(docker_answers: None) -> None:
    scenarios = list(catalog(F1={}).values())
    (x.RESULTS / "F1").mkdir(parents=True)
    (x.RESULTS / "F1" / "run.json").write_text("{}")
    with pytest.raises(x.ExpError, match="--replace"):
        x.preflight(scenarios, rehearsal=False, replace=False)
    assert x.preflight(scenarios, rehearsal=False, replace=True) == {"F1": COMMIT}


def test_an_unknown_scenario_or_a_silent_docker_end_with_a_message(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert x.main(["run", "F99"]) == 2
    assert "unknown scenario 'F99'" in capsys.readouterr().err
    monkeypatch.setattr(x.shutil, "which", lambda name: None)
    assert x.main(["run", "F0-prueba"]) == 2
    assert "docker is not installed" in capsys.readouterr().err


# ───────────────────────────── the verdict ─────────────────────────────


def search(t: float, coverage: float, gateway: int) -> dict[str, Any]:
    url = f"http://127.0.0.1:808{gateway}"
    return {
        "op": "search",
        "t_inv_mono": t,
        "gateway": url,
        "result_summary": {"coverage": coverage},
    }


def make_run(
    root: Path,
    *,
    elections: Sequence[str] = (),
    searches: Sequence[dict[str, Any]] = (),
    fault: bool = False,
) -> Path:
    (root / "logs").mkdir()
    (root / "client").mkdir()

    def write(name: str, records: Sequence[dict[str, Any]]) -> None:
        (root / name).write_text("".join(json.dumps(r) + "\n" for r in records))

    write("logs/storage-n1.jsonl", [{"event": "raft.election_started", "ts": t} for t in elections])
    write("client/history-e1-search00.jsonl", searches)
    if fault:
        times = {"fault_applied": ("2026-12-24T10:00:20Z", 20.0)}
        times["fault_recovered"] = ("2026-12-24T10:00:30Z", 30.0)
        write("faults.jsonl", [{"event": e, "ts": ts, "mono": m} for e, (ts, m) in times.items()])
    return root


@pytest.mark.parametrize(
    ("change", "kind", "message"),
    [
        ({"status": "failed", "error": {"message": "boom"}}, "unusable", "no terminó: boom"),
        ({"history_check": None}, "unusable", "checker"),
        ({"fault_status": "missed"}, "unusable", "no se aplicó"),
        ({"reads_in_fault": {"checked": False}}, "unusable", "sin respuestas"),
        ({"durability_check": {"lost": 3}}, "broken", "3 escrituras"),
        ({"ready_too_early": {"ready_too_early": 1}}, "broken", "antes de tiempo"),
        ({"e3_check": {"ok": False}}, "broken", "E3"),
        ({"deadline_check": {"ok": False, "violations": 4}}, "review", "4 búsquedas fuera"),
    ],
)
def test_each_problem_goes_to_its_place(
    tmp_path: Path, change: dict[str, Any], kind: str, message: str
) -> None:
    s = catalog(x={"faults": ["node-kill:n1"]})["x"]
    run_dir = make_run(tmp_path, fault=True)
    assert x.verdict(s, run_dir, GOOD_FAULT) == {"unusable": [], "broken": [], "review": []}
    found = x.verdict(s, run_dir, {**GOOD_FAULT, **change})
    assert [k for k, texts in found.items() if texts] == [kind]
    assert message in found[kind][0]


def test_a_run_without_conflicting_writes_does_not_prove_f12(tmp_path: Path) -> None:
    s = catalog(x={"course": ["F12"], "args": {"scenario": "e3", "clients": 8}})["x"]
    run_dir = make_run(tmp_path)
    assert x.verdict(s, run_dir, {**GOOD, "write_conflicts": 40})["unusable"] == []
    for run in ({**GOOD, "write_conflicts": 0}, GOOD):
        assert "no prueba F12" in x.verdict(s, run_dir, run)["unusable"][0]


def test_elections_count_against_the_host_only_before_the_fault(tmp_path: Path) -> None:
    s = catalog(x={"faults": ["node-kill:n1"]})["x"]
    during = ["2026-12-24T09:59:00Z", "2026-12-24T10:00:21Z"]  # the start, and the failover
    (tmp_path / "a").mkdir()
    run_dir = make_run(tmp_path / "a", elections=during, fault=True)
    assert x.verdict(s, run_dir, GOOD_FAULT)["review"] == []
    (tmp_path / "b").mkdir()
    run_dir = make_run(tmp_path / "b", elections=["2026-12-24T10:00:05Z"], fault=True)
    # without operations before the fault, it can only have been during the initial load
    (text,) = x.verdict(s, run_dir, GOOD_FAULT)["review"]
    assert "1 elecciones durante la carga inicial" in text


def test_an_election_while_the_fault_is_being_put_in_place_is_not_of_the_host(
    tmp_path: Path,
) -> None:
    """A delay on the five nodes takes some seconds: its shard loses its leader before the end."""
    s = catalog(x={"faults": ["native-delay:all;ms=5000;shards=1"]})["x"]
    run_dir = make_run(tmp_path, elections=["2026-12-24T10:00:18Z"], fault=True)
    assert "1 elecciones" in x.verdict(s, run_dir, GOOD_FAULT)["review"][0]
    journal = run_dir / "faults.jsonl"
    asked = {"event": "fault_requested", "ts": "2026-12-24T10:00:15Z", "mono": 15.0}
    journal.write_text(json.dumps(asked) + "\n" + journal.read_text())
    assert x.verdict(s, run_dir, GOOD_FAULT)["review"] == []


def test_elections_are_told_apart_by_when_they_happened(tmp_path: Path) -> None:
    s = catalog(x={})["x"]
    loading, operating = "2026-12-24T10:00:05Z", ["2026-12-24T10:00:15Z", "2026-12-24T10:00:16Z"]
    operation = {"op": "get", "client_id": "r-search-00", "t_inv_wall": "2026-12-24T10:00:10Z"}
    load = {"op": "upsert", "client_id": "r-loader", "t_inv_wall": "2026-12-24T10:00:01Z"}
    run_dir = make_run(tmp_path, elections=[loading, *operating], searches=[load, operation])
    first, second = x.verdict(s, run_dir, GOOD)["review"]
    assert "1 elecciones durante la carga inicial" in first
    assert "2 elecciones durante las operaciones, sin ningún fallo" in second


def test_a_frozen_host_blinds_every_gateway_away_from_the_fault() -> None:
    everywhere = [search(50.2, 0.0, g) for g in range(1, 6)]
    assert x.blind_moments(everywhere, 20.0, 30.0) == 1
    assert x.blind_moments(everywhere, 49.5, 55.0) == 0  # a partition does this by itself
    assert x.blind_moments(everywhere, None, None) == 1  # without a fault it is never expected
    assert x.blind_moments(everywhere[:2], None, None) == 0
    assert x.blind_moments([search(50.2, 0.5, g) for g in range(1, 6)], None, None) == 0


def test_a_restart_is_judged_by_its_answers(tmp_path: Path) -> None:
    s = catalog(x={"tool": "cluster_restart", "args": {"nodes": "n1,n2"}})["x"]
    run = {"status": "completed", "unmarked_incomplete": 2, "replicas": {"ready_too_early": 1}}
    assert len(x.verdict(s, tmp_path, run)["broken"]) == 2
    fine = {"status": "completed", "unmarked_incomplete": 0, "replicas": {"ready_too_early": 0}}
    assert x.verdict(s, tmp_path, fine) == {"unusable": [], "broken": [], "review": []}


# ───────────────────────────── the probe of the minority ─────────────────────────────


def test_the_minority_is_read_through_each_named_gateway_while_the_partition_holds(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    started: list[list[str]] = []

    class Probe:
        def __init__(self, command: list[str], **kw: Any) -> None:
            started.append(command)
            kw["stdout"].write(b"{}")

        def wait(self, timeout: float) -> int:
            return 0

    monkeypatch.setattr(x.subprocess, "Popen", Probe)
    partition = {"faults": ["partition:n1|n2|n3,n4,n5"], "args": {"fault-duration": 15}}
    s = catalog(x={**partition, "minority_probe": ["n1", "n2"]})["x"]
    done = threading.Event()
    done.set()  # the runner ended before applying the fault: nothing to read
    x._probe_minority(s, tmp_path, {}, done)
    assert started == []
    (tmp_path / "faults.jsonl").write_text('{"event": "fault_applied"}\n')
    x._probe_minority(s, tmp_path, {}, threading.Event())
    assert [c[c.index("--gateway") + 1][-4:] for c in started] == ["8081", "8082"]
    assert all(c[c.index("--duration") + 1] == "13.0" for c in started)
    names = sorted(p.name for p in tmp_path.glob("partition_probe-*.json"))
    assert names == ["partition_probe-n1.json", "partition_probe-n2.json"]


def test_a_command_leaves_its_output_in_the_log(tmp_path: Path) -> None:
    log = tmp_path / "x.out"
    command = [sys.executable, "-c", "import os; print(os.environ['WHO']); raise SystemExit(3)"]
    env: Callable[[], dict[str, str]] = lambda: {**x.os.environ, "WHO": "me"}  # noqa: E731
    assert x._sh(command, env(), log, 30.0) == 3
    assert "me" in log.read_text() and log.read_text().startswith("$ ")
