"""J3-10: the comparison of both versions measures what it says, and says when it may not."""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from dvs.client.errors import TransportError
from experiments import compare_f1_f2 as cmp

V2 = """usage_usec 2500000
user_usec 2000000
anon 104857600
file 999999999
shmem 10485760
---
1 (raylet) S 0 1 1 0 -1 4194560 900 0 0 0 150 50 0 0 20 0 9 0 5 6 7
20 (python) S 1 20 1 0 -1 4194560 900 0 0 0 10 5 0 0 20 0 9 0 5 6 7
21 (python) S 1 21 1 0 -1 4194560 900 0 0 0 0 0 0 0 20 0 9 0 5 6 7
30 (sh) S 0 30 1 0 -1 4194560 900 0 0 0 0 0 0 0 20 0 9 0 5 6 7
31 (cat) R 30 30 1 0 -1 4194560 900 0 0 0 0 0 0 0 20 0 9 0 5 6 7
"""
V1 = """usage_nsec 2500000000
rss 1
total_rss 104857600
total_shmem 10485760
---
7 (a (b) c) S 0 1 1 0 -1 4194560 900 0 0 0 100 0 0 0 20 0 9 0 5 6 7
"""


def _config(path: str) -> dict[str, Any]:
    return yaml.safe_load((cmp.ROOT / path).read_text(encoding="utf-8"))


def test_the_titles_say_what_each_system_deploys() -> None:
    ray = _config("deploy/ray/config.ray.yaml")["cluster"]
    native = _config("deploy/native/config.native.yaml")["cluster"]
    assert (ray["num_shards"], ray["replication_factor"]) == (4, 3)
    assert (native["num_shards"], native["replication_factor"]) == (8, 5)
    control = cmp.SYSTEMS["native-4x1"]
    assert control.sets == (f"cluster.num_shards={ray['num_shards']}",)
    assert len(control.gateways) == len(cmp.SYSTEMS["ray"].gateways) == 1
    assert len(cmp.SYSTEMS["native"].gateways) == 5


def test_it_never_uses_the_projects_of_the_other_tools() -> None:
    delivered = {_config(s.compose)["name"] for s in cmp.SYSTEMS.values()}
    assert delivered == {"dvs-f1", "dvs-f2"}
    assert not delivered & {s.project for s in cmp.SYSTEMS.values()}


def test_usage_is_read_from_both_versions_of_cgroup_without_the_probe_itself() -> None:
    new, old = cmp.parse_usage(V2), cmp.parse_usage(V1)
    assert new.cpu_s == old.cpu_s == 2.5 and new.memory_mb == old.memory_mb == 110.0
    assert new.processes == {"python": 2, "raylet": 1}
    assert new.cpu_by_pid == {1: 2.0, 20: 0.15, 21: 0.0, 30: 0.0, 31: 0.0}
    assert old.processes == {"a (b) c": 1} and old.cpu_by_pid == {7: 1.0}


def test_the_cpu_of_brief_processes_is_told_apart() -> None:
    before = cmp.Snapshot(0.0, {"n1": cmp.Usage(10.0, 1.0, {}, {1: 8.0, 50: 1.0})})
    after = cmp.Snapshot(10.0, {"n1": cmp.Usage(13.0, 1.0, {}, {1: 9.0, 60: 0.5})})
    assert cmp.lasting_cpu(before, after) == 1.0  # of 3: the other 2 are of processes 50 and 60


def test_the_code_of_a_container_is_compared_whatever_its_line_endings(
    tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    for name, end in (("a", b"\n"), ("b", b"\r\n")):
        package = tmp_path / name / "core"
        package.mkdir(parents=True)
        (package / "x.py").write_bytes(b"x = 1" + end)
    one, other = cmp.code_hash(tmp_path / "a"), cmp.code_hash(tmp_path / "b")
    assert one == other
    # the copy that runs inside the container is the same function
    exec(cmp._HASH_INSIDE.replace("/workspace/src/dvs", (tmp_path / "b").as_posix()), {})
    assert capsys.readouterr().out.strip() == one
    (tmp_path / "b/core/x.py").write_bytes(b"x = 2\n")
    assert cmp.code_hash(tmp_path / "b") != one


def test_every_system_takes_every_place_in_the_order() -> None:
    names = ["ray", "native", "native-4x1"]
    rounds = [cmp.order(names, i) for i in range(3)]
    assert [sorted(place) for place in zip(*rounds, strict=True)] == [sorted(names)] * 3


def _row(op: str, start: float, latency_ms: float, status: str = "ok") -> dict[str, Any]:
    return {
        "op": op,
        "t_inv": start,
        "t_resp": start + latency_ms / 1000,
        "latency_ms": latency_ms,
        "status": status,
        "recall": 1.0 if op == "search" else None,
    }


def _snapshot(at: float, cpu_s: float) -> cmp.Snapshot:
    half = cmp.Usage(cpu_s / 2, 50.0, {"python": 1}, {})
    return cmp.Snapshot(at, {"n1": half, "n2": half})


def test_a_load_is_summed_up_over_every_container() -> None:
    rows = [_row("search", 10.0, 100), _row("search", 10.5, 300, "partial")]
    rows += [_row("upsert", 11.0, 1000), _row("search", 11.5, 100, "error:http_503:unavailable")]
    before, after = _snapshot(9.0, 1.0), _snapshot(13.0, 1.4)
    cell = cmp.summarise(rows, before, after, rest_cores=0.05)
    assert cell["operations"] == 4 and cell["seconds"] == 2.0
    assert cell["per_second"] == 1.0  # only the two complete answers, in 2 s
    assert cell["partial"] == 1 and cell["errors"] == {"error:http_503:unavailable": 1}
    assert cell["cpu_cores"] == 0.1  # 0.4 s in 4 s, and half of it is what it spends at rest
    assert cell["cpu_ms_per_operation"] == 50.0
    assert cell["memory_mb"] == 100
    assert cell["latency_ms"]["search"]["p50_ms"] == 100
    assert cell["latency_ms"]["upsert"]["p50_ms"] == 1000


def test_the_generator_is_watched_without_the_creation_of_its_clients() -> None:
    watch = cmp.GeneratorWatch()
    # 5 s of CPU in the first half second, and then a quarter of a core
    watch.samples = [(0.0, 0.0), (0.5, 5.0), (2.0, 5.25), (6.0, 6.25), (10.0, 7.25), (12.0, 20.0)]
    assert watch.cores(0.0, 10.0) == 0.25
    assert watch.cores(0.0, 0.6) is None


def test_the_generator_is_sampled_while_the_load_runs() -> None:
    begun = cmp.time.monotonic()
    with cmp.GeneratorWatch(every_s=0.01) as watch:
        cmp.time.sleep(0.2)
    assert len(watch.samples) >= 3
    cores = watch.cores(begun, cmp.time.monotonic())
    assert cores is not None and cores < 1.5


def _run(system: str, round_: int, per_second: float, **cell: Any) -> dict[str, Any]:
    latency = {"p50_ms": 10.0, "p95_ms": 20.0, "p99_ms": 30.0}
    cells = [
        {
            "load": load,
            "clients": clients,
            "per_second": per_second,
            "partial": 0,
            "errors": {},
            "recall": 1.0,
            "latency_ms": {"search": latency, "upsert": latency},
            "cpu_ms_per_operation": 5.0,
            "cpu_cores": 0.5,
            "memory_mb": 100,
            "generator_cores": 0.1,
            "terms_moved": 0,
            **cell,
        }
        for load in cmp.LOADS
        for clients in cmp.CLIENTS
    ]
    return {
        "system": system,
        "round": round_,
        "start": {"first_search_s": 3.0, "first_write_s": 4.0, "waiting_for_health_s": 1.0},
        "image": {"mb": 300, "packages": 26},
        "rest": {
            "containers": 5,
            "processes": 15,
            "cpu_cores": 0.1,
            "health_checks_cores": 0.05,
            "memory_mb": 90,
        },
        "disk_mb": 0.0,
        "cells": cells,
    }


def _summary(runs: list[dict[str, Any]], **changes: Any) -> dict[str, Any]:
    names = list(dict.fromkeys(r["system"] for r in runs))
    rounds = max(r["round"] for r in runs)
    return {
        "git_commit": "abc",
        "started_at": "2026-12-27T10:00:00Z",
        "rehearsal": False,
        "systems": names,
        "rounds": rounds,
        "queries": 10,
        "vectors": 20,
        "runs": runs,
        **changes,
    }


def test_the_report_gives_the_median_and_the_range_of_the_rounds() -> None:
    runs = [_run("ray", i, v) for i, v in enumerate((30.0, 10.0, 12.0), start=1)]
    text = cmp.render(_summary([*runs, _run("native", 1, 50.0)]))
    assert "| Respuestas completas por segundo | 12.0 (10.0–30.0) | 50.0 |" in text
    assert text.count("| Escritura p99 (ms) |") == 2  # only the loads that write
    assert "Ninguno." in text and "Ensayo" not in text
    assert "sin valor de evidencia" in cmp.render(_summary(runs, rehearsal=True))


@pytest.mark.parametrize(
    ("cell", "said"),
    [
        ({"generator_cores": 0.9}, "generador de carga"),
        ({"partial": 3, "recall": 0.9}, "3 parciales"),
        ({"errors": {"error:X": 1}}, "error:X"),
        ({"recall": 0.99}, "recall 0.99"),
        ({"terms_moved": 1}, "elecciones"),
    ],
)
def test_a_doubtful_load_is_kept_and_said(cell: dict[str, Any], said: str) -> None:
    notes = cmp.warnings([_run("native", 2, 10.0, **cell)])
    assert len(notes) == 4  # one per load, and not two for the same cause
    assert all(said in note and "native, ronda 2" in note for note in notes)
    assert cmp.warnings([_run("native", 2, 10.0)]) == []


def test_the_start_is_measured_to_the_first_complete_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    searches = iter([TransportError("refused"), {"coverage": 0.5}, {"coverage": 1.0}])
    batches = iter([[{"ok": True}] * 63 + [{"ok": False}], [{"ok": True}] * 64])
    clock = iter(range(1000))
    closed = []

    class Client:
        def __init__(self, **_: Any) -> None: ...

        def search(self, *_: Any, **__: Any) -> dict[str, Any]:
            answer = next(searches)
            if isinstance(answer, Exception):
                raise answer
            return answer

        def batch(self, *_: Any) -> dict[str, Any]:
            return {"results": next(batches)}

        def close(self) -> None:
            closed.append(1)

    fake = SimpleNamespace(monotonic=lambda: float(next(clock)), sleep=lambda _: None)
    monkeypatch.setattr(cmp, "DVSClient", Client)
    monkeypatch.setattr(cmp, "time", fake)
    seen = cmp.first_answers(["a", "b"], 0.0, lambda: None)
    assert seen["first_search_s"] is not None and seen["first_write_s"] is not None
    assert seen["first_search_s"] < seen["first_write_s"]  # a batch half written did not count
    assert next(searches, None) is None and next(batches, None) is None and len(closed) == 2


def test_a_cluster_that_does_not_come_up_is_an_error() -> None:
    with pytest.raises(cmp.CompareError, match="up failed"):
        cmp.first_answers(["http://127.0.0.1:9"], cmp.time.monotonic(), lambda: 1)


@pytest.fixture
def docker(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    state: dict[str, Any] = {"ps": "", "status": "", "log": "abc"}

    def run(command: list[str], **_: Any) -> SimpleNamespace:
        return SimpleNamespace(returncode=0, stdout=state["ps"].encode())

    monkeypatch.setattr(cmp.subprocess, "run", run)
    monkeypatch.setattr(cmp, "_git", lambda *a: state["status" if a[0] == "status" else "log"])
    monkeypatch.setattr(
        cmp.time, "get_clock_info", lambda _: SimpleNamespace(resolution=state.get("clock", 1e-9))
    )
    return state


def _args(**changes: Any) -> Any:
    return SimpleNamespace(**{"rehearsal": False, "mount_src": False, "offline": False, **changes})


@pytest.mark.parametrize(
    ("change", "args", "message"),
    [
        ({"ps": "dvs-f2 dvs-f2-n1-1 8081"}, {"rehearsal": True}, "stop these containers"),
        ({}, {"mount_src": True}, "rehearsals"),
        ({}, {"offline": True}, "rehearsals"),
        ({"clock": 0.0156}, {}, "too coarse"),
        ({"status": " M src/x.py"}, {}, "uncommitted"),
        ({"log": ""}, {}, "commit the prediction"),
    ],
)
def test_an_unfair_or_unproven_comparison_is_refused(
    docker: dict[str, Any], change: dict[str, Any], args: dict[str, Any], message: str
) -> None:
    docker.update(change)
    with pytest.raises(cmp.CompareError, match=message):
        cmp.preflight(_args(**args))


def test_a_comparison_can_start(docker: dict[str, Any]) -> None:
    cmp.preflight(_args())
    docker.update(status=" M src/x.py", log="", ps="dvs-cmp-ray left-behind 8080", clock=0.0156)
    cmp.preflight(_args(rehearsal=True, mount_src=True))


@pytest.mark.parametrize("mounted", [False, True])
def test_a_run_starts_alone_even_after_one_that_was_cut_short(
    docker: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mounted: bool
) -> None:
    did: list[str] = []

    class Cluster:
        def __init__(self, system: cmp.System, *_: Any, **__: Any) -> None:
            self.name = system.project

        def down(self) -> None:
            did.append(f"down {self.name}")

        def build(self) -> None:
            did.append(f"build {self.name}")

    def run_system(system: cmp.System, *_: Any) -> dict[str, Any]:
        did.append(f"run {system.name}")
        return _run(system.name, 1, 10.0)

    monkeypatch.setattr(cmp, "ROOT", tmp_path)
    monkeypatch.setattr(cmp, "RUNS", tmp_path)
    monkeypatch.setattr(cmp, "Cluster", Cluster)
    monkeypatch.setattr(cmp, "run_system", run_system)
    monkeypatch.setattr(cmp, "generate_and_write", lambda _: tmp_path)
    monkeypatch.setattr(cmp, "_git_commit", lambda: "abc")
    options = ["--rehearsal", "--mount-src"] if mounted else ["--rehearsal"]
    assert cmp.main(["run", "--systems", "ray", "--rounds", "1", *options]) == 0
    before = did[: did.index("run ray")]
    assert {"down dvs-cmp-ray", "down dvs-cmp-native"} <= set(before)
    assert [d for d in did if d.startswith("build")] == ([] if mounted else ["build dvs-cmp-ray"])


def test_only_a_finished_official_comparison_is_archived(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    results = tmp_path / "results"
    monkeypatch.setattr(cmp, "RESULTS", results)
    monkeypatch.setattr(cmp, "ROOT", tmp_path)
    cell = tmp_path / "r1-ray" / "search-1"
    cell.mkdir(parents=True)
    cmp.write_latencies(cell / "latencies.csv", [_row("search", 1.0, 5.0)])
    (tmp_path / "report.md").write_text("report", encoding="utf-8")
    for changes in ({"rehearsal": True}, {"rounds": 3}, {}):
        summary = _summary([_run("ray", 1, 10.0)], **changes)
        (tmp_path / "compare.json").write_text(json.dumps(summary), encoding="utf-8")
        code = cmp.main(["archive", str(tmp_path)])
        assert code == (1 if changes else 0)
        assert results.exists() is not bool(changes)
    with gzip.open(results / "latencies.csv.gz", "rt", encoding="utf-8") as stream:
        assert stream.read().splitlines()[1] == "r1-ray,search-1,search,5.000000,ok"
