"""experiments/j3_08_read_order.py on synthetic runs (the J3-08 before and after batches)."""

from __future__ import annotations

import json
import tarfile
from pathlib import Path
from typing import Any

import pytest

from experiments import j3_08_read_order as j38

F2_SLOW = Path(__file__).resolve().parents[2] / "experiments/results/f2/f2-rj12-netem-cluster"


def host_files(d: Path, sci: tuple[int, int] = (1000, 1600), kernel: str = "") -> None:
    (d / "host-sci.txt").write_text(f"1000.5 {sci[0]}\n1060.5 {sci[1]}\n")
    (d / "host-kernel.txt").write_text(kernel)


def capacity_run(root: Path, name: str, commit: str, rows: dict[int, tuple[float, float]]) -> Path:
    """rows: clients -> (searches/s, % partial)."""
    d = root / name
    (d / "logs").mkdir(parents=True)
    (d / "commit.txt").write_text(commit + "\n")
    for clients, (rate, partial) in rows.items():
        result = {
            "command": "search",
            "clients": clients,
            "per_second": rate,
            "full_per_second": rate * (1 - partial / 100),
            "partial_pct": partial,
            "p50_ms": 50.0,
            "p99_ms": 90.0,
            "hedges_per_search": 0.1,
            "over_deadline_g8": 0,
            "elections_by_status": 0,
        }
        (d / f"result-search-c{clients}.json").write_text(json.dumps(result))
    events = [
        {"event": "raft.leader_elected", "node_id": "n1", "mono": 1.0},
        {"event": "search.served", "node_id": "n1", "mono": 2.0},
    ]
    (d / "logs" / "storage-n1.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
    host_files(d)
    return d


def test_kind_of_reads_the_run_ids_of_the_script() -> None:
    assert j38.kind_of(Path("runs/f3-j308-after-capacity-2")) == "capacity"
    assert j38.kind_of(Path("runs/f3-j308-before-warmup")) == "warmup"
    assert j38.kind_of(Path("runs/f3-j308-after-slow-c8-3")) == "slow"
    for other in ("rj04-capacity", "f3-j308-after-slow", "f3-j308-after-capacity"):
        with pytest.raises(ValueError):
            j38.kind_of(Path("runs") / other)


def test_host_counts_interrupts_and_flags_kernel_warnings(tmp_path: Path) -> None:
    host_files(
        tmp_path,
        sci=(1000, 7000),
        kernel="-- Journal begins --\nkernel: usb 1-1: new device\nkernel: ACPI Warning: storm\n",
    )
    h = j38.host(tmp_path)
    assert (h["sci"], h["sci_per_s"], h["seconds"]) == (6000, 100.0, 60.0)
    assert h["kernel_lines"] == 2  # journalctl's own "-- ..." notes are not kernel messages
    assert h["kernel_warnings"] == ["kernel: ACPI Warning: storm"]


def test_host_without_interrupt_counter_says_so(tmp_path: Path) -> None:
    (tmp_path / "host-sci.txt").write_text("1000.5 NA\n1060.5 NA\n")
    assert j38.host(tmp_path)["sci"] is None


def test_capacity_reads_the_rows_the_commit_and_n_of_rnf2(tmp_path: Path) -> None:
    rows = {8: (40.0, 30.0), 1: (20.0, 0.0), 4: (45.0, 0.5), 2: (35.0, 0.0)}
    d = capacity_run(tmp_path, "f3-j308-after-capacity-1", "abc1234def", rows)
    c = j38.capacity(d)
    assert [r["clients"] for r in c["rows"]] == [1, 2, 4, 8]
    assert c["n_per_second"] == 35.0  # the highest rate with 0 % partials, not the highest rate
    assert c["git_commit"] == "abc1234def"
    assert j38.raft_events(d / "logs") == [
        json.dumps({"event": "raft.leader_elected", "node_id": "n1", "mono": 1.0})
    ]


def test_batch_and_compare_put_both_versions_side_by_side(tmp_path: Path) -> None:
    out = tmp_path / "out"
    rates = {
        "before": [(17.0, 27.4), (18.0, 27.4)],
        "after": [(40.0, 60.0), (40.0, 60.0)],
    }
    for label, reps in rates.items():
        dirs = [
            capacity_run(
                tmp_path / label,
                f"f3-j308-{label}-capacity-{i}",
                f"{label}-commit",
                {1: (one, 0.0), 2: (two, 0.0)},
            )
            for i, (one, two) in enumerate(reps, start=1)
        ]
        warmup = tmp_path / label / f"f3-j308-{label}-warmup"
        warmup.mkdir()
        host_files(warmup, sci=(0, 60000))
        args = ["batch", *map(str, [*dirs, warmup]), "--json", str(out / f"{label}.json")]
        assert j38.main([*args, "--raft-events", str(out)]) == 0
        assert (out / dirs[0].name / "raft-events.jsonl").read_text().count("\n") == 1
    md = out / "comparison.md"
    summaries = [str(out / "before.json"), str(out / "after.json")]
    assert j38.main(["compare", *summaries, "--markdown", str(md)]) == 0
    text = md.read_text(encoding="utf-8")
    assert "- **antes** (`before-`, 2 ejecuciones): N" in text and "= 27,4 búsquedas/s" in text
    assert "= 60 búsquedas/s" in text
    assert "| 1 | antes | 17,5 (17–18) |" in text and "| 1 | después | 40 |" in text
    assert "`f3-j308-before-warmup` | 1000 |" in text
    assert "None" not in text


# ───────────────────────────── STEP=slow: one node slow ─────────────────────────────


def slow_run(
    root: Path, name: str, clients: int, slow: int, *, status: str = "recovered", until: float = 13
) -> Path:
    """n2 slow from 2 s to 12 s; one search per 100 ms, each through the next gateway. `slow` of
    every 10 searches of the healthy gateways take 150 ms, and all those of n2."""
    d = root / name
    (d / "client").mkdir(parents=True)
    (d / "commit.txt").write_text("abc1234def\n")
    (d / "run.json").write_text(json.dumps({"clients": clients, "fault_status": status}))
    marks = [("fault_applied", 2.0), ("fault_recovered", 12.0)]
    journal = [{"event": e, "mono": t, "kind": "netem", "target": "n2"} for e, t in marks]
    (d / "faults.jsonl").write_text("".join(json.dumps(e) + "\n" for e in journal))
    rows: list[dict[str, Any]] = []
    healthy = 0
    for i in range(int(until * 10)):
        start, node = i / 10 + 0.001, i % 5 + 1
        wait = 0.05
        if 2 <= start < 12:
            healthy += node != 2
            wait = 0.15 if node == 2 or healthy % 10 < slow else 0.05
        summary = {"coverage": 1.0, "partial": False}
        rows.append(
            {
                "op": "search",
                "t_inv_mono": start,
                "t_resp_mono": start + wait,
                "outcome": "ok",
                "result_summary": summary,
                "gateway": f"http://127.0.0.1:{8080 + node}",
            }
        )
    (d / "client" / "history-0.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    host_files(d)
    return d


def test_slow_node_separates_the_gateway_of_the_slow_node(tmp_path: Path) -> None:
    r = j38.slow_node(slow_run(tmp_path, "f3-j308-after-slow-c2-1", clients=2, slow=3))
    assert (r["valid"], r["slow_node"], r["held_s"], r["clients"]) == (True, "n2", 10.0, 2)
    assert (r["healthy"]["searches"], r["healthy"]["slow_pct"]) == (80, 30.0)
    assert (r["slow"]["searches"], r["slow"]["slow_pct"]) == (20, 100.0)
    assert (r["before_fault"]["searches"], r["before_fault"]["slow_pct"]) == (20, 0.0)
    assert (r["healthy"]["errors"], r["healthy"]["partial"]) == (0, 0)


def test_a_slow_run_whose_fault_was_not_removed_or_outlived_the_load_is_not_valid(
    tmp_path: Path,
) -> None:
    kept = slow_run(tmp_path, "f3-j308-after-slow-c2-1", 2, 0, status="failed")
    short = slow_run(tmp_path, "f3-j308-after-slow-c2-2", 2, 0, until=11)
    assert [j38.slow_node(d)["valid"] for d in (kept, short)] == [False, False]


def test_slow_node_on_the_run_of_phase_2_that_it_repeats(tmp_path: Path) -> None:
    """The delivered code, measured: the baseline that the prediction quotes."""
    for name in ("run.json", "faults.jsonl"):
        (tmp_path / name).write_bytes((F2_SLOW / name).read_bytes())
    for packed in ("logs.tar.gz", "client/histories.tar.gz"):
        with tarfile.open(F2_SLOW / packed) as tar:
            tar.extractall(tmp_path, filter="data")
    r = j38.slow_node(tmp_path)
    assert (r["valid"], r["slow_node"], r["clients"]) == (True, "n2", 8)
    assert (r["healthy"]["searches"], r["healthy"]["slow_pct"]) == (954, 6.8)
    assert (r["slow"]["searches"], r["slow"]["slow_pct"]) == (240, 34.2)
    assert (r["healthy"]["partial"], r["slow"]["partial"]) == (0, 5)  # one with coverage 0
    assert r["elections"] == {"raft.election_started": 0}


def test_compare_slow_applies_the_criterion_to_each_load(tmp_path: Path) -> None:
    slow = {"before": {2: 1, 8: 1}, "after": {2: 5, 8: 1}}
    for label, by_clients in slow.items():
        dirs = [
            slow_run(tmp_path, f"f3-j308-{label}-slow-c{c}-{i}", c, share)
            for c, share in by_clients.items()
            for i in (1, 2)
        ]
        dirs.append(slow_run(tmp_path, f"f3-j308-{label}-slow-c2-3", 2, 9, until=11))  # not valid
        args = ["batch", *map(str, dirs), "--json", str(tmp_path / f"{label}.json")]
        assert j38.main(args) == 0
    md = tmp_path / "comparison.md"
    summaries = [str(tmp_path / "before.json"), str(tmp_path / "after.json")]
    assert j38.main(["compare", *summaries, "--markdown", str(md)]) == 0
    text = md.read_text(encoding="utf-8")
    assert "Con 2 clientes, por los gateways sanos: 40 puntos más" in text
    assert "(máximo 5): **no se cumple**." in text
    assert "Con 8 clientes, por los gateways sanos: 0 puntos más" in text
    assert "(máximo 5): se cumple." in text
    assert text.count("`f3-j308-after-slow-c2-3` no cuenta") == 1
    assert "| 2 | después | 2 | 80 | 50 |" in text and "| 8 | antes | 2 | 80 | 10 |" in text
    assert "None" not in text


def test_compare_slow_does_not_judge_a_machine_where_every_search_is_already_slow(
    tmp_path: Path,
) -> None:
    """With 100 % slow searches before, the criterion could not fail: that is not a pass."""
    data = {
        label: j38.batch([slow_run(tmp_path, f"f3-j308-{label}-slow-c2-1", 2, slow=10)])
        for label in ("before", "after")
    }
    text = j38.compare_slow(data["before"], data["after"])
    assert "Con 2 clientes: **no se puede juzgar**" in text and "el 100 % de las búsquedas" in text
    assert "se cumple" not in text
