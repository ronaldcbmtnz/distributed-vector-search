"""experiments/j3_08_read_order.py on synthetic runs (the J3-08 before and after batches)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from experiments import j3_08_read_order as j38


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
    with pytest.raises(ValueError):
        j38.kind_of(Path("runs/rj04-capacity"))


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
