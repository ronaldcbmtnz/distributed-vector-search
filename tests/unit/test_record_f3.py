"""record.md of phase 3: complete, with the numbers of the run, and never left half written."""

from __future__ import annotations

import gzip
import json
import tarfile
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from experiments import host_record, record_f3
from experiments.catalog_f3 import load_catalog

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "experiments" / "results"


def test_no_archived_record_has_a_field_to_be_written() -> None:
    """Agreement B3. If this fails, a run was archived and nobody has reviewed it yet: write its
    fields 8 to 10 (result, conclusion, uncertainty) before committing the evidence."""
    assert record_f3.unfinished_records(RESULTS / "f3") == {}


def record(**bodies: str) -> str:
    return "# X\n" + "".join(
        f"\n## {i}. {title}\n\n{bodies.get(title, 'algo')}\n"
        for i, title in enumerate(record_f3.FIELDS, start=1)
    )


def test_a_missing_empty_or_pending_field_is_found() -> None:
    assert record_f3.pending_fields(record()) == []
    assert record_f3.pending_fields(record(Resultado="Pendiente.", Predicción="")) == [
        "Predicción",
        "Resultado",
    ]
    assert record_f3.pending_fields(record(Conclusión="Pendiente. Si se adopta, ...")) == [
        "Conclusión"
    ]
    assert record_f3.pending_fields("# X\n") == list(record_f3.FIELDS)
    # a word inside a finished field is not a pending field, and sub-headings belong to it
    done = "Refutada.\n\n### Detalle\n\nQueda pendiente medirlo con más clientes."
    assert record_f3.pending_fields(record(Resultado=done)) == []


def test_only_records_with_evidence_beside_them_have_to_be_finished(tmp_path: Path) -> None:
    for name in ("planned", "archived", "nested"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "record.md").write_text(record(Resultado="Pendiente."), "utf-8")
    (tmp_path / "archived" / "run.json").write_text("{}")
    (tmp_path / "nested" / "after" / "r1").mkdir(parents=True)
    (tmp_path / "nested" / "after" / "r1" / "result.json").write_text("{}")
    assert record_f3.unfinished_records(tmp_path) == {
        "archived/record.md": ["Resultado"],
        "nested/record.md": ["Resultado"],
    }


# ───────────────────────────── the automatic fields ─────────────────────────────


@pytest.fixture(scope="module")
def real_run(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The archived run f2-rj14-leader, unpacked as it was in runs/."""
    source, d = RESULTS / "f2" / "f2-rj14-leader", tmp_path_factory.mktemp("run")
    (d / "client").mkdir()
    for name in ("run.json", "status_before.json", "status_after.json"):
        (d / name).write_bytes((source / name).read_bytes())
    packed = (source / "client" / "latencies.csv.gz").read_bytes()
    (d / "client" / "latencies.csv").write_bytes(gzip.decompress(packed))
    with tarfile.open(source / "client" / "histories.tar.gz") as tar:
        tar.extractall(d, filter="data")
    return d


def render(run_dir: Path, load: dict[str, Any] | None = None, **campaign: Any) -> str:
    run = json.loads((run_dir / "run.json").read_text(encoding="utf-8")) | (load or {})
    run["ready_too_early"] = {"replicas_restarted": 8, "ready_too_early": 0}
    run["host"] = {"acpi_interrupts_per_s": 3.5, "kernel_warnings": 0}
    run["campaign"] = {
        "command": ["python", "-m", "experiments.runner_native"],
        "dockerfile": "deploy/native/Dockerfile.offline",
        "clusters_tried": 1,
        "prediction": {"commit": "a" * 40, "date": "2026-12-24"},
        **campaign,
    }
    faults = ("node-kill:leader:s0",)
    return record_f3.render(replace(load_catalog()["F0-prueba"], faults=faults), run_dir, run)


def test_the_record_of_a_real_run_has_its_automatic_fields_and_its_numbers(real_run: Path) -> None:
    text = render(real_run)
    assert record_f3.pending_fields(text) == ["Resultado", "Conclusión", "Incertidumbre"]
    assert "Fijada en el commit `aaaaaaaaaa` (2026-12-24), antes de ejecutar." in text
    for expected in (  # the same figures as its report.md
        "5 nodos, S = 8, RF = 5",
        "Aplicados como: `node-kill:n2`, a los 2,29 s de carga",
        "| Búsqueda, p50 / p95 / p99 | 41,9 / 80,8 / 99,6 ms |",
        "| Escritura, p50 / p95 / p99 | 16,8 / 72,0 / 125,1 ms |",
        "| Búsqueda por el gateway de n5, p50 / p95 / p99 |",
        "| Búsquedas / escrituras / errores | 2000 / 2000 / 28 |",
        "| Failover, el shard más lento (s) | 1,65 |",
        "| Violaciones del checker / escrituras perdidas | 0 / 0 |",
        "302 `read_your_writes`",
        "3,50 interrupciones ACPI por segundo; avisos del kernel: 0.",
    ):
        assert expected in text, expected
    assert "None" not in text


def test_the_record_says_what_a_reader_must_not_miss(real_run: Path) -> None:
    text = render(real_run, prediction=None, clusters_tried=3, broken=["2 violaciones"])
    assert "No vale como evidencia" in text
    assert "Se levantaron 3 clústeres" in text
    assert "**Garantía incumplida**: 2 violaciones" in text


def test_the_record_names_the_load_of_phase_3(real_run: Path) -> None:
    before = render(real_run)
    assert "3 reintentos del SDK y 10 s de plazo" in before  # what the clients of phase 2 waited
    assert "Shard caliente" not in before and "en conflicto" not in before
    load = {"client_timeout_s": 2.5, "write_percent": 50, "writes": 2000, "hot_shard": 0}
    filtered = {"filter": {"price": {"$lt": 900.0}}, "filter_passes": 4480}
    text = render(real_run, {**load, **filtered, "write_conflicts": 0})
    for expected in (
        "2,5 s de plazo por intento",
        "Mezcla: 2000 búsquedas y 2000 escrituras (50 %).",
        "todas las escrituras de la carga van a s0.",
        '`{"price": {"$lt": 900.0}}`; lo cumplen 4480 vectores.',
        "| Escrituras en conflicto (mismo id, a la vez) | 0 |",
    ):
        assert expected in text, expected


def test_the_replication_lag_is_the_furthest_ready_replica() -> None:
    def replica(node: str, role: str, applied: int, ready: bool = True) -> dict[str, Any]:
        base = {"shard": 0, "role": role, "ready": ready, "applied_seq": applied}
        return {**base, "commit_seq": 100, "replica_id": f"s0/{node}"}

    replicas = [replica("n1", "leader", 99), replica("n2", "follower", 93)]
    replicas += [replica("n3", "follower", 5, ready=False), {"replica_id": "s0/n4", "shard": 0}]
    assert record_f3.replication_lag({"body": {"replicas": replicas}}) == 7
    assert record_f3.replication_lag({}) is None


# ───────────────────────────── the host ─────────────────────────────


def test_the_host_record_counts_interrupts_and_warnings() -> None:
    counts, times = iter([1000, 7000]), iter([50.0, 110.0])
    watch = host_record.HostWatch(
        sci=lambda: next(counts), kernel=lambda since: [f"{since}: ACPI"], clock=lambda: next(times)
    )
    assert watch.finish() == {
        "seconds": 60.0,
        "acpi_interrupts": 6000,
        "acpi_interrupts_per_s": 100.0,
        "kernel_warnings": 1,
        "kernel_warning_lines": ["50.0: ACPI"],
    }


def test_what_the_host_does_not_tell_is_unknown_not_zero(tmp_path: Path) -> None:
    done = host_record.HostWatch(sci=lambda: None, kernel=lambda since: None).finish()
    assert done["acpi_interrupts"] is None and done["kernel_warnings"] is None
    assert host_record.read_sci(tmp_path / "missing") is None
    (tmp_path / "sci").write_text("  4242\t  EN     enabled      unmasked\n")
    assert host_record.read_sci(tmp_path / "sci") == 4242
