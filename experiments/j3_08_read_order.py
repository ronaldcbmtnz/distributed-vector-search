"""J3-08: summary of the before and after batches of the read order (j3_08_read_order.sh).

    python -m experiments.j3_08_read_order batch RUN_DIR... --json OUT.json
    python -m experiments.j3_08_read_order compare BEFORE.json AFTER.json --markdown OUT.md

Each run is the step `capacity` of RJ-04 (100 000 vectors): the `result-search-c*.json` of
rj04_calibration.py and N, the highest rate with 0 % partials (RNF-2), with the commit of the
measured code and the host (ACPI interrupts and kernel messages of its window), to recognise the
stalls of the measuring machine (plan phase 3, §0).

With STEP=slow the runs are the searches of f2-rj12-netem-cluster while n2 is slow, seen through
the 4 healthy gateways and through the gateway of the slow node.
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
from pathlib import Path
from typing import Any

import numpy as np

from experiments.rj_analysis import G8_BOUND_MS, Run, event_counts, gateways, search_stats

KERNEL_WARNING = re.compile(
    r"warn|error|fail|stall|hung|lockup|acpi|firmware|thermal|throttl", re.IGNORECASE
)
CAPACITY_FIELDS = (
    "per_second",
    "full_per_second",
    "partial_pct",
    "p50_ms",
    "p99_ms",
    "hedges_per_search",
    "over_deadline_g8",
    "elections_by_status",
)
ATTEMPT_MS = 120.0  # `attempt` of config.native.yaml: a search this long waited for a slow replica
MAX_EXTRA_SLOW = 5.0  # points; the criterion of results/f3/j3-08-slow-node/record.md


def kind_of(run_dir: Path) -> str:
    """capacity, slow or warmup, from the run id given by the script."""
    match = re.fullmatch(
        r"f3-j308-(?:before|after)-(?:(warmup)|(capacity)-\d+|(slow)-c\d+-\d+)", run_dir.name
    )
    if match is None:
        raise ValueError(f"not a J3-08 run: {run_dir.name}")
    return str(match.group(match.lastindex or 0))


def host(run_dir: Path) -> dict[str, Any]:
    """`host-sci.txt`: one `<epoch s> <ACPI SCI count>` line before and one after the run;
    `host-kernel.txt`: `journalctl -k` from the start of the run."""
    out: dict[str, Any] = {"sci": None, "sci_per_s": None, "kernel_lines": None}
    sci_path = run_dir / "host-sci.txt"
    if sci_path.exists():
        marks = [line.split() for line in sci_path.read_text().splitlines() if line.strip()]
        if len(marks) >= 2 and all(m[1].isdigit() for m in (marks[0], marks[-1])):
            seconds = float(marks[-1][0]) - float(marks[0][0])
            out["sci"] = int(marks[-1][1]) - int(marks[0][1])
            out["sci_per_s"] = round(out["sci"] / seconds, 2) if seconds > 0 else None
            out["seconds"] = round(seconds, 1)
    kernel_path = run_dir / "host-kernel.txt"
    if kernel_path.exists():
        lines = [
            line
            for line in kernel_path.read_text(errors="replace").splitlines()
            if line.strip() and not line.startswith("-- ")  # journalctl's own notes
        ]
        out["kernel_lines"] = len(lines)
        out["kernel_warnings"] = [line for line in lines if KERNEL_WARNING.search(line)][:20]
    return out


def commit_of(run_dir: Path) -> str | None:
    commit = run_dir / "commit.txt"
    return commit.read_text().strip() if commit.exists() else None


def _latencies(searches: list[dict[str, Any]]) -> dict[str, Any]:
    """`slow_pct`: % of the searches that took ATTEMPT_MS or more, as the client saw them."""
    ms = [1000 * (h["t_resp_mono"] - h["t_inv_mono"]) for h in searches]
    p50, p99 = np.percentile(ms, (50, 99)).round(1).tolist() if ms else (None, None)
    stats = search_stats(searches)
    return {
        "searches": len(ms),
        "slow_pct": round(100 * sum(x >= ATTEMPT_MS for x in ms) / len(ms), 1) if ms else None,
        "p50_ms": p50,
        "p99_ms": p99,
        "partial": stats["partial"],
        "errors": len(ms) - stats["answered"],
        "over_deadline_g8": sum(x > G8_BOUND_MS for x in ms),
    }


def slow_node(run_dir: Path) -> dict[str, Any]:
    """The searches that started while the node was slow. `valid`: the fault was applied and
    removed, and the load outlasted it."""
    run = Run(run_dir)
    searches = [h for h in run.histories if h["op"] == "search"]
    node = next(str(e["target"]) for e in run.journal if e["event"] == "fault_applied")
    url = f":{8080 + int(node[1:])}"  # its published port (agreement A1)
    held = [h for h in searches if run.during(h)]
    outlasted = run.t1 is not None and any(h["t_inv_mono"] >= run.t1 for h in searches)
    by_gateway = gateways(run)
    hedges = {n: g["hedges_during"] for n, g in by_gateway["gateways"].items()}
    out = {
        "run": run_dir.name,
        "git_commit": commit_of(run_dir),
        "clients": run.run["clients"],
        "valid": run.run.get("fault_status") == "recovered" and outlasted,
        "slow_node": node,
        "held_s": by_gateway["held_s"],
        "elections": event_counts(run, ("raft.election_started",), since=run.t0),
        "before_fault": _latencies([h for h in searches if h["t_inv_mono"] < (run.t0 or 0.0)]),
        "healthy": _latencies([h for h in held if not str(h["gateway"]).endswith(url)]),
        "slow": _latencies([h for h in held if str(h["gateway"]).endswith(url)]),
        "host": host(run_dir),
    }
    out["healthy"]["hedges"] = sum(count for n, count in hedges.items() if n != node)
    out["slow"]["hedges"] = hedges.get(node, 0)
    return out


def capacity(run_dir: Path) -> dict[str, Any]:
    rows = []
    for path in run_dir.glob("result-search-c*.json"):
        data = json.loads(path.read_text(encoding="utf-8"))
        rows.append({"clients": data["clients"], **{k: data.get(k) for k in CAPACITY_FIELDS}})
    rows.sort(key=lambda r: r["clients"])
    complete = [r["per_second"] for r in rows if r["partial_pct"] == 0 and r["per_second"]]
    return {
        "run": run_dir.name,
        "git_commit": commit_of(run_dir),
        "rows": rows,
        "n_per_second": max(complete, default=None),  # RNF-2: the highest rate, 0 % partials
        "host": host(run_dir),
    }


def raft_events(log_dir: Path) -> list[str]:
    """The `raft.*` lines of the storage logs (the evidence of elections kept by RJ-04)."""
    lines = []
    for path in sorted(log_dir.glob("storage-*.jsonl")):
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if '"event": "raft.' in line or '"event":"raft.' in line:
                lines.append(line)
    return lines


def batch(run_dirs: list[Path]) -> dict[str, Any]:
    runs, warmup, slow = [], [], []
    for d in sorted(run_dirs):
        if kind_of(d) == "warmup":
            warmup.append({"run": d.name, "host": host(d)})
        elif kind_of(d) == "slow":
            slow.append(slow_node(d))
        else:
            runs.append(capacity(d))
    return {"warmup": warmup, "runs": runs} | ({"slow_runs": slow} if slow else {})


def _num(v: Any) -> str:
    if v is None:
        return "—"
    return f"{v:g}".replace(".", ",") if isinstance(v, int | float) else str(v)


def _spread(values: list[Any]) -> str:
    vals = [v for v in values if v is not None]
    if not vals:
        return "—"
    if min(vals) == max(vals):
        return _num(vals[0])
    return f"{_num(round(statistics.fmean(vals), 2))} ({_num(min(vals))}–{_num(max(vals))})"


def compare(before: dict[str, Any], after: dict[str, Any]) -> str:
    """Markdown: before against after (mean and range of the runs of each batch)."""
    versions = (("antes", before), ("después", after))
    out = [
        "# J3-08 — Reparto de réplicas: antes y después",
        "",
        "Generado por `python -m experiments.j3_08_read_order compare`. Cada celda: media y rango",
        "de las ejecuciones de la tanda.",
        "",
    ]
    for label, data in versions:
        commits = sorted({str(r["git_commit"])[:7] for r in data["runs"]})
        ns = _spread([r["n_per_second"] for r in data["runs"]])
        out.append(
            f"- **{label}** (`{'`, `'.join(commits)}`, {len(data['runs'])} ejecuciones): "
            f"N, el mayor caudal con 0 % de parciales = {ns} búsquedas/s"
        )
    out += [
        "",
        "## Capacidad (100 000 vectores, solo búsquedas `eventual`, plazo 300 ms)",
        "",
        "| Clientes | Versión | Respuestas/s | Trabajo útil/s | Parciales (%) | p50 (ms) |"
        " p99 (ms) | *Hedges* por búsqueda | Fuera de plazo (G8) | Elecciones |",
        "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for clients in sorted(
        {w["clients"] for _, d in versions for r in d["runs"] for w in r["rows"]}
    ):
        for label, data in versions:
            rows = [w for r in data["runs"] for w in r["rows"] if w["clients"] == clients]
            if rows:
                cells = [_spread([w[k] for w in rows]) for k in CAPACITY_FIELDS]
                out.append(f"| {clients} | {label} | " + " | ".join(cells) + " |")
    out += _host_table([(label, [*d["warmup"], *d["runs"]]) for label, d in versions])
    return "\n".join(out) + "\n"


def _host_table(versions: list[tuple[str, list[dict[str, Any]]]]) -> list[str]:
    out = [
        "",
        "## Anfitrión",
        "",
        "| Versión | Ejecución | Interrupciones SCI/s | Líneas del kernel | Avisos del kernel |",
        "|---|---|---:|---:|---:|",
    ]
    for label, runs in versions:
        for r in runs:
            h = r["host"]
            out.append(
                f"| {label} | `{r['run']}` | {_num(h['sci_per_s'])} | {_num(h['kernel_lines'])} | "
                f"{len(h.get('kernel_warnings') or [])} |"
            )
    return out


def compare_slow(before: dict[str, Any], after: dict[str, Any]) -> str:
    """Markdown: the searches while one node was slow, before against after."""
    versions = (("antes", before["slow_runs"]), ("después", after["slow_runs"]))
    out = [
        "# J3-08 — Búsquedas con un nodo lento: antes y después",
        "",
        "Generado por `python -m experiments.j3_08_read_order compare`. Solo cuentan las búsquedas",
        "que empezaron con el nodo lento. Cada celda: media y rango de las ejecuciones válidas.",
        "",
    ]
    for label, runs in versions:
        commits = sorted({str(r["git_commit"])[:7] for r in runs})
        out.append(f"- **{label}** (`{'`, `'.join(commits)}`): {len(runs)} ejecuciones")
        out += [
            f"  - `{r['run']}` no cuenta: el fallo no se aplicó o no se retiró, o la carga terminó"
            " antes que él"
            for r in runs
            if not r["valid"]
        ]
    all_clients = sorted({r["clients"] for _, runs in versions for r in runs})
    for side, title in (("healthy", "los 4 gateways sanos"), ("slow", "el gateway del nodo lento")):
        out += [
            "",
            f"## Por {title}",
            "",
            f"| Clientes | Versión | Ejecuciones | Búsquedas | De {ATTEMPT_MS:g} ms o más (%) |"
            " p50 (ms) | p99 (ms) | *Hedges* | Parciales | Errores | Fuera de plazo (G8) |",
            "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        fields = ("searches", "slow_pct", "p50_ms", "p99_ms", "hedges", "partial", "errors")
        for clients in all_clients:
            for label, runs in versions:
                rows = [r[side] for r in runs if r["valid"] and r["clients"] == clients]
                cells = [_spread([w[k] for w in rows]) for k in (*fields, "over_deadline_g8")]
                out.append(f"| {clients} | {label} | {len(rows)} | " + " | ".join(cells) + " |")
    out += ["", "## Criterio", ""]
    for clients in all_clients:
        means = [
            [r["healthy"]["slow_pct"] for r in runs if r["valid"] and r["clients"] == clients]
            for _, runs in versions
        ]
        if not all(means):
            out.append(f"- Con {clients} clientes: faltan ejecuciones válidas.")
            continue
        base = statistics.fmean(means[0])
        if base + MAX_EXTRA_SLOW > 100:  # no result could fail: the machine is too slow to tell
            out.append(
                f"- Con {clients} clientes: **no se puede juzgar**. Antes ya tardaba"
                f" {ATTEMPT_MS:g} ms o más el {_num(round(base, 1))} % de las búsquedas, y no cabe"
                f" una subida de más de {MAX_EXTRA_SLOW:g} puntos."
            )
            continue
        extra = round(statistics.fmean(means[1]) - base, 1)
        verdict = "se cumple" if extra <= MAX_EXTRA_SLOW else "**no se cumple**"
        out.append(
            f"- Con {clients} clientes, por los gateways sanos: {_num(extra)} puntos más de"
            f" búsquedas de {ATTEMPT_MS:g} ms o más (máximo {MAX_EXTRA_SLOW:g}): {verdict}."
        )
    elections = [
        f"`{r['run']}`: {r['elections']['raft.election_started']}"
        for _, runs in versions
        for r in runs
        if r["elections"]["raft.election_started"]
    ]
    out.append(f"- Elecciones desde el fallo: {', '.join(elections) or 'ninguna'}.")
    batches = zip(versions, (before, after), strict=True)
    out += _host_table([(label, [*d["warmup"], *runs]) for (label, runs), d in batches])
    return "\n".join(out) + "\n"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="command", required=True)
    b = sub.add_parser("batch", help="summary of one batch (before or after)")
    b.add_argument("runs", nargs="+", type=Path)
    b.add_argument("--json", type=Path, required=True)
    b.add_argument("--raft-events", type=Path, help="directory: raft.* lines of each run")
    c = sub.add_parser("compare", help="markdown table, before against after")
    c.add_argument("before", type=Path)
    c.add_argument("after", type=Path)
    c.add_argument("--markdown", type=Path, required=True)
    args = p.parse_args(argv)
    if args.command == "batch":
        text = json.dumps(batch(args.runs), indent=2, ensure_ascii=False) + "\n"
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(text, encoding="utf-8")
        for d in args.runs if args.raft_events else []:
            if kind_of(d) == "capacity" and (d / "logs").is_dir():
                dest = args.raft_events / d.name / "raft-events.jsonl"
                dest.parent.mkdir(parents=True, exist_ok=True)
                lines = raft_events(d / "logs")
                dest.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
        print(args.json)
    else:
        before = json.loads(args.before.read_text(encoding="utf-8"))
        after = json.loads(args.after.read_text(encoding="utf-8"))
        table = compare_slow if "slow_runs" in before else compare
        args.markdown.write_text(table(before, after), encoding="utf-8")
        print(args.markdown)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
