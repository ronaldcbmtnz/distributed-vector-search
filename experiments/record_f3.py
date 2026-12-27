"""The record of a phase 3 run: record.md, with the 10 fields of the methodology (agreement B3).

From the catalog: scenario, workload, claim and prediction. From the run: configuration, trigger
and evidence, with the numbers that every record reports (agreement B4). By hand, when the run is
reviewed: result, conclusion and uncertainty. `pending_fields` finds what is still to be written; a
unit test fails while archived evidence has a record with one (tests/unit/test_record_f3.py).
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from experiments.analysis import load_histories, percentile, read_latencies
from experiments.catalog_f3 import Scenario
from experiments.rj_analysis import _gateway_node

FIELDS = (
    "Escenario",
    "Workload",
    "Afirmación",
    "Predicción",
    "Configuración",
    "Disparo",
    "Evidencia",
    "Resultado",
    "Conclusión",
    "Incertidumbre",
)
PENDING = "Pendiente."
NONE = "—"
HEADING = re.compile(r"^## (\d+)\. (.+?)\s*$", re.MULTILINE)


def num(value: Any, digits: int = 1) -> str:
    """A number as the documents write it (decimal comma), or a dash if it is unknown."""
    if value is None or isinstance(value, bool):
        return NONE
    if isinstance(value, float):
        return f"{value:.{digits}f}".replace(".", ",")
    return str(value)


def _json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    return data if isinstance(data, dict) else {}


# ───────────────────────────── numbers (B4) ─────────────────────────────


def replication_lag(status: Mapping[str, Any]) -> int | None:
    """The furthest a ready replica was behind the commit of its leader, in entries."""
    replicas = (status.get("body") or status).get("replicas") or []
    commit = {r["shard"]: r["commit_seq"] for r in replicas if r.get("role") == "leader"}
    lags = [
        commit[r["shard"]] - r["applied_seq"]
        for r in replicas
        if r.get("ready") and r.get("shard") in commit and "applied_seq" in r
    ]
    return max((max(0, lag) for lag in lags), default=None)


def _latency(values: Iterable[float]) -> dict[str, float | None]:
    data = list(values)
    return {f"p{p}": percentile(data, p) for p in (50, 95, 99)}


def numbers(run_dir: Path, run: Mapping[str, Any]) -> dict[str, Any]:
    """What a runner_native run measured, seen by its clients."""
    path = run_dir / "client" / "latencies.csv"
    rows = read_latencies(path) if path.exists() else []
    searches = [r for r in rows if r["op"] == "search"]
    gets = [r for r in rows if r["op"] == "get"]
    writes = [r for r in rows if r["op"] not in {"search", "get"}]
    span = max((r["t_resp"] for r in rows), default=0.0) - min(
        (r["t_inv"] for r in rows), default=0
    )
    ok = [r for r in rows if not r["status"].startswith("error:")]
    by_gateway: dict[str, list[float]] = {}
    for h in load_histories(run_dir / "client"):
        probe = "-minority-" in str(h.get("client_id"))
        if h.get("op") == "search" and h.get("outcome") == "ok" and not probe:
            took = 1000 * (h["t_resp_mono"] - h["t_inv_mono"])
            by_gateway.setdefault(_gateway_node(h.get("gateway")), []).append(took)
    replicas = (_json(run_dir / "status_before.json").get("body") or {}).get("replicas") or []
    shards = {r["shard"] for r in replicas}
    lags = [replication_lag(_json(run_dir / f"status_{m}.json")) for m in ("at_fault", "after")]
    return {
        "seconds": round(span, 1) if rows else None,
        "per_second": len(ok) / span if span > 0 else None,
        "searches_per_second": sum(r["op"] == "search" for r in ok) / span if span > 0 else None,
        "searches": len(searches),
        "writes": len(writes),
        "gets": len(gets),
        "errors": len(rows) - len(ok),
        "partial": sum(r["partial"] is True for r in searches),
        "search": _latency(r["latency_ms"] for r in searches),
        "write": _latency(r["latency_ms"] for r in writes),
        "get": _latency(r["latency_ms"] for r in gets),
        "by_gateway": {n: _latency(v) for n, v in sorted(by_gateway.items())},
        "shards": len(shards) or None,
        "replication_factor": len(replicas) // len(shards) if shards else None,
        "max_lag": max((lag for lag in lags if lag is not None), default=None),
        "failover_s": (run.get("failover") or {}).get("max_failover_s"),
        "ready_s": (run.get("ready_after_recovery") or {}).get("seconds"),
        "recall": run.get("recall_at_k"),
    }


def _runner_table(run_dir: Path, run: Mapping[str, Any]) -> list[str]:
    n = numbers(run_dir, run)
    share = 100 * n["partial"] / n["searches"] if n["searches"] else None
    deadline, check = run.get("deadline_check") or {}, run.get("history_check") or {}
    lost = (run.get("durability_check") or {}).get("lost")
    rejected = ((run.get("raft_events") or {}).get("events") or {}).get("raft.append_rejected")

    def three(stats: Mapping[str, float | None]) -> str:
        return " / ".join(num(stats[p]) for p in ("p50", "p95", "p99")) + " ms"

    return [
        "| Medida | Valor |",
        "|---|---|",
        f"| Operaciones con éxito por segundo | {num(n['per_second'])} "
        f"({num(n['searches_per_second'])} búsquedas/s) durante {num(n['seconds'])} s |",
        f"| Búsquedas / escrituras / errores | {n['searches']} / {n['writes']} / {n['errors']} |",
        f"| Parciales | {n['partial']} ({num(share, 2)} %) |",
        f"| Recall@{run.get('k')} | {num(n['recall'], 3)} |",
        f"| Búsqueda, p50 / p95 / p99 | {three(n['search'])} |",
        *(
            f"| Búsqueda por el gateway de {node}, p50 / p95 / p99 | {three(stats)} |"
            for node, stats in n["by_gateway"].items()
        ),
        f"| Escritura, p50 / p95 / p99 | {three(n['write'])} |",
        *(_bulk_rows(run["load"]) if (run.get("load") or {}).get("batches") else []),
        *(
            [
                f"| Lecturas por id | {n['gets']} |",
                f"| Lectura por id, p50 / p95 / p99 | {three(n['get'])} |",
            ]
            if n["gets"]
            else []
        ),
        *(
            [f"| Escrituras en conflicto (mismo id, a la vez) | {run['write_conflicts']} |"]
            if run.get("write_conflicts") is not None
            else []
        ),
        f"| Búsquedas fuera de plazo (G8) | {num(deadline.get('violations'))} |",
        f"| Retraso de replicación, el mayor visto | {num(n['max_lag'])} entradas |",
        f"| Failover, el shard más lento (s) | {num(n['failover_s'], 2)} |",
        f"| Réplicas listas tras recuperar (s) | {num(n['ready_s'], 2)} |",
        f"| Elecciones | {num(run.get('elections_from_status'))} |",
        f"| `AppendEntries` rechazados | {num(rejected)} |",
        f"| Violaciones del checker / escrituras perdidas | {num(check.get('total_violations'))} / "
        f"{num(lost)} |",
    ]


def _bulk_rows(load: Mapping[str, Any]) -> list[str]:
    """The bulk load as the workload (W6, P6)."""
    why = ", ".join(f"{n} `{code}`" for code, n in sorted(load["item_errors"].items()))
    return [
        f"| Carga masiva | {load['loaded']} vectores en {num(load['seconds'])} s "
        f"({num(load['vectors_per_second'], 0)} por segundo); cada escritura de esta tabla es un "
        "lote |",
        f"| Lotes enviados / confirmados solo en parte | {load['batches']} / "
        f"{load['split_batches']} |",
        f"| Elementos sin confirmar, enviados otra vez | {load['retried_items']}"
        + (f" ({why}) |" if why else " |"),
    ]


def _read_back_table(back: Mapping[str, Any]) -> list[str]:
    """How often a client did not see its own write, per level and delay (F11)."""

    def of(part: int | None, whole: int) -> str:
        share = f" ({num(100 * part / whole)} %)" if part is not None and whole else ""
        return num(part) + share

    return [
        "| Nivel | Retraso (ms) | Espera real, mediana (ms) | Lecturas | No ven su escritura | "
        "Redirigidas al líder | Sin respuesta |",
        "|---|---|---|---|---|---|---|",
        *(
            f"| `{c['level']}` | {c['delay_ms']} | {num(c['waited_ms'])} | {c['reads']} | "
            f"{of(c['missed'], c['reads'])} | {of(c['redirected'], c['reads'])} | {c['failed']} |"
            for c in back["cells"]
        ),
    ]


def _duplicates_table(twice: Mapping[str, Any]) -> list[str]:
    """What became of the two copies of each write (F9)."""
    return [
        "| Escrituras entregadas dos veces | Número |",
        "|---|---|",
        f"| Total | {twice['writes']} |",
        f"| Confirmadas las dos copias / solo una | {twice['both_confirmed']} / "
        f"{twice['one_confirmed']} |",
        f"| Con la misma respuesta (token y `created`) | {twice['same_answer']} |",
        f"| Las dos copias en vuelo a la vez, por gateways distintos | {twice['overlapped']} |",
        "| La segunda copia salió con una versión más nueva ya confirmada | "
        f"{twice['after_newer']} |",
        f"| Duplicado contestado con el resultado guardado | {num(twice['from_table'])} |",
        f"| ... por un líder distinto del que confirmó | {num(twice['by_new_leader'])} |",
        *_positions(twice),
    ]


def _intruders_table(found: Mapping[str, Any]) -> list[str]:
    """What the requests without permission got (F20)."""

    def spread(name: str) -> str:
        value = found[name] or {"p50": None, "p99": None, "max": None}
        return " / ".join(num(value[key]) for key in ("p50", "p99", "max"))

    status = ", ".join(f"{n} con {code}" for code, n in found["by_status"].items())
    return [
        "| Peticiones sin permiso | Valor |",
        "|---|---|",
        f"| Enviadas / sin respuesta (gateway caído) | {found['attempts']} / "
        f"{found['no_answer']} |",
        f"| Respondidas | {found['answered']} ({status}) |",
        f"| Con otra respuesta que el rechazo del contrato | {found['wrong']} |",
        f"| Respondidas durante el fallo / por cuántos gateways | {found['in_fault']} / "
        f"{found['in_fault_gateways']} |",
        f"| Tiempo del rechazo, p50 / p99 / máximo (ms) | {spread('ms')} |",
        f"| ... durante el fallo | {spread('in_fault_ms')} |",
        f"| ... con un cuerpo de 8 MB sin clave | {spread('large_ms')} |",
        f"| Documentos ajenos cambiados / creados | {len(found['changed'])} / "
        f"{len(found['created'])} |",
        "| Líneas de los logs con una de estas peticiones / con una clave en claro | "
        f"{num(found['past_the_gateway'])} / {num(found['keys_in_logs'])} |",
        *_positions(found),
    ]


def _replays_table(found: Mapping[str, Any]) -> list[str]:
    """What the repetition of the captured writes got (F21)."""
    kinds = ", ".join(f"{n} `{kind}`" for kind, n in found["by_kind"].items())
    expected = {
        "identical": "Los mismos bytes: el resultado guardado",
        "altered": "Otro contenido con su `request_id`: 409",
        "read-only key": "Los mismos bytes con una clave que solo lee: 403",
        "no key": "Los mismos bytes sin clave: 401",
    }
    return [
        f"Escrituras capturadas: {found['captured']} ({kinds}). Documentos que su dueño no pudo "
        f"terminar, y no se atacan: {found['abandoned']}.",
        "",
        "| Repetición: lo esperado | Lo recibió | Otra respuesta | Sin respuesta |",
        "|---|---|---|---|",
        *(
            f"| {text} | {found['attacks'][name]['good']} | {found['attacks'][name]['wrong']} | "
            f"{found['attacks'][name]['unanswered']} |"
            for name, text in expected.items()
        ),
        "",
        "| Después de las repeticiones | Número |",
        "|---|---|",
        f"| Documentos que no están como los dejó su dueño | {found['changed']} |",
        f"| Copias idénticas contestadas con la tabla | {num(found['from_table'])} |",
        f"| ... por un líder distinto del que confirmó | {num(found['by_new_leader'])} |",
        *_positions(found),
    ]


def _answers_table(judged: Mapping[str, Any]) -> list[str]:
    lines = [
        f"Búsquedas comparadas una a una con su respuesta exacta: {judged['judged']}; mal "
        f"contestadas: **{judged['wrong']}**.",
    ]
    if len(judged["by_coverage"]) > 1:
        lines += [
            "",
            "| Cobertura | Búsquedas | Vectores al alcance | Recall medio | Peor recall "
            "| No perdieron nada |",
            "|---:|---:|---:|---:|---:|---:|",
            *(
                f"| {num(c['coverage'], 3)} | {c['searches']} | {num(c['vectors'], 3)} | "
                f"{num(c['recall'], 4)} | {num(c['min'], 1)} | {num(100 * c['intact'])} % |"
                for c in judged["by_coverage"]
            ),
        ]
    if judged["before_ms"] is not None:
        lines += ["", f"Mediana antes de pedir el fallo: {num(judged['before_ms'])} ms."]
    inside = judged["in_fault"] or {}
    if (inside.get("strict") or {}).get("searches"):
        lines += [
            "",
            "| Durante el fallo | Búsquedas | Completas | Parciales | Rechazadas (503) | Otros "
            "| Shards que faltaron | Rechazo o parcial, p50 / p99 (ms) |",
            "|---|---:|---:|---:|---:|---:|---|---|",
        ]
        for key, name in {"tolerant": "Acepta una parte", "strict": "Todo o nada"}.items():
            n = inside[key]
            took = n["ms"].get("partial" if key == "tolerant" else "refused") or {}
            lines.append(
                f"| {name} | {n['searches']} | {n['complete']} | {n['partial']} | {n['refused']} | "
                f"{n['other']} | {', '.join(f's{x}' for x in n['missing']) or NONE} | "
                f"{num(took.get('p50'))} / {num(took.get('p99'))} |"
            )
    return lines


def _service_table(served: Mapping[str, Any]) -> list[str]:
    return [
        "Qué siguió sirviendo cada shard con el fallo activo:",
        "",
        "| Shard | Escrituras confirmadas / no | Mayor hueco (s) | `eventual` | `read_your_writes` "
        "| `strong` | Lecturas no servidas |",
        "|---|---:|---:|---:|---:|---:|---:|",
        *(
            f"| {name} | {n['writes']} / {n['writes_failed']} | {num(n['gap_s'], 2)} | "
            f"{n['reads']['eventual']} | {n['reads']['read_your_writes']} | {n['reads']['strong']} "
            f"| {sum(n['reads_failed'].values())} |"
            for name, n in served.items()
        ),
    ]


def _positions(found: Mapping[str, Any]) -> list[str]:
    return [
        "| Posiciones del log que ninguna escritura confirmada explica | "
        f"{num(found['extra_positions'])} |",
        "| Líderes nuevos (un no-op cada uno) / escrituras que nadie vio confirmadas | "
        f"{num(found['new_leaders'])} / {found['unanswered']} |",
    ]


def _stale_leader_table(stale: Mapping[str, Any]) -> list[str]:
    """What it cost that a gateway still believed in the old leader (F10)."""

    def spread(name: str) -> str:
        value = stale[name] or {"p50": None, "max": None}
        return f"{num(value['p50'])} / {num(value['max'])}"

    where = ", ".join(f"{node}: {n}" for node, n in stale["by_gateway"].items())
    return [
        "| Gateways con el líder viejo | Valor |",
        "|---|---|",
        "| Escrituras que la réplica rechazó y el gateway reenvió al líder que le nombró | "
        f"{stale['redirected_writes']}{f' ({where})' if where else ''} |",
        f"| ... confirmadas por ese gateway / por otro | {stale['confirmed']} / "
        f"{stale['elsewhere']} |",
        "| ... enviadas cuando su gateway ya conocía al líder nuevo | "
        f"{stale['sent_after_learning']} |",
        f"| Del reenvío a la respuesta, mediana / máximo (ms) | {spread('answer_ms')} |",
        f"| Lecturas `strong` reenviadas | {stale['redirected_reads']} |",
        "| Veces que un gateway corrigió su líder / por un rechazo y no por el sondeo | "
        f"{stale['corrections']} / {stale['by_refusal']} |",
        "| De la elección a que el gateway lo sabe, mediana / máximo (ms) | "
        f"{spread('wrong_ms')} |",
    ]


def _restart_table(run: Mapping[str, Any]) -> list[str]:
    replicas = run.get("replicas") or {}
    restarted, early = replicas.get("replicas_restarted"), replicas.get("ready_too_early")
    return [
        "| Medida | Valor |",
        "|---|---|",
        f"| Rondas | {len(run.get('rounds') or [])} |",
        f"| Respuestas | {sum(r.get('answers', 0) for r in run.get('rounds') or [])} |",
        f"| Respuestas incompletas sin marcar | {num(run.get('unmarked_incomplete'))} |",
        f"| Réplicas reiniciadas / listas antes de tiempo | {num(restarted)} / {num(early)} |",
    ]


# ───────────────────────────── the record ─────────────────────────────


def _bullets(items: Iterable[str]) -> str:
    return "\n".join(f"- {item}" for item in items)


def _configuration(s: Scenario, run_dir: Path, run: Mapping[str, Any]) -> str:
    campaign = run.get("campaign") or {}
    replicas = (_json(run_dir / "status_before.json").get("body") or {}).get("replicas") or []
    shards = len({r["shard"] for r in replicas})
    changes = ", ".join(f"`{k}` = {v}" for k, v in s.config.items())
    items = [
        f"Código: `{run.get('git_commit')}`.",
        f"Datos: {run.get('vectors')} vectores"
        + (f" de {run['dim']} dimensiones, semilla {run.get('seed')}." if "dim" in run else "."),
    ]
    if shards:
        items.append(f"Clúster: 5 nodos, S = {shards}, RF = {len(replicas) // shards}.")
    if "clients" in run:
        timeout = f"{run.get('client_timeout_s', 10.0):g}".replace(".", ",")
        items.append(
            f"Carga: {run['clients']} clientes, k = {run.get('k')}, "
            f"{run.get('max_retries')} reintentos del SDK y {timeout} s de plazo por intento."
        )
    if run.get("write_percent") is not None:
        items.append(
            f"Mezcla: {run.get('queries')} búsquedas y {run.get('writes')} escrituras "
            f"({run['write_percent']} %)."
        )
    if run.get("hot_shard") is not None:
        items.append(f"Shard caliente: todas las escrituras de la carga van a s{run['hot_shard']}.")
    if run.get("read_after_ms") is not None:
        delays = ", ".join(map(str, run["read_after_ms"]))
        items.append(
            f"Escribir un id y leerlo después: {run.get('queries')} veces por nivel y retraso "
            f"({delays} ms). Cada cliente tiene un shard para él solo."
        )
    if run.get("intruders"):
        items.append("A la vez, un intruso por gateway envía sin parar peticiones sin permiso.")
    if run.get("scenario") == "replay":
        items.append(
            f"Escrituras capturadas: {run.get('queries')} documentos, y la repetición "
            f"{run['resend_after_ms']} ms después de su última escritura."
        )
    elif run.get("resend_after_ms") is not None:
        items.append(
            f"Entrega duplicada: {run.get('writes')} escrituras, cada una enviada dos veces con el "
            f"mismo `request_id` por dos gateways, la segunda {run['resend_after_ms']} ms después."
        )
    if run.get("strict_half"):
        items.append("Una de cada dos búsquedas pide todo o nada (`allow_partial=false`).")
    if run.get("filter"):
        items.append(
            f"Filtro de las búsquedas: `{json.dumps(run['filter'])}`; lo cumplen "
            f"{run.get('filter_passes')} vectores."
        )
    items += [
        "`config.native.yaml`: "
        + (f"la desplegada con {changes}." if changes else "la desplegada, sin cambios."),
        f"Imagen: `{campaign.get('dockerfile')}`.",
    ]
    return _bullets(items)


def _trigger(s: Scenario, run: Mapping[str, Any]) -> str:
    campaign = run.get("campaign") or {}
    items = [
        f"Orden: `make exp-native SCENARIO={s.name}`, que ejecuta "
        f"`{' '.join(campaign.get('command') or [])}` sobre un clúster nuevo y vacío.",
        f"Empezó el {run.get('started_at')} y terminó el {run.get('finished_at')}.",
    ]
    if s.faults:
        applied = run.get("faults_applied") or []
        windows = run.get("fault_windows") or {}
        items += [
            "Fallos pedidos: " + ", ".join(f"`{f}`" for f in s.faults) + ".",
            "Aplicados como: "
            + (", ".join(f"`{f}`" for f in applied) or NONE)
            + f", a los {num(windows.get('fault_applied_s'), 2)} s de carga; recuperados a los "
            f"{num(windows.get('fault_recovered_s'), 2)} s.",
        ]
    else:
        items.append("Sin fallos inyectados.")
    if int(campaign.get("clusters_tried") or 1) > 1:
        items.append(
            f"Se levantaron {campaign['clusters_tried']} clústeres hasta tener uno con los nodos "
            "sin liderazgo que piden los fallos."
        )
    return _bullets(items)


def _evidence(s: Scenario, run_dir: Path, run: Mapping[str, Any]) -> str:
    host, campaign = run.get("host") or {}, run.get("campaign") or {}
    early = run.get("ready_too_early") or {}
    restart = "rounds" in run
    table = _restart_table(run) if restart else _runner_table(run_dir, run)
    items = ["Ficheros, en esta carpeta: `run.json`, `report.md`, historias del SDK y logs."]
    if restart:
        items = ["Ficheros, en esta carpeta: `run.json` y los logs."]
    elif early:
        items.append(
            f"Réplicas reiniciadas: {early.get('replicas_restarted')}; listas antes de aplicar su "
            f"propio log: {early.get('ready_too_early')}."
        )
    reads = run.get("reads_in_fault")
    if reads:
        answered = {level: n["answered"] for level, n in (reads.get("all") or {}).items()}
        items.append(
            "Lecturas respondidas durante el fallo: "
            + ", ".join(f"{n} `{level}`" for level, n in answered.items())
            + f"; todos los niveles donde importa: {'sí' if reads.get('checked') else 'NO'}."
        )
    rate, warned = host.get("acpi_interrupts_per_s"), host.get("kernel_warnings")
    if rate is None and warned is None:
        items.append("Anfitrión: esta máquina no informa de interrupciones ACPI ni del kernel.")
    else:
        items.append(
            f"Anfitrión: {num(rate, 2)} interrupciones ACPI por segundo; avisos del kernel: "
            f"{num(warned)}."
        )
    for key, title in (("broken", "**Garantía incumplida**"), ("review", "**Revisar**")):
        items += [f"{title}: {text}" for text in campaign.get(key) or []]
    if run.get("answers"):
        table += ["", *_answers_table(run["answers"])]
    if run.get("service_in_fault") and "P2" in s.course:
        table += ["", *_service_table(run["service_in_fault"])]
    if run.get("read_back"):
        table += ["", *_read_back_table(run["read_back"])]
    if run.get("duplicates"):
        table += ["", *_duplicates_table(run["duplicates"])]
    if run.get("replays"):
        table += ["", *_replays_table(run["replays"])]
    if run.get("intruders"):
        table += ["", *_intruders_table(run["intruders"])]
    stale = run.get("stale_leader")
    if stale and (stale["corrections"] or stale["redirected_writes"]):
        table += ["", *_stale_leader_table(stale)]
    return _bullets(items) + "\n\n" + "\n".join(table)


def render(s: Scenario, run_dir: Path, run: Mapping[str, Any]) -> str:
    fixed = (run.get("campaign") or {}).get("prediction") or {}
    when = (
        f"Fijada en el commit `{str(fixed['commit'])[:10]}` ({fixed['date']}), antes de ejecutar."
        if fixed
        else "**Ensayo: la predicción no estaba commiteada. No vale como evidencia.**"
    )
    t = s.texts
    bodies = (
        f"{t['title']} ({', '.join(s.course)}; línea {t['line']}).",
        t["workload"],
        t["claim"],
        f"{t['prediction']}\n\n**Se refuta si** {t['refuted_if']}\n\n"
        f"Escrita por {t['author']}. {when}",
        _configuration(s, run_dir, run),
        _trigger(s, run),
        _evidence(s, run_dir, run),
        PENDING,
        PENDING,
        PENDING,
    )
    out = [
        f"# {s.name}: registro del experimento",
        "",
        "> Los campos 1–7 los escribe `make exp-native` con el catálogo y la ejecución. Los campos",
        "> 8–10 se escriben a mano al revisar la evidencia.",
    ]
    for number, (title, body) in enumerate(zip(FIELDS, bodies, strict=True), start=1):
        out += ["", f"## {number}. {title}", "", body]
    return "\n".join(out) + "\n"


def pending_fields(text: str) -> list[str]:
    """The fields of a record that are missing, empty or still pending."""
    marks = list(HEADING.finditer(text))
    ends = [mark.start() for mark in marks[1:]] + [len(text)]
    bodies = {m.group(2): text[m.end() : end].strip() for m, end in zip(marks, ends, strict=False)}
    return [
        title
        for title in FIELDS
        if not bodies.get(title) or bodies[title].lower().startswith("pendiente")
    ]


def unfinished_records(results: Path) -> dict[str, list[str]]:
    """Records with evidence beside them and fields still to be written, by path."""
    out = {}
    for record in sorted(results.rglob("record.md")):
        if any(p.is_file() and p.name != "record.md" for p in record.parent.rglob("*")):
            pending = pending_fields(record.read_text(encoding="utf-8"))
            if pending:
                out[record.relative_to(results).as_posix()] = pending
    return out
