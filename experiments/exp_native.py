"""One command per scenario of phase 3, and one for all of them (plan phase 3, B2, B3 and B5).

    python -m experiments.exp_native list
    python -m experiments.exp_native run F0-prueba [F1 ...]    # make exp-native SCENARIO=...
    python -m experiments.exp_native campaign [F1 ...]         # make campaign-f3

For every entry of experiments/scenarios_f3.yaml:

1. refuse unless its prediction is committed and the tree is clean, so that git proves that it was
   written before and run.json names the code that was measured;
2. start a fresh cluster with empty volumes (again, up to MAX_CLUSTERS times, if the faults need
   nodes that lead nothing and there are not enough);
3. run the tool of the entry, with its faults and the probes it asks for;
4. add to run.json the host record (experiments/host_record.py), the restarted replicas that were
   ready too early, and the verdict: is this run usable as evidence, did it break a guarantee, is
   there something to look into?
5. archive it to experiments/results/f3/<entry>/ with its record.md.

A run is never repeated by itself. One that is not usable stays in runs/, says why, and a person
decides. One that broke a guarantee IS archived: it is a result. A campaign starts with a warm-up,
goes on after a bad run and archives at the end, because archiving may change tracked files and
the next runs would then record a dirty tree. Evidence already archived is never replaced without
`--replace`. Exit code: 0 only if every run is usable and broke nothing.

`--rehearsal` runs without a committed prediction or a clean tree, to try a scenario: it leaves
everything in runs/ and archives nothing.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from experiments.archive import archive_run
from experiments.catalog_f3 import (
    CatalogError,
    Scenario,
    load_catalog,
    prediction_commit,
    select,
)
from experiments.cluster_restart import ready_too_early
from experiments.coverage import SLOW_HOST_MS
from experiments.faults_native import COMPOSE_FILE, GATEWAYS, nodes_by_leadership, parse_fault
from experiments.host_record import HostWatch
from experiments.native_status import fetch
from experiments.record_f3 import render, unfinished_records
from experiments.rj04_calibration import DEPLOYED, write_variant
from experiments.runner import _git, _git_commit, _utc_now, _write_json
from experiments.runner_native import count_events

ROOT = Path(__file__).resolve().parents[1]
RUNS = ROOT / "runs"
RESULTS = ROOT / "experiments" / "results" / "f3"
MAX_CLUSTERS = 10  # two idle nodes at once: seen in 6 of 20 clusters, so ten fail 3 % of the time
UP_TIMEOUT_S = 1200.0  # the first image build downloads packages
RUN_TIMEOUT_S = 3600.0
WARMUP_ID = "f3-warmup"
COVERAGE_0_GATEWAYS = 4  # a stall of the host blinds (almost) every gateway in the same second
SITE_PACKAGES = Path(".venv/lib/python3.12/site-packages")


class ExpError(RuntimeError):
    """The scenario could not be run."""


def say(text: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {text}", flush=True)


# ───────────────────────────── the cluster ─────────────────────────────


def _sh(command: Sequence[str], env: Mapping[str, str], out: Path, timeout_s: float) -> int:
    """Run a command with its output appended to a file; its exit code."""
    with out.open("ab") as stream:
        stream.write(f"$ {' '.join(command)}\n".encode())
        stream.flush()
        return subprocess.run(
            list(command),
            cwd=ROOT,
            env=dict(env),
            stdout=stream,
            stderr=subprocess.STDOUT,
            timeout=timeout_s,
        ).returncode


def dockerfile() -> str:
    """As the phase 2 scripts: the image that reuses the local Linux .venv, if there is one."""
    default = "Dockerfile.offline" if (ROOT / SITE_PACKAGES).is_dir() else "Dockerfile"
    return os.getenv("DVS_DOCKERFILE") or f"deploy/native/{default}"


def environment(run_id: str) -> dict[str, str]:
    paths = [str(ROOT / "src"), str(ROOT), *filter(None, [os.getenv("PYTHONPATH")])]
    return {
        **os.environ,
        "DVS_RUN_ID": run_id,
        "DVS_STORAGE_IMPL": "real",
        "DVS_DOCKERFILE": dockerfile(),
        "PYTHONPATH": os.pathsep.join(paths),  # the clients and tools of this checkout
        "PYTHONIOENCODING": "utf-8",
    }


class Cluster:
    """The Compose project dvs-f2 with the configuration of one entry."""

    def __init__(self, run_id: str, config: Mapping[str, Any], log: Path) -> None:
        self.env, self.log = environment(run_id), log
        self.compose = ["docker", "compose", "-f", str(COMPOSE_FILE)]
        self.config = DEPLOYED
        if config:
            sets = [f"{key}={json.dumps(value)}" for key, value in config.items()]
            paths = write_variant(RUNS / f"{run_id}.config", sets)
            self.config = paths["config"]
            self.compose += ["-f", str(paths["compose"])]

    def down(self) -> None:
        _sh([*self.compose, "down", "--remove-orphans", "-v"], self.env, self.log, 300.0)

    def up(self) -> None:
        """Empty volumes, then up and ready (what `make down-native` and `make up-native` do)."""
        self.down()
        up = [*self.compose, "up", "--build", "--detach", "--wait", "--wait-timeout", "300"]
        check = ["exec", "-T", "n1", "python", "/workspace/deploy/native/check_cluster.py"]
        for command in (up, [*self.compose, *check]):
            if _sh(command, self.env, self.log, UP_TIMEOUT_S) != 0:
                raise ExpError(f"the cluster did not start: see {self.log}")


def idle_nodes() -> int:
    status = fetch(list(GATEWAYS.values()), "dev-admin")
    return sum(1 for _, led in nodes_by_leadership(status["replicas"]) if led == 0)


def fresh_cluster(s: Scenario, cluster: Cluster, run_dir: Path) -> int:
    """A cluster with the idle nodes that the faults need; how many it took."""
    for tried in range(1, MAX_CLUSTERS + 1):
        shutil.rmtree(run_dir, ignore_errors=True)  # the logs of a discarded cluster
        run_dir.mkdir(parents=True)
        cluster.up()
        if not s.idle_nodes:
            return tried
        idle = idle_nodes()
        if idle >= s.idle_nodes:
            return tried
        say(f"{s.name}: {idle} nodes lead nothing and it needs {s.idle_nodes}; another cluster")
    raise ExpError(f"no cluster with {s.idle_nodes} idle nodes after {MAX_CLUSTERS}")


# ───────────────────────────── the verdict ─────────────────────────────


def _jsonl(paths: Iterable[Path]) -> list[dict[str, Any]]:
    return [
        json.loads(line)
        for path in paths
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines()
        if line.strip()
    ]


def blind_moments(
    histories: Iterable[Mapping[str, Any]], start: float | None, end: float | None
) -> int:
    """Seconds, away from the fault, with coverage-0 searches through almost every gateway: the
    signature of a frozen host. Around the fault they are a result, not a suspicion."""
    seen: dict[int, set[str]] = {}
    for h in histories:
        coverage = (h.get("result_summary") or {}).get("coverage")
        if h.get("op") != "search" or coverage != 0.0:
            continue
        t = float(h["t_inv_mono"])
        if start is not None and start - 1.0 <= t <= (end if end is not None else t) + 2.0:
            continue
        seen.setdefault(int(t), set()).add(str(h.get("gateway")))
    return sum(len(gateways) >= COVERAGE_0_GATEWAYS for gateways in seen.values())


def _security_broken(run: Mapping[str, Any]) -> list[str]:
    """What an attack got that it should not have (F20, F21)."""
    f20, f21 = run.get("intruders") or {}, run.get("replays") or {}
    wrong = {name: n["wrong"] for name, n in (f21.get("attacks") or {}).items() if n["wrong"]}
    found = {
        "peticiones sin permiso no recibieron el rechazo del contrato": f20.get("wrong"),
        "documentos cambiados por quien no tenía permiso": len(f20.get("changed") or []),
        "documentos creados por quien no tenía permiso": len(f20.get("created") or []),
        "líneas de los logs con una petición que debió parar en el gateway": f20.get(
            "past_the_gateway"
        ),
        "líneas de los logs con una clave en claro": f20.get("keys_in_logs"),
        f"repeticiones recibieron otra respuesta que la esperada ({wrong})": sum(wrong.values()),
        "documentos cambiados por la repetición de una escritura": f21.get("changed"),
    }
    return [f"{n} {text}" for text, n in found.items() if n]


def _security_unusable(s: Scenario, run: Mapping[str, Any]) -> list[str]:
    out = []
    f20, f21 = run.get("intruders"), run.get("replays")
    if "F20" in s.course and not f20:
        out.append("nadie sin permiso lo intentó: no prueba F20")
    if "F21" in s.course and not (f21 and f21["captured"]):
        out.append("nadie repitió una escritura capturada: no prueba F21")
    if f20:
        if f20["never_answered"]:
            out.append(f"{len(f20['never_answered'])} casos sin respuesta de algún gateway")
        if f20["unread"]:
            out.append(f"{len(f20['unread'])} documentos atacados que no se pudieron releer")
        if f20["past_the_gateway"] is None:
            out.append("sin logs: no se sabe si alguna petición pasó del gateway")
        if s.faults and not f20["in_fault"]:
            out.append("ningún intento sin permiso tuvo respuesta durante el fallo")
    if f21:
        silent = [name for name, n in f21["attacks"].items() if not n["good"] + n["wrong"]]
        if silent:
            out.append(f"sin respuesta a las repeticiones de tipo {', '.join(silent)}")
        if f21["unread"]:
            out.append(f"{f21['unread']} documentos atacados que no se pudieron releer")
        if s.faults and not f21["by_new_leader"]:
            out.append("ninguna repetición llegó a un líder distinto del que confirmó")
    return out


def _shards_out(s: Scenario) -> set[int]:
    """The shards that the faults take away whole: every operation, on every node."""
    out: set[int] = set()
    for fault in map(parse_fault, s.faults):
        if fault.kind == "native-delay" and fault.target == "all" and not fault.param("ops"):
            out |= {int(n) for n in (fault.param("shards") or "").split("+") if n}
    return out


def _isolation(s: Scenario, run: Mapping[str, Any]) -> dict[str, list[str]]:
    """With some shards out, those serve nothing and the others go on as before (P2)."""
    out, served = _shards_out(s), run.get("service_in_fault") or {}
    if not out or not served:
        return {"unusable": [], "broken": [], "review": []}
    unusable, broken, review = [], [], []
    alive, stopped = [], []
    for name, n in served.items():
        if int(name[1:]) in out:
            if n["writes"] or any(n["reads"].values()):
                alive.append(name)
        elif not n["writes"] or (s.probes_reads and not all(n["reads"].values())):
            stopped.append(name)
    if alive:
        unusable.append(f"{', '.join(alive)} siguió sirviendo: el fallo no lo dejó fuera")
    if stopped:
        slow = ((run.get("answers") or {}).get("before_ms") or 0) >= SLOW_HOST_MS
        (review if slow else broken).append(
            f"{', '.join(stopped)} dejó de servir sin tener ningún fallo"
        )
    back = (run.get("failover") or {}).get("per_shard") or {}
    never = [f"s{n}" for n in sorted(out) if (back.get(f"s{n}") or {}).get("failover_s", 0) is None]
    if never and "P2" in s.course:
        review.append(
            f"{', '.join(never)} no volvió a confirmar antes de que acabara la carga: no se sabe "
            "cuánto tarda en volver"
        )
    kinds = ((run.get("answers") or {}).get("in_fault") or {}).values()
    also = sorted({shard for kind in kinds for shard in kind["missing"]} - out)
    if also:
        names = ", ".join(f"s{shard}" for shard in also)
        review.append(f"a alguna búsqueda le faltó también {names}, que no tenía ningún fallo")
    complete = sum(kind["complete"] for kind in kinds)
    if complete:
        review.append(
            f"{complete} búsquedas dicen estar completas con un shard fuera: o el fallo no estaba "
            "puesto o la etiqueta es falsa"
        )
    return {"unusable": unusable, "broken": broken, "review": review}


def _coverage_verdict(s: Scenario, run: Mapping[str, Any]) -> dict[str, list[str]]:
    """The searches against the exact answer (G8, G9, P2, P3), and what was served without a
    majority."""
    unusable, broken, review = _isolation(s, run).values()
    judged = run.get("answers") or {}
    why = dict(judged.get("why") or {})
    if why.get("results") and run.get("settled_s") is None:
        review.append(
            f"{why.pop('results')} búsquedas sin el resultado exacto, pero la carga empezó antes "
            "de que todas las réplicas tuvieran los datos: pudo ser una réplica atrasada"
        )
    if why:
        broken.append(f"{sum(why.values())} búsquedas mal contestadas ({why})")
    if judged.get("unnamed"):
        review.append(f"{judged['unnamed']} búsquedas rechazadas sin decir qué shards faltan")
    served = run.get("service_in_fault") or {}
    if (run.get("reads_in_fault") or {}).get("majority") is False:
        writes = sum(n["writes"] for n in served.values())
        strong = sum(n["reads"]["strong"] for n in served.values())
        if writes or strong:
            broken.append(f"sin mayoría se confirmaron {writes} escrituras y {strong} `strong`")
    if {"P2", "P3"} & set(s.course):
        inside = judged.get("in_fault") or {}
        tolerant, strict = inside.get("tolerant") or {}, inside.get("strict") or {}
        if not tolerant.get("searches"):
            unusable.append("ninguna búsqueda empezó y terminó durante el fallo")
        elif _shards_out(s) and not tolerant["partial"]:
            unusable.append("ninguna búsqueda se quedó sin un shard durante el fallo")
        silent = (tolerant.get("refused") or 0) + (tolerant.get("other") or 0)
        if silent:
            review.append(f"{silent} búsquedas que aceptan una parte se quedaron sin respuesta")
        if (judged.get("before_ms") or 0) >= SLOW_HOST_MS:
            review.append(
                f"las búsquedas ya tardaban {judged['before_ms']:.0f} ms de mediana antes del "
                "fallo: si falta un shard sano, puede ser por la máquina"
            )
        if "P2" in s.course and not strict.get("searches"):
            unusable.append("ninguna búsqueda de todo o nada durante el fallo: no prueba P2")
    return {"unusable": unusable, "broken": broken, "review": review}


def verdict(s: Scenario, run_dir: Path, run: Mapping[str, Any]) -> dict[str, list[str]]:
    """`unusable`: proves nothing. `broken`: a guarantee failed. `review`: look at the host."""
    unusable: list[str] = []
    broken: list[str] = []
    review: list[str] = []
    if run.get("status") != "completed":
        error = run.get("error") or {}
        unusable.append(f"no terminó: {error.get('message') or run.get('status')}")
    early = run.get("ready_too_early") or run.get("replicas") or {}
    if early.get("ready_too_early"):
        broken.append(f"{early['ready_too_early']} réplicas se dieron por listas antes de tiempo")
    if s.tool != "runner_native":
        if run.get("unmarked_incomplete"):
            broken.append(f"{run['unmarked_incomplete']} respuestas incompletas sin marcar")
        return {"unusable": unusable, "broken": broken, "review": review}

    check = run.get("history_check")
    if not check:
        unusable.append("el checker de historias no revisó la ejecución")
    else:
        if check.get("total_violations"):
            broken.append(f"{check['total_violations']} violaciones del checker")
        if check.get("invalid"):
            unusable.append(f"{check['invalid']} registros de historia que el checker no entiende")
    durability = run.get("durability_check") or {}
    if durability.get("lost"):
        broken.append(f"{durability['lost']} escrituras confirmadas perdidas")
    if (run.get("e3_check") or {}).get("ok") is False:
        broken.append("lecturas que mezclan vector y metadatos de versiones distintas (E3)")
    if "F12" in s.course and not run.get("write_conflicts"):
        unusable.append("ninguna escritura coincidió con otra del mismo id: no prueba F12")
    stale = run.get("stale_leader") or {}
    if "F10" in s.course and not stale.get("redirected_writes"):
        unusable.append(
            "ninguna escritura fue a un líder viejo: no prueba F10 (¿revivió tras la elección?)"
        )
    if stale.get("sent_after_learning"):
        review.append(
            f"{stale['sent_after_learning']} escrituras fueron al líder viejo cuando su gateway ya "
            "conocía al nuevo"
        )
    back = run.get("read_back")
    if back:
        blind = sum(c["missed"] for c in back["cells"] if c["level"] != "eventual")
        if blind:
            broken.append(f"{blind} lecturas con token o `strong` no vieron su propia escritura")
        if any(not c["reads"] for c in back["cells"]):
            unusable.append("algún nivel se quedó sin lecturas con algún retraso")
        if back["unexplained_redirects"] is None:
            review.append("sin logs de los gateways: no se sabe cuántas lecturas se redirigieron")
        elif back["unexplained_redirects"]:
            n = back["unexplained_redirects"]
            review.append(f"{n} redirecciones al líder que ninguna lectura de la carga explica")
    twice = run.get("duplicates")
    if twice:
        other = twice["both_confirmed"] - twice["same_answer"]
        if other:
            broken.append(f"{other} escrituras respondieron cosas distintas a sus dos copias")
        if run.get("resend_after_ms") == 0 and not twice["overlapped"]:
            unusable.append("ninguna escritura tuvo sus dos copias en vuelo a la vez")
        if run.get("resend_after_ms") and s.faults and not twice["by_new_leader"]:
            unusable.append("ningún duplicado llegó a un líder distinto del que confirmó")
        explained = (twice["new_leaders"] or 0) + twice["unanswered"]
        if twice["extra_positions"] is None:
            review.append("sin estado de los shards: no se sabe si un duplicado entró en el log")
        elif twice["extra_positions"] > explained:
            review.append(
                f"{twice['extra_positions'] - explained} posiciones del log sin explicar: un "
                "duplicado pudo entrar en él, aunque solo se aplique una vez"
            )
    searches = _coverage_verdict(s, run)
    unusable += searches["unusable"]
    broken += searches["broken"] + _security_broken(run)
    review += searches["review"]
    unusable += _security_unusable(s, run)
    for name in ("replays", "intruders"):
        found = run.get(name)
        if found and found["extra_positions"] is None:
            review.append("sin estado de los shards: no se sabe si algún ataque entró en el log")
        elif found and found["extra_positions"] > (found["new_leaders"] or 0) + found["unanswered"]:
            review.append(
                f"{found['extra_positions']} posiciones del log sin una escritura confirmada, más "
                "que los líderes nuevos y las escrituras sin respuesta: un ataque pudo entrar en él"
            )
    if (run.get("deadline_check") or {}).get("ok") is False:
        late = run["deadline_check"].get("violations")
        review.append(f"{late} búsquedas fuera de plazo (G8): mirar si se cumplía su condición")

    journal = _jsonl([p for p in [run_dir / "faults.jsonl"] if p.exists()])
    # from the request on, not once in place: a delay on the five nodes is put on one after another,
    # and what happens meanwhile is not the fault of the host
    injected = [e for e in journal if e.get("event") in {"fault_requested", "fault_applied"}]
    recovered = [e for e in journal if e.get("event") == "fault_recovered"]
    if s.faults:
        if run.get("fault_status") != "recovered":
            unusable.append(f"el fallo no se aplicó y recuperó: {run.get('fault_status')}")
        if not s.probes_reads:
            review.append("sin sonda de lecturas: el checker no juzgó RYW durante el fallo")
        elif not (run.get("reads_in_fault") or {}).get("checked"):
            unusable.append("algún nivel de lectura se quedó sin respuestas durante el fallo")
    histories = _jsonl((run_dir / "client").glob("history-*.jsonl"))
    if run.get("started_at") and (run_dir / "logs").is_dir():
        until = (injected[0].get("ts") if injected else run.get("finished_at")) or run["started_at"]
        operating = min(
            (
                str(h["t_inv_wall"])
                for h in histories
                if h.get("t_inv_wall") and not str(h.get("client_id")).endswith("-loader")
            ),
            default=until,
        )
        phases = {
            "durante la carga inicial de datos": (run["started_at"], operating),
            "durante las operaciones, " + ("antes del fallo" if injected else "sin ningún fallo"): (
                operating,
                until,
            ),
        }
        for when, (low, high) in phases.items():
            events = count_events(run_dir / "logs", low, high)["events"]
            if events.get("raft.election_started"):
                n = events["raft.election_started"]
                review.append(f"{n} elecciones {when}: mirar el anfitrión")
    start = min((e["mono"] for e in injected), default=None)
    end = max((e["mono"] for e in recovered), default=None)
    blind = blind_moments(histories, start, end)
    if blind:
        review.append(
            f"{blind} segundos con cobertura 0 por casi todos los gateways a la vez, lejos del "
            "fallo: mirar el anfitrión"
        )
    return {"unusable": unusable, "broken": broken, "review": review}


# ───────────────────────────── one run ─────────────────────────────


def _probe_minority(s: Scenario, run_dir: Path, env: Mapping[str, str], done: Any) -> None:
    """Reads through the gateways of the minority while the partition holds, one at a time each."""
    journal = run_dir / "faults.jsonl"
    while not (journal.exists() and '"fault_applied"' in journal.read_text(encoding="utf-8")):
        if done.wait(0.2):
            return
    held = float(s.args.get("fault-duration", 5.0))
    probes = []
    for node in s.minority_probe:
        command = [sys.executable, "-m", "experiments.partition_probe"]
        command += ["--run-dir", str(run_dir), "--run-id", s.run_id]
        command += ["--gateway", GATEWAYS[node], "--duration", str(max(1.0, held - 2.0))]
        out = (run_dir / f"partition_probe-{node}.json").open("wb")
        probes.append((subprocess.Popen(command, cwd=ROOT, env=dict(env), stdout=out), out))
    for process, out in probes:
        process.wait(timeout=held + 60.0)
        out.close()


def run_scenario(s: Scenario, prediction: Mapping[str, str] | None) -> dict[str, Any]:
    """Run one entry on a fresh cluster. Returns its run.json, already with the verdict."""
    run_dir, log = RUNS / s.run_id, RUNS / f"{s.run_id}.out"
    RUNS.mkdir(exist_ok=True)
    if (run_dir / "run.json").exists():  # an earlier try: it may explain why this one is needed
        run_dir.rename(RUNS / f"{s.run_id}.{time.strftime('%Y%m%d-%H%M%S')}")
    log.write_bytes(b"")
    say(f"{s.name}: {s.texts['title']}")
    cluster = Cluster(s.run_id, s.config, log)
    try:
        clusters = fresh_cluster(s, cluster, run_dir)
        command = [sys.executable, "-m", f"experiments.{s.tool}", "--run-id", s.run_id, *s.argv()]
        host, done = HostWatch(), threading.Event()
        probe = None
        if s.minority_probe:
            probe = threading.Thread(target=_probe_minority, args=(s, run_dir, cluster.env, done))
            probe.start()
        try:
            _sh(command, cluster.env, log, RUN_TIMEOUT_S)
        finally:
            done.set()
            if probe is not None:
                probe.join()
        host_record = host.finish()
    finally:
        cluster.down()
    path = run_dir / "run.json"
    if not path.exists():
        raise ExpError(f"{s.name}: {s.tool} left no run.json: see {log}")
    run: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    shutil.copy2(cluster.config, run_dir / "config.native.yaml")
    run["host"] = host_record
    if s.tool == "runner_native":
        logs = sorted((run_dir / "logs").glob("storage-*.jsonl"))
        run["ready_too_early"] = ready_too_early(_jsonl(logs))
    run["campaign"] = {
        "scenario": s.name,
        "prediction": dict(prediction) if prediction else None,
        "clusters_tried": clusters,
        "dockerfile": cluster.env["DVS_DOCKERFILE"],
        "command": ["python", *command[1:]],
        **verdict(s, run_dir, run),
    }
    _write_json(path, run)
    (run_dir / "record.md").write_text(render(s, run_dir, run), encoding="utf-8")
    report(s, run)
    return run


def report(s: Scenario, run: Mapping[str, Any]) -> None:
    result = run["campaign"]
    for key, title in (
        ("unusable", "NOT usable as evidence"),
        ("broken", "GUARANTEE BROKEN"),
        ("review", "to review"),
    ):
        for text in result[key]:
            say(f"{s.name}: {title}: {text}")
    if not result["unusable"] and not result["broken"]:
        say(f"{s.name}: usable, no guarantee broken; the prediction is judged by hand")


def archive(s: Scenario) -> Path:
    """Evidence and record to results/f3/<entry>/. The manual fields start as pending."""
    run_dir = RUNS / s.run_id
    dest = archive_run(run_dir, RESULTS, s.name)
    shutil.copy2(run_dir / "record.md", dest / "record.md")
    say(f"{s.name}: archived in {dest.as_posix()}")
    return dest


# ───────────────────────────── commands ─────────────────────────────


def preflight(
    scenarios: Sequence[Scenario], *, rehearsal: bool, replace: bool
) -> dict[str, dict[str, str] | None]:
    """Everything that can be refused before the first cluster. The commit of each prediction."""
    if shutil.which("docker") is None:
        raise ExpError("docker is not installed or not in PATH")
    info = ["docker", "info", "--format", "{{.ServerVersion}}"]
    if subprocess.run(info, capture_output=True, timeout=60).returncode != 0:
        raise ExpError("docker does not answer: start it (or join the docker group)")
    if rehearsal:
        return {s.name: None for s in scenarios}
    if _git("status", "--porcelain", "--untracked-files=no"):
        raise ExpError("the tree has uncommitted changes: commit first, run.json names the code")
    kept = [s.name for s in scenarios if (RESULTS / s.name / "run.json").exists()]
    if kept and not replace:
        raise ExpError(f"already archived: {', '.join(kept)}. Use --replace to run them again")
    return {s.name: prediction_commit(s.name) for s in scenarios}


def _good(run: Mapping[str, Any]) -> bool:
    return not run["campaign"]["unusable"] and not run["campaign"]["broken"]


def cmd_run(args: argparse.Namespace) -> int:
    scenarios = select(load_catalog(), args.scenarios)
    predictions = preflight(scenarios, rehearsal=args.rehearsal, replace=args.replace)
    return _run_all(scenarios, predictions, rehearsal=args.rehearsal)[0]


def _run_all(
    scenarios: Sequence[Scenario],
    predictions: Mapping[str, dict[str, str] | None],
    *,
    rehearsal: bool,
) -> tuple[int, dict[str, Any]]:
    outcomes: dict[str, Any] = {}
    usable = []
    for s in scenarios:
        try:
            run = run_scenario(s, predictions[s.name])
        except Exception as exc:  # whatever it is, the rest of a campaign goes on
            say(f"{s.name}: FAILED: {type(exc).__name__}: {exc}")
            outcomes[s.name] = {"failed": f"{type(exc).__name__}: {exc}"}
            continue
        outcomes[s.name] = {k: run["campaign"][k] for k in ("unusable", "broken", "review")}
        outcomes[s.name]["good"] = _good(run)
        if not run["campaign"]["unusable"]:
            usable.append(s)
    # every run is done: only now may tracked files change
    if rehearsal:
        say("rehearsal: nothing archived; the runs and their record.md are in runs/")
    else:
        for s in usable:
            archive(s)
    bad = [name for name, outcome in outcomes.items() if not outcome.get("good")]
    say(f"done: {len(outcomes) - len(bad)} of {len(outcomes)} good" + (f"; {bad}" if bad else ""))
    return (1 if bad else 0), outcomes


def warm_up(seconds: float) -> dict[str, Any]:
    """Load the machine before measuring: it stalls in its first minutes. Never archived."""
    say(f"warm-up: {seconds:g} s of searches")
    log = RUNS / f"{WARMUP_ID}.out"
    RUNS.mkdir(exist_ok=True)
    log.write_bytes(b"")
    cluster, host = Cluster(WARMUP_ID, {}, log), HostWatch()
    tool = [sys.executable, "-m", "experiments.rj04_calibration"]
    search = ["search", "--vectors", "5000", "--clients", "8", "--duration", f"{seconds:g}"]
    try:
        cluster.up()
        for command in ([*tool, "load", "--vectors", "5000"], [*tool, *search]):
            if _sh(command, cluster.env, log, RUN_TIMEOUT_S) != 0:
                raise ExpError(f"the warm-up failed: see {log}")
    finally:
        cluster.down()
    return host.finish()


def cmd_campaign(args: argparse.Namespace) -> int:
    catalog = load_catalog()
    scenarios = select(catalog, args.scenarios) if args.scenarios else list(catalog.values())
    scenarios = [s for s in scenarios if s.campaign or args.scenarios]
    if not scenarios:
        raise ExpError("the catalog has no scenario for the campaign yet")
    predictions = preflight(scenarios, rehearsal=args.rehearsal, replace=args.replace)
    summary: dict[str, Any] = {"started_at": _utc_now(), "git_commit": _git_commit()}
    summary["warm_up"] = warm_up(args.warmup) if args.warmup > 0 else None
    code, summary["scenarios"] = _run_all(scenarios, predictions, rehearsal=args.rehearsal)
    summary["finished_at"] = _utc_now()
    where = RUNS if args.rehearsal else RESULTS
    where.mkdir(parents=True, exist_ok=True)
    stamp = summary["started_at"][:19].replace(":", "").replace("-", "")
    _write_json(where / f"campaign-{stamp}.json", summary)
    pending = unfinished_records(RESULTS) if RESULTS.exists() else {}
    if pending:
        say(f"records to finish by hand: {', '.join(pending)}")
    return code


def cmd_list(_: argparse.Namespace) -> int:
    for s in load_catalog().values():
        done = "archived" if (RESULTS / s.name / "run.json").exists() else ""
        print(f"{s.name:28} {','.join(s.course):12} {s.texts['line']:3} {done:9}", s.texts["title"])
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="the entries of the catalog").set_defaults(run=cmd_list)
    one = sub.add_parser("run", help="run some entries, by name or course ID")
    one.add_argument("scenarios", nargs="+")
    one.set_defaults(run=cmd_run)
    every = sub.add_parser("campaign", help="warm-up, then every entry (or the named ones)")
    every.add_argument("scenarios", nargs="*")
    every.add_argument("--warmup", type=float, default=180.0, help="seconds of load; 0: none")
    every.set_defaults(run=cmd_campaign)
    for command in (one, every):
        command.add_argument("--rehearsal", action="store_true", help="try it, archive nothing")
        command.add_argument("--replace", action="store_true", help="replace archived evidence")
    args = p.parse_args(argv)
    try:
        return int(args.run(args))
    except (CatalogError, ExpError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
        print(f"exp_native: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
