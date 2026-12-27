"""The same load against the Ray version and the native one, side by side (task J3-10).

    python -m experiments.compare_f1_f2 run                         # official: 3 rounds, clean tree
    python -m experiments.compare_f1_f2 run --rehearsal --rounds 1 --queries 200
    python -m experiments.compare_f1_f2 archive runs/compare-...    # to experiments/results/f3/

Three systems, each one alone in the machine:

- `ray` and `native`: the two versions as they were delivered;
- `native-4x1`: the control. The native version with the 4 shards and the single gateway of the Ray
  one, to tell what comes from the configuration from what comes from replacing Ray. It keeps its 5
  replicas per shard: the native version puts one in every node.

Each round starts every system from nothing, with the order rotated so that a machine that slows
down with time does not always harm the same one, and then:

1. start-up: from `docker compose up`, with the image already built, to the first complete search
   and to the first batch written in every shard;
2. at rest: CPU and memory with no load, once it has settled;
3. the same 5 000 vectors and some searches that do not count, so that caches are warm;
4. the loads: searches only (E2) and 80 % searches / 20 % writes (W2, the mix of E1), with 1 client
   (the cost of one operation, with no queues) and with 8 (what phase 1 measured). The SDK does not
   retry: a failure must be seen.

CPU comes from the counters of the kernel (cgroup) before and after each load, so measuring does
not disturb it. The CPU of one operation leaves out what the system spends at rest: otherwise the
slower system would look worse twice, because each operation would carry more seconds of rest.

It uses Compose projects of its own (`dvs-cmp-ray`, `dvs-cmp-native`): the containers and volumes of
`dvs-f1` and `dvs-f2` are never touched. They must be stopped, or they would share the machine.
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import functools
import gzip
import hashlib
import json
import logging
import os
import shutil
import statistics
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import yaml

from dvs.client import DVSClient
from dvs.client.errors import ClientError
from dvs.client.retry import FailoverPolicy
from experiments.analysis import write_latencies
from experiments.data_gen import DatasetParams, generate_and_write
from experiments.host_record import HostWatch
from experiments.native_status import fetch
from experiments.rj04_calibration import latency_stats, write_variant
from experiments.runner import _git, _git_commit, _utc_now, _write_json
from experiments.runner_native import load_with_retries
from experiments.workloads import _check_batch, run_ratio_workload, run_search_workload

ROOT = Path(__file__).resolve().parents[1]
RUNS = ROOT / "runs"
RESULTS = ROOT / "experiments" / "results" / "f3" / "j3-10-ray-native"
RECORD = RESULTS / "record.md"  # the prediction: committed before the official run
RAY_PORT = 18080  # not the usual 8080, which other programs also like
COLLECTION, API_KEY, ADMIN_KEY = "demo", "dev-key-rw", "dev-admin"
DATA_RUN = "compare"  # the same ids in every system, so the same documents in every run
SEED, DIM, K = 20261125, 128, 10  # those of the phase 1 campaign
LOADS = {"search": 0, "mix": 20}  # name -> % of writes
CLIENTS = (1, 8)
WARM_UP = 200
SETTLE_S = 20.0  # the end of the start-up is not rest: elections, processes started in advance
IDLE_S = 40.0  # two rounds of the slowest health check, that of the Ray workers
START_TIMEOUT_S = 420.0
BUSY_GENERATOR = 0.7  # of one core: from here on, the client may be the bottleneck

say = functools.partial(print, flush=True)  # it runs for an hour, often redirected to a file


class CompareError(RuntimeError):
    """The comparison cannot be run, or would not be fair."""


@dataclass(frozen=True, slots=True)
class System:
    name: str
    title: str
    project: str
    compose: str
    gateways: tuple[str, ...]
    sets: tuple[str, ...] = field(default=())  # changes to the deployed native configuration


_NATIVE = "deploy/native/docker-compose.yml"
SYSTEMS = {
    s.name: s
    for s in (
        System(
            "ray",
            "Ray (S=4, RF=3, 1 gateway)",
            "dvs-cmp-ray",
            "deploy/ray/docker-compose.yml",
            (f"http://127.0.0.1:{RAY_PORT}",),
        ),
        System(
            "native",
            "Nativa (S=8, RF=5, 5 gateways)",
            "dvs-cmp-native",
            _NATIVE,
            tuple(f"http://127.0.0.1:{port}" for port in range(8081, 8086)),
        ),
        System(
            "native-4x1",
            "Control: nativa (S=4, RF=5, 1 gateway)",
            "dvs-cmp-native",
            _NATIVE,
            ("http://127.0.0.1:8081",),
            ("cluster.num_shards=4",),
        ),
    )
}


# ───────────────────────────── what a container has used ─────────────────────────────

# cgroup v2 (current systems) or v1 (older WSL kernels); then one line per process. A process may
# end between the listing and the reading, and that is not an error.
PROBE = """cd /sys/fs/cgroup
if [ -f cpu.stat ]; then cat cpu.stat memory.stat
else echo usage_nsec $(cat cpuacct/cpuacct.usage); cat memory/memory.stat; fi
echo ---; cat /proc/[0-9]*/stat 2>/dev/null; true"""
_PROBE_OWN = Counter({"sh": 1, "cat": 1})  # the processes of the probe itself
_TICKS_PER_S = 100  # the unit of /proc/<pid>/stat on Linux


@dataclass(frozen=True, slots=True)
class Usage:
    cpu_s: float
    memory_mb: float  # private and shared memory: what the kernel cannot drop, unlike file cache
    processes: dict[str, int]
    cpu_by_pid: dict[int, float]


def parse_usage(text: str) -> Usage:
    counters, _, processes = text.partition("---")
    values: dict[str, float] = {}
    for line in counters.splitlines():
        key, _, value = line.strip().partition(" ")
        with contextlib.suppress(ValueError):
            values[key] = float(value)
    cpu_s = values["usage_usec"] / 1e6 if "usage_usec" in values else values["usage_nsec"] / 1e9
    if "anon" in values:
        memory = values["anon"] + values["shmem"]
    else:
        memory = values["total_rss"] + values["total_shmem"]
    names: Counter[str] = Counter()
    by_pid = {}
    for line in processes.splitlines():
        head, _, tail = line.rpartition(")")  # `12 (a name) S 1 ...`: a name may hold anything
        pid, _, name = head.partition(" (")
        if name:
            names[name] += 1
            user, system = tail.split()[11:13]
            by_pid[int(pid)] = (int(user) + int(system)) / _TICKS_PER_S
    return Usage(cpu_s, memory / 2**20, dict(names - _PROBE_OWN), by_pid)


@dataclass(frozen=True, slots=True)
class Snapshot:
    at: float
    containers: dict[str, Usage]

    @property
    def cpu_s(self) -> float:
        return sum(u.cpu_s for u in self.containers.values())

    @property
    def memory_mb(self) -> float:
        return sum(u.memory_mb for u in self.containers.values())

    @property
    def processes(self) -> dict[str, int]:
        return dict(sum((Counter(u.processes) for u in self.containers.values()), Counter()))


# ───────────────────────────── one system, up and down ─────────────────────────────


def code_hash(package: Path) -> str:
    """What the code of `dvs` is, whatever the line endings of the checkout."""
    digest = hashlib.sha256()
    for path in sorted(package.rglob("*.py"), key=lambda p: p.relative_to(package).as_posix()):
        digest.update(path.relative_to(package).as_posix().encode() + b"\0")
        digest.update(path.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    return digest.hexdigest()


# The same, inside a container. Kept apart: the image does not have this package.
_HASH_INSIDE = """
import hashlib, pathlib
r = pathlib.Path('/workspace/src/dvs'); d = hashlib.sha256()
for p in sorted(r.rglob('*.py'), key=lambda p: p.relative_to(r).as_posix()):
    d.update(p.relative_to(r).as_posix().encode() + b'\\0')
    d.update(p.read_bytes().replace(b'\\r\\n', b'\\n') + b'\\0')
print(d.hexdigest())
"""


class Cluster:
    def __init__(self, system: System, run_dir: Path, *, offline: bool, mount_src: bool) -> None:
        self.system, self.run_dir = system, run_dir
        self.log = run_dir / "compose.out"
        name = "Dockerfile.offline" if offline else "Dockerfile"
        self.env = {
            **os.environ,
            "DVS_RUN_ID": run_dir.relative_to(RUNS).as_posix(),
            "DVS_DOCKERFILE": f"{Path(system.compose).parent.as_posix()}/{name}",
            "DVS_GATEWAY_PORT": str(RAY_PORT),  # the native ones are fixed
        }
        self.compose = ["docker", "compose", "-p", system.project, "-f", str(ROOT / system.compose)]
        if system.sets:
            override = write_variant(run_dir / "config", system.sets)["compose"]
            self.compose += ["-f", str(override)]
        if mount_src:
            self.compose += ["-f", str(self._source_override())]

    def _source_override(self) -> Path:
        """The code of this checkout instead of the one in the image (rehearsals)."""
        mount = f"{(ROOT / 'src').resolve()}:/workspace/src:ro"
        names = self._out("config", "--services").split()
        path = self.run_dir / "source.override.yml"
        path.write_text(yaml.safe_dump({"services": {n: {"volumes": [mount]} for n in names}}))
        return path

    def _out(self, *args: str) -> str:
        done = subprocess.run(
            [*self.compose, *args], cwd=ROOT, env=self.env, capture_output=True, timeout=120
        )
        if done.returncode != 0:
            raise CompareError(done.stderr.decode("utf-8", "replace").strip()[-600:])
        return done.stdout.decode("utf-8", "replace")

    def _logged(self, *args: str, timeout: float) -> None:
        with self.log.open("ab") as out:
            done = subprocess.run(
                [*self.compose, *args],
                cwd=ROOT,
                env=self.env,
                stdout=out,
                stderr=subprocess.STDOUT,
                timeout=timeout,
            )
        if done.returncode != 0:
            raise CompareError(f"docker compose {args[0]} failed: see {self.log}")

    def build(self) -> None:
        self._logged("build", timeout=3600.0)

    def down(self) -> None:
        self._logged("down", "--remove-orphans", "-v", timeout=300.0)

    def containers(self) -> dict[str, str]:
        rows = [json.loads(line) for line in self._out("ps", "--format", "json").splitlines()]
        return {str(row["Service"]): str(row["ID"]) for row in rows}

    def check_code(self) -> None:
        """Every container runs the code of this checkout, not that of an old image."""
        want = code_hash(ROOT / "src" / "dvs")
        for service, container in self.containers().items():
            got = _exec(container, "python", "-c", _HASH_INSIDE).strip()
            if got != want:
                raise CompareError(f"{service} runs other code than this checkout: build the image")

    def snapshot(self, containers: Mapping[str, str]) -> Snapshot:
        with ThreadPoolExecutor(max_workers=len(containers)) as pool:
            texts = pool.map(lambda c: _exec(c, "sh", "-c", PROBE), containers.values())
            used = dict(zip(containers, map(parse_usage, texts), strict=True))
        return Snapshot(time.monotonic(), used)

    def start(self) -> dict[str, float | None]:
        """Up, and how long until it served. The image exists already."""
        begun = time.monotonic()
        with self.log.open("ab") as out:
            up = subprocess.Popen(
                [*self.compose, "up", "--detach"],
                cwd=ROOT,
                env=self.env,
                stdout=out,
                stderr=subprocess.STDOUT,
            )
        try:
            times = first_answers(self.system.gateways, begun, up.poll)
            if up.wait(timeout=START_TIMEOUT_S) != 0:
                raise CompareError("docker compose up failed")
        except CompareError as exc:
            raise CompareError(f"{exc}: see {self.log}") from None
        finally:
            if up.poll() is None:
                up.kill()
        return {**times, "waiting_for_health_s": self._staggered()}

    def _staggered(self) -> float:
        """From the first container started to the last one: Compose starts the Ray gateway only
        when the health checks of the other nodes have passed, and it asks every 10-20 s."""
        ids = list(self.containers().values())
        form = "{{.State.StartedAt}}"
        done = subprocess.run(
            ["docker", "inspect", "--format", form, *ids], capture_output=True, timeout=60
        )
        # nanoseconds, which fromisoformat does not take
        moments = [
            datetime.fromisoformat(line[:26].rstrip("Z") + "+00:00")
            for line in done.stdout.decode().split()
        ]
        return round((max(moments) - min(moments)).total_seconds(), 2)


def _exec(container: str, *command: str) -> str:
    done = subprocess.run(["docker", "exec", container, *command], capture_output=True, timeout=60)
    if done.returncode != 0:
        raise CompareError(done.stderr.decode("utf-8", "replace").strip()[-600:])
    return done.stdout.decode("utf-8", "replace")


def first_answers(
    gateways: Sequence[str], begun: float, up: Callable[[], int | None]
) -> dict[str, float | None]:
    """Seconds from `begun` to the first complete search and to the first batch that was written in
    every shard, asking each gateway in turn. `up` gives the exit code of `docker compose up`."""
    seen: dict[str, float | None] = {"first_search_s": None, "first_write_s": None}
    vector = [1.0] * DIM
    batch = [
        {"id": f"start-{i}", "vector": vector, "metadata": {"experiment_run_id": "start"}}
        for i in range(64)  # 8 per shard on average: none is left out
    ]
    # Without the pause that the SDK gives to a gateway that does not answer: here it would be
    # counted as part of the start-up.
    now = FailoverPolicy(base_cooldown_s=0.0, max_cooldown_s=0.0)
    clients = [
        DVSClient(base_url=u, api_key=API_KEY, timeout=3.0, max_retries=0, failover_policy=now)
        for u in gateways
    ]
    try:
        while time.monotonic() - begun < START_TIMEOUT_S:
            if up() not in (None, 0):
                raise CompareError("docker compose up failed")
            for client in clients:
                with contextlib.suppress(ClientError, RuntimeError):
                    if seen["first_search_s"] is None:
                        found = client.search(COLLECTION, vector, k=1)
                        if found.get("coverage") != 1.0:
                            continue
                        seen["first_search_s"] = round(time.monotonic() - begun, 2)
                    _check_batch(client.batch(COLLECTION, batch), len(batch))
                    seen["first_write_s"] = round(time.monotonic() - begun, 2)
                    return seen
            time.sleep(0.05)
    finally:
        for client in clients:
            client.close()
    raise CompareError(f"it did not serve in {START_TIMEOUT_S:g} s: {seen}")


# ───────────────────────────── the measurements ─────────────────────────────


class GeneratorWatch:
    """The CPU of this process during a load: a busy client would be what is measured.

    The start of the load is left out: creating a client loads the certificates of the system, and
    eight at once take seconds of CPU that say nothing about the load."""

    def __init__(self, every_s: float = 0.2) -> None:
        self.samples: list[tuple[float, float]] = []
        self._every_s, self._done = every_s, threading.Event()
        self._thread = threading.Thread(target=self._watch, daemon=True)

    def _watch(self) -> None:
        while True:
            self.samples.append((time.monotonic(), time.process_time()))
            if self._done.wait(self._every_s):
                return

    def __enter__(self) -> GeneratorWatch:
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._done.set()
        self._thread.join()

    def cores(self, start: float, end: float) -> float | None:
        """Between those moments, without the first tenth; None if it lasted too little."""
        start += (end - start) / 10
        inside = [(at, cpu) for at, cpu in self.samples if start <= at <= end]
        if len(inside) < 2:
            return None
        (first, spent), (last, spent_then) = inside[0], inside[-1]
        return round((spent_then - spent) / (last - first), 2)


def summarise(
    rows: Sequence[Mapping[str, Any]],
    before: Snapshot,
    after: Snapshot,
    rest_cores: float,
) -> dict[str, Any]:
    """One load: what the clients saw and what it cost the servers."""
    used, window = after.cpu_s - before.cpu_s, after.at - before.at
    seconds = max(r["t_resp"] for r in rows) - min(r["t_inv"] for r in rows)
    good = sum(r["status"] == "ok" for r in rows)
    recalls = [r["recall"] for r in rows if r["op"] == "search" and r["recall"] is not None]
    return {
        "operations": len(rows),
        "seconds": round(seconds, 2),
        "per_second": round(good / seconds, 2),  # complete answers only
        "partial": sum(r["status"] == "partial" for r in rows),
        "errors": dict(Counter(r["status"] for r in rows if r["status"].startswith("error"))),
        "recall": round(sum(recalls) / len(recalls), 4) if recalls else None,
        "latency_ms": {
            op: latency_stats([r["latency_ms"] for r in rows if r["op"] == op])
            for op in ("search", "upsert")
            if any(r["op"] == op for r in rows)
        },
        "cpu_ms_per_operation": round((used - rest_cores * window) * 1000 / len(rows), 2),
        "cpu_cores": round(used / window, 2),  # with what it spends at rest
        "memory_mb": round(after.memory_mb),
    }


def _terms(gateways: Sequence[str]) -> int:
    """The sum of the terms of every replica: it moves only if there was an election."""
    replicas = fetch(list(gateways), ADMIN_KEY)["replicas"]
    return sum(int(r.get("term") or 0) for r in replicas)


def measure(
    cluster: Cluster,
    data_dir: Path,
    load: str,
    clients: int,
    containers: Mapping[str, str],
    rest_cores: float,
) -> dict[str, Any]:
    out = cluster.run_dir / f"{load}-{clients}"
    out.mkdir()
    shared: dict[str, Any] = {
        "base_url": ",".join(cluster.system.gateways),
        "api_key": API_KEY,
        "collection": COLLECTION,
        "queries": np.load(data_dir / "queries.npy", allow_pickle=False),
        "gt_ids": np.load(data_dir / "gt_ids.npy", allow_pickle=False),
        "k": K,
        "run_id": DATA_RUN,
        "clients": clients,
        "history_dir": out,
        "workload_started": threading.Event(),
    }
    terms, before = _terms(cluster.system.gateways), cluster.snapshot(containers)
    with GeneratorWatch() as generator:
        if LOADS[load]:
            rows = run_ratio_workload(**shared, write_percent=LOADS[load])
        else:
            rows = run_search_workload(**shared)
    after = cluster.snapshot(containers)
    write_latencies(out / "latencies.csv", rows)
    cell = {"load": load, "clients": clients, **summarise(rows, before, after, rest_cores)}
    begun, ended = min(r["t_inv"] for r in rows), max(r["t_resp"] for r in rows)
    cell["generator_cores"] = generator.cores(begun, ended)
    cell["terms_moved"] = _terms(cluster.system.gateways) - terms
    return cell


# Every distribution once: some appear twice in the path of the Ray image.
_PACKAGES = (
    "import importlib.metadata as m; print(len({d.name.lower() for d in m.distributions()}))"
)


def image_of(container: str) -> dict[str, float]:
    """What has to be downloaded and kept up to date to run one node."""

    def inspect(*args: str) -> str:
        done = subprocess.run(["docker", *args], capture_output=True, timeout=60, check=True)
        return done.stdout.decode().strip()

    image = inspect("inspect", "--format", "{{.Image}}", container)
    size = inspect("image", "inspect", "--format", "{{.Size}}", image)
    packages = _exec(container, "python", "-c", _PACKAGES)
    return {"mb": round(int(size) / 1e6), "packages": int(packages) - 1}  # not this project itself


def lasting_cpu(before: Snapshot, after: Snapshot) -> float:
    """Seconds of CPU of the processes that were there all along. The rest of the CPU is of the
    brief ones: above all the health checks of Docker, which start a new Python each time."""
    return sum(
        spent - before.containers[name].cpu_by_pid[pid]
        for name, usage in after.containers.items()
        for pid, spent in usage.cpu_by_pid.items()
        if pid in before.containers[name].cpu_by_pid
    )


def at_rest(cluster: Cluster, containers: Mapping[str, str], seconds: float) -> dict[str, Any]:
    before = cluster.snapshot(containers)
    time.sleep(seconds)
    after = cluster.snapshot(containers)
    used, window = after.cpu_s - before.cpu_s, after.at - before.at
    return {
        "cpu_cores": round(used / window, 3),
        "health_checks_cores": round((used - lasting_cpu(before, after)) / window, 3),
        "memory_mb": round(after.memory_mb),
        "containers": len(containers),
        "processes": sum(after.processes.values()),
        "process_names": after.processes,
    }


def run_system(
    system: System, run_dir: Path, data_dir: Path, args: argparse.Namespace
) -> dict[str, Any]:
    run_dir.mkdir(parents=True)
    run_dir.chmod(0o777)  # the user of the Ray image writes its logs here
    cluster = Cluster(system, run_dir, offline=args.offline, mount_src=args.mount_src)
    host = HostWatch()
    cluster.down()  # only this tool's own project
    try:
        result: dict[str, Any] = {"system": system.name, "start": cluster.start()}
        cluster.check_code()
        containers = cluster.containers()
        result["image"] = image_of(next(iter(containers.values())))
        time.sleep(args.settle)
        result["rest"] = at_rest(cluster, containers, args.idle)
        with DVSClient(
            base_url=",".join(system.gateways), api_key=API_KEY, timeout=30.0, max_retries=0
        ) as loader:
            begun = time.monotonic()
            result["load"] = load_with_retries(loader, COLLECTION, data_dir, DATA_RUN, 500)
            result["load"]["seconds"] = round(time.monotonic() - begun, 2)
            queries = np.load(data_dir / "queries.npy", allow_pickle=False)
            for query in queries[:WARM_UP]:
                with contextlib.suppress(ClientError):
                    loader.search(COLLECTION, query.tolist(), k=K)
        result["cells"] = []
        for load in LOADS:
            for clients in CLIENTS:
                rest = result["rest"]["cpu_cores"]
                cell = measure(cluster, data_dir, load, clients, containers, rest)
                result["cells"].append(cell)
                say(
                    f"  {load:6} x{clients}: {cell['per_second']:7.1f}/s, "
                    f"p50 {cell['latency_ms']['search']['p50_ms']} ms, "
                    f"{cell['cpu_ms_per_operation']} ms of CPU each"
                )
        if "native" in system.name:
            sizes = [_exec(c, "du", "-sk", "/data").split()[0] for c in containers.values()]
            result["disk_mb"] = round(sum(map(int, sizes)) / 1024, 1)
        else:
            result["disk_mb"] = 0.0  # it keeps nothing
    finally:
        cluster.down()
    result["host"] = host.finish()
    return result


def order(names: Sequence[str], round_index: int) -> list[str]:
    """Each round starts with another system, so that no one is always the first or the last."""
    turn = round_index % len(names)
    return [*names[turn:], *names[:turn]]


# ───────────────────────────── the report ─────────────────────────────


def warnings(runs: Sequence[Mapping[str, Any]]) -> list[str]:
    """What a reader must know before trusting a number. Nothing is discarded."""
    out = []
    for run in runs:
        for cell in run["cells"]:
            where = f"{run['system']}, ronda {run['round']}, {cell['load']} x{cell['clients']}"
            if (cell["generator_cores"] or 0.0) >= BUSY_GENERATOR:
                out.append(
                    f"{where}: el generador de carga gastó {cell['generator_cores']} núcleos; "
                    "puede ser él quien limita el resultado"
                )
            if cell["errors"] or cell["partial"]:
                out.append(f"{where}: {cell['partial']} parciales y errores {cell['errors']}")
            elif cell["recall"] != 1.0:
                out.append(f"{where}: recall {cell['recall']} con todas las respuestas completas")
            if cell["terms_moved"]:
                out.append(f"{where}: hubo elecciones durante la medida")
    return out


def _spread(values: Sequence[float | None], digits: int) -> str:
    """The median and, if there are several rounds, the lowest and the highest."""
    known = [v for v in values if v is not None]
    if not known:
        return "—"
    middle = f"{statistics.median(known):.{digits}f}"
    if len(known) == 1:
        return middle
    return f"{middle} ({min(known):.{digits}f}–{max(known):.{digits}f})"


def render(summary: Mapping[str, Any]) -> str:
    runs, names = summary["runs"], summary["systems"]
    of = {name: [r for r in runs if r["system"] == name] for name in names}

    def row(title: str, value: Callable[[Mapping[str, Any]], float | None], digits: int) -> str:
        cells = (_spread([value(r) for r in of[name]], digits) for name in names)
        return f"| {title} | {' | '.join(cells)} |"

    head = f"| | {' | '.join(SYSTEMS[n].title for n in names)} |\n|---|{'---:|' * len(names)}"
    out = [
        "# Ray y nativa, con la misma carga (J3-10)",
        "",
        f"Commit `{summary['git_commit']}`, {summary['started_at'][:10]}. "
        f"{summary['rounds']} rondas, {summary['queries']} búsquedas por carga, "
        f"{summary['vectors']} vectores. Mediana de las rondas (mínimo–máximo).",
        "",
    ]
    if summary["rehearsal"]:
        out += ["> **Ensayo: sin valor de evidencia.**", ""]
    out += [
        "## Arranque y reposo",
        "",
        head,
        row("Primera búsqueda completa (s)", lambda r: r["start"]["first_search_s"], 1),
        row(
            "Primer lote escrito en todos los shards (s)", lambda r: r["start"]["first_write_s"], 1
        ),
        row(
            "De eso, entre el primer contenedor y el último (s)",
            lambda r: r["start"]["waiting_for_health_s"],
            1,
        ),
        row("Imagen de un nodo (MB)", lambda r: r["image"]["mb"], 0),
        row("Paquetes de Python en la imagen", lambda r: r["image"]["packages"], 0),
        row("Contenedores", lambda r: r["rest"]["containers"], 0),
        row("Procesos", lambda r: r["rest"]["processes"], 0),
        row("CPU en reposo (núcleos)", lambda r: r["rest"]["cpu_cores"], 2),
        row(
            "De eso, sondas de salud de Docker (núcleos)",
            lambda r: r["rest"]["health_checks_cores"],
            2,
        ),
        row("Memoria en reposo (MB)", lambda r: r["rest"]["memory_mb"], 0),
        row("Disco tras la carga (MB)", lambda r: r["disk_mb"], 1),
    ]
    titles = {"search": "Solo búsquedas (E2)", "mix": "80 % búsquedas, 20 % escrituras (W2)"}
    for load in LOADS:
        for clients in CLIENTS:

            def cell(r: Mapping[str, Any], load: str = load, clients: int = clients) -> Any:
                return next(c for c in r["cells"] if (c["load"], c["clients"]) == (load, clients))

            def latency(op: str, p: str, cell: Any = cell) -> Callable[[Mapping[str, Any]], Any]:
                return lambda r: cell(r)["latency_ms"][op][p]

            many = "1 cliente" if clients == 1 else f"{clients} clientes"
            out += ["", f"## {titles[load]}, {many}", "", head]
            out.append(row("Respuestas completas por segundo", lambda r: cell(r)["per_second"], 1))
            for op, name in (("search", "Búsqueda"), ("upsert", "Escritura")):
                if op == "upsert" and not LOADS[load]:
                    continue
                for p in ("p50", "p95", "p99"):
                    out.append(row(f"{name} {p} (ms)", latency(op, f"{p}_ms"), 1))
            out += [
                row(
                    "CPU por operación, sin contar el reposo (ms)",
                    lambda r: cell(r)["cpu_ms_per_operation"],
                    1,
                ),
                row("CPU en total (núcleos)", lambda r: cell(r)["cpu_cores"], 2),
                row("Parciales", lambda r: cell(r)["partial"], 0),
                row("Errores", lambda r: sum(cell(r)["errors"].values()), 0),
                row("Memoria (MB)", lambda r: cell(r)["memory_mb"], 0),
            ]
    notes = warnings(runs)
    out += ["", "## Avisos", "", *([f"- {n}" for n in notes] or ["Ninguno."])]
    return "\n".join(out) + "\n"


# ───────────────────────────── commands ─────────────────────────────


def preflight(args: argparse.Namespace) -> None:
    if subprocess.run(["docker", "info"], capture_output=True, timeout=60).returncode != 0:
        raise CompareError("docker does not answer: start it")
    form = '{{.Label "com.docker.compose.project"}} {{.Names}} {{.Ports}}'
    ps = subprocess.run(["docker", "ps", "--format", form], capture_output=True, timeout=60)
    ours = {s.project for s in SYSTEMS.values()}
    running = [line for line in ps.stdout.decode().splitlines() if line.split(" ")[0] not in ours]
    if running:  # another cluster would take its CPU, and perhaps its ports
        raise CompareError(f"stop these containers first: {'; '.join(running)}")
    if args.rehearsal:
        return
    if args.mount_src or args.offline:  # the local .venv brings the packages of the developer
        raise CompareError("--mount-src and --offline are for rehearsals: build the real images")
    if time.get_clock_info("monotonic").resolution > 0.001:
        raise CompareError("the clock of this system is too coarse: run it on Linux (or in WSL)")
    if _git("status", "--porcelain", "--untracked-files=no"):
        raise CompareError("the tree has uncommitted changes: commit first")
    if not _git("log", "-1", "--format=%H", "--", RECORD.relative_to(ROOT).as_posix()):
        raise CompareError(f"commit the prediction first: {RECORD.relative_to(ROOT)}")


def cmd_run(args: argparse.Namespace) -> int:
    preflight(args)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    base = RUNS / f"compare-{stamp}"
    base.mkdir(parents=True)
    say(f"{base.relative_to(ROOT)}: {args.rounds} rounds of {', '.join(args.systems)}")
    for system in {s.project: s for s in reversed(SYSTEMS.values())}.values():
        ready = base / f"prepare-{system.project}"
        ready.mkdir()
        cluster = Cluster(system, ready, offline=args.offline, mount_src=False)
        cluster.down()  # a run cut short leaves its cluster up, and it would share the machine
        if not args.mount_src and system.project in {SYSTEMS[n].project for n in args.systems}:
            say(f"building the image of {system.project}")
            cluster.build()
    data_dir = generate_and_write(
        DatasetParams("compare", SEED, args.vectors, DIM, 32, "L2", args.queries, K, base / "data")
    )
    summary: dict[str, Any] = {
        "git_commit": _git_commit(),
        "started_at": _utc_now(),
        "rehearsal": args.rehearsal,
        "systems": args.systems,
        "rounds": args.rounds,
        "queries": args.queries,
        "vectors": args.vectors,
        "seed": SEED,
        "offline_images": args.offline,
        "runs": [],
    }
    for index in range(args.rounds):
        for name in order(args.systems, index):
            say(f"round {index + 1}: {name}")
            run = run_system(SYSTEMS[name], base / f"r{index + 1}-{name}", data_dir, args)
            summary["runs"].append({"round": index + 1, **run})
            summary["finished_at"] = _utc_now()
            _write_json(base / "compare.json", summary)  # a later failure loses nothing
            (base / "report.md").write_text(render(summary), encoding="utf-8")
    say((base / "report.md").read_text(encoding="utf-8"))
    return 0


def cmd_archive(args: argparse.Namespace) -> int:
    """The summary, the report and every latency. The rest can be made again."""
    summary = json.loads((args.run / "compare.json").read_text(encoding="utf-8"))
    if summary["rehearsal"] or len(summary["runs"]) != summary["rounds"] * len(summary["systems"]):
        raise CompareError("a rehearsal or an unfinished comparison is not evidence")
    RESULTS.mkdir(parents=True, exist_ok=True)
    for name in ("compare.json", "report.md"):
        shutil.copy2(args.run / name, RESULTS / name)
    with gzip.open(RESULTS / "latencies.csv.gz", "wt", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["run", "load", "op", "latency_ms", "status"])
        for path in sorted(args.run.glob("r*/*/latencies.csv")):
            with path.open(encoding="utf-8", newline="") as source:
                for row in csv.DictReader(source):
                    where = [path.parents[1].name, path.parent.name]
                    writer.writerow([*where, row["op"], row["latency_ms"], row["status"]])
    say(f"archived in {RESULTS.relative_to(ROOT)}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="The same load against Ray and native")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--systems", nargs="+", choices=list(SYSTEMS), default=list(SYSTEMS))
    run.add_argument("--rounds", type=int, default=3)
    run.add_argument("--queries", type=int, default=1000, help="searches of each load")
    run.add_argument("--vectors", type=int, default=5000)
    run.add_argument("--settle", type=float, default=SETTLE_S, help="seconds before the rest")
    run.add_argument("--idle", type=float, default=IDLE_S, help="seconds at rest")
    run.add_argument("--offline", action="store_true", help="the images that reuse the local .venv")
    run.add_argument("--rehearsal", action="store_true", help="not evidence: allows a dirty tree")
    run.add_argument("--mount-src", action="store_true", help="mount src/ instead of building")
    run.set_defaults(func=cmd_run)
    archive = commands.add_parser("archive")
    archive.add_argument("run", type=Path)
    archive.set_defaults(func=cmd_archive)
    args = parser.parse_args(argv)
    logging.getLogger("dvs.client").addHandler(logging.NullHandler())  # refused while it starts
    try:
        return int(args.func(args))
    except (CompareError, subprocess.SubprocessError) as exc:
        print(f"compare: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
