"""RJ-09: the request of report section 4, followed through two (or three) node failures.

Against the native Compose (real node) already running. A client repeats, at a fixed pace, the
pair of section 4 on one shard `s`: an `upsert` (metadata `lang=es`, `price`) and, right after,
a `read_your_writes` search with the returned token and the filter of section 4. While it runs:

1. t1: `docker kill` of the node that leads `s` and of `--nodes - 1` other nodes (the injector
   of J-14; 3 nodes need `--beyond-tolerance`: past what the design guarantees, report §5.5);
2. they stay down `--down-s` seconds; then `docker start` (same volume) and the injector waits
   until the cluster is healthy;
3. the pairs go on until every replica of the restarted nodes is ready again, plus `--tail-s`;
4. a final `strong` read of every id written, and the history checker (J-15) over the client's
   history.

When the upsert of a pair fails, its search still runs, with the last token the client had
confirmed: that shows what a client can read while writes fail.

Apart from the pairs, an availability probe writes to `s` every 0.1 s through one gateway that
is not killed and without retries: it measures when the cluster accepts writes again, apart
from how a client fails over between gateways (on Windows, a connection to a dead gateway's
port takes ~2 s to be refused). The first `write.committed` of `s` in the logs is the same
instant seen from the server.

One time line, on the containers' clock: the kills and restarts are the Docker daemon's `kill`
(SIGKILL) and `start` events, heard live and stamped with that clock (`die` comes later, when
the container is torn down: up to more than a second), the logs carry it, and the client (on
the host: on Docker Desktop its clock may differ by seconds) is moved by an offset read with
Cristian's algorithm, `date` in a container 10 times, keeping the shortest round trip; half of
it is the uncertainty (`clock_offset_s`, `clock_offset_uncertainty_s` in summary.json; ~0 on
Linux).

Output in `--out`: pairs.jsonl (one line per pair: what the client saw), timeline.md (the key
instants, Δt from the first kill), summary.json, and the SDK history under client/.

Usage: ``python -m experiments.rj09_pair_trace --run runs/<run> --out runs/<run>/trace``
(``experiments/rj09_pair_trace.sh`` starts a fresh cluster and archives the evidence).
"""

from __future__ import annotations

import argparse
import json
import random
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dvs.client import DVSClient
from dvs.client.errors import APIError, ClientError, TransportError
from dvs.core.hashing import shard_for
from experiments.history_checker import check_histories

FILTER: dict[str, Any] = {"lang": "es", "price": {"$lte": 100}}  # the filter of section 4
NODES = ("n1", "n2", "n3", "n4", "n5")
GATEWAYS = ",".join(f"http://127.0.0.1:{8081 + i}" for i in range(5))
COMPOSE = ("docker", "compose", "-f", "deploy/native/docker-compose.yml")


# ───────────────────────────── the pairs ─────────────────────────────


@dataclass
class Pair:
    """What the client saw for one upsert + read_your_writes search (host clock, seconds)."""

    index: int
    id: str
    t_start: float
    t_write_end: float = 0.0
    write: str = ""  # ok | the error code | client_timeout | transport_error
    write_ms: float = 0.0
    token: dict[str, int] | None = None
    write_gateway: str | None = None
    write_failed_attempts: int = 0
    write_attempts: list[list[str]] = field(default_factory=list)  # [gateway, error] that failed
    t_end: float = 0.0
    search: str = ""  # ok | the error code | skipped (no token yet)
    search_token: str = ""  # own: this write's token; previous: the last confirmed one
    search_ms: float = 0.0
    partial: bool | None = None
    coverage: float | None = None
    missing: list[dict[str, Any]] = field(default_factory=list)
    shard_s: dict[str, Any] | None = None  # the `shards` entry of `s` in the response
    hits_own: bool | None = None  # the search found the id it had just written (own token)


def _status(exc: ClientError) -> str:
    if isinstance(exc, TransportError):
        return "client_timeout" if exc.timeout else "transport_error"
    if isinstance(exc, APIError):
        return exc.error_code or f"http_{exc.status_code}"
    return type(exc).__name__


def ids_in_shard(shard: int, n: int, num_shards: int, prefix: str = "pair") -> list[str]:
    out, i = [], 0
    while len(out) < n:
        candidate = f"{prefix}-{i}"
        if shard_for("demo", candidate, num_shards) == shard:
            out.append(candidate)
        i += 1
    return out


def last_history_record(path: Path) -> dict[str, Any]:
    lines = path.read_text(encoding="utf-8").splitlines()
    return json.loads(lines[-1]) if lines else {}


def one_pair(
    client: DVSClient,
    history: Path,
    index: int,
    vid: str,
    rng: random.Random,
    previous: dict[str, int] | None = None,
) -> Pair:
    """One pair of section 4. If the upsert fails, the search still runs with `previous`, the
    last token this client had confirmed: what a client can still read while writes fail."""
    vec = [round(rng.uniform(-1, 1), 4) for _ in range(128)]
    pair = Pair(index, vid, time.time())
    try:
        written = client.upsert("demo", vid, vec, {"lang": "es", "price": 40 + index % 50})
        pair.write, pair.token = "ok", written["token"]
    except ClientError as exc:
        pair.write = _status(exc)
    pair.t_write_end = time.time()
    pair.write_ms = 1000 * (pair.t_write_end - pair.t_start)
    record = last_history_record(history)
    pair.write_gateway = record.get("gateway")
    attempts = record.get("failed_attempts") or []
    pair.write_failed_attempts = len(attempts)
    pair.write_attempts = [[str(a.get("gateway")), str(a.get("error"))] for a in attempts]
    token = pair.token or previous
    if token is None:  # nothing confirmed yet: the search of section 4 needs a token
        pair.search, pair.t_end = "skipped", pair.t_write_end
        return pair
    pair.search_token = "own" if pair.token else "previous"
    try:
        found = client.search(
            "demo",
            vec,
            k=5,
            filter=FILTER,
            consistency="read_your_writes",
            tokens=[token],
        )
        pair.search = "ok"
        pair.partial, pair.coverage = bool(found.get("partial")), found.get("coverage")
        pair.missing = list(found.get("missing_shards") or [])
        pair.shard_s = (found.get("shards") or {}).get(str(token["shard"]))
        if pair.token:
            pair.hits_own = any(r.get("id") == vid for r in found.get("results") or [])
    except ClientError as exc:
        pair.search = _status(exc)
    pair.t_end = time.time()
    pair.search_ms = 1000 * (pair.t_end - pair.t_write_end)
    return pair


# ───────────────────────────── cluster facts ─────────────────────────────


def admin_status(base_url: str = GATEWAYS) -> dict[str, Any]:
    with DVSClient(base_url, "dev-admin", timeout=5.0, max_retries=2) as admin:
        return admin.admin_status()


def leader_of(status: dict[str, Any], shard: int) -> str | None:
    for r in status.get("replicas", []):
        if r.get("shard") == shard and r.get("role") == "leader":
            return str(r["node_id"])
    return None


def all_ready(status: dict[str, Any], num_shards: int) -> bool:
    replicas = [r for r in status.get("replicas", []) if "error" not in r]
    leaders = {r["shard"] for r in replicas if r.get("role") == "leader"}
    return (
        len(replicas) == len(NODES) * num_shards
        and all(r.get("ready") for r in replicas)
        and leaders == set(range(num_shards))
    )


def cristian(samples: Sequence[tuple[float, float, float]]) -> tuple[float, float]:
    """Cristian's algorithm over (host before, remote clock, host after) samples: the sample
    with the shortest round trip bounds the offset best. Returns (remote - host, uncertainty),
    the uncertainty being half that round trip."""
    before, remote, after = min(samples, key=lambda s: s[2] - s[0])
    return remote - (before + after) / 2, (after - before) / 2


def clock_offset_s(samples: int = 20) -> tuple[float, float]:
    """Containers' clock minus the host's, read with `date` in n1 through `docker exec` (no
    Compose and no interpreter start-up in the round trip: a tighter bound)."""
    container = subprocess.run(
        [*COMPOSE, "ps", "-q", "n1"], capture_output=True, text=True, check=True
    ).stdout.strip()
    taken = []
    for _ in range(samples):
        before = time.time()
        out = subprocess.run(
            ["docker", "exec", container, "date", "+%s.%N"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        taken.append((before, float(out.strip()), time.time()))
    return cristian(taken)


@dataclass
class Probe:
    """One write of the availability probe (host clock): no retries, one surviving gateway."""

    t_start: float
    t_end: float
    status: str


def write_probe(
    base_url: str, history: Path, ids: Sequence[str], period_s: float, stop: threading.Event
) -> list[Probe]:
    """Upserts to shard `s` every `period_s`, without retries, through one gateway that is not
    killed: when the cluster accepts writes again, independent of how a client fails over."""
    out: list[Probe] = []
    rng = random.Random(7)
    with DVSClient(
        base_url, "dev-key-rw", timeout=5.0, max_retries=0, history_path=str(history)
    ) as c:
        for vid in ids:
            if stop.is_set():
                break
            begin = time.time()
            vec = [round(rng.uniform(-1, 1), 4) for _ in range(128)]
            try:
                c.upsert("demo", vid, vec, {"lang": "es", "price": 1})
                status = "ok"
            except ClientError as exc:
                status = _status(exc)
            out.append(Probe(begin, time.time(), status))
            time.sleep(max(0.0, period_s - (time.time() - begin)))
    return out


class DockerEvents:
    """`kill`, `die` and `start` of the project's containers, heard live (the daemon keeps only
    its last events) and stamped by the Docker daemon, whose clock is the containers'.

    The instant a node dies is its `kill` event with SIGKILL: `die` comes when Docker has torn
    the container down, up to more than a second later (measured on Docker Desktop)."""

    def __init__(self) -> None:
        self._lines: list[str] = []
        self._proc = subprocess.Popen(
            [
                "docker",
                "events",
                "--filter",
                "type=container",
                "--filter",
                "label=com.docker.compose.project=dvs-f2",
                "--filter",
                "event=kill",
                "--filter",
                "event=die",
                "--filter",
                "event=start",
                "--format",
                "{{json .}}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._reader = threading.Thread(target=self._read, name="docker-events", daemon=True)
        self._reader.start()

    def _read(self) -> None:
        assert self._proc.stdout is not None
        for line in self._proc.stdout:
            self._lines.append(line)

    def stop(self) -> list[dict[str, Any]]:
        self._proc.terminate()
        try:
            self._proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self._proc.kill()
        self._reader.join(timeout=5)
        return parse_docker_events(self._lines)


def parse_docker_events(lines: Iterable[str]) -> list[dict[str, Any]]:
    events = []
    for line in lines:
        if not line.strip():
            continue
        doc = json.loads(line)
        attrs = doc.get("Actor", {}).get("Attributes") or {}
        service = attrs.get("com.docker.compose.service")
        if service in NODES and doc.get("Action") in ("kill", "die", "start"):
            event = {"t": int(doc["timeNano"]) / 1e9, "node": service, "action": doc["Action"]}
            if doc["Action"] == "kill":
                event["signal"] = str(attrs.get("signal", ""))
            events.append(event)
    return sorted(events, key=lambda e: e["t"])


# ───────────────────────────── time line ─────────────────────────────


def _ts(text: str) -> float:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def load_logs(log_dir: Path) -> list[dict[str, Any]]:
    out = []
    for path in sorted(log_dir.glob("*.jsonl")):
        for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                doc = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if "ts" in doc:
                doc["_t"] = _ts(doc["ts"])
                out.append(doc)
    return sorted(out, key=lambda d: d["_t"])


def node_of(component: str) -> str:
    return component.rsplit("-", 1)[-1] if component else ""


def timeline(
    pairs: Sequence[Pair],
    logs: Sequence[dict[str, Any]],
    faults: Sequence[dict[str, Any]],
    shard: int,
    victims: Sequence[str],
    offset: float,
    docker: Sequence[dict[str, Any]] = (),
    probes: Sequence[Probe] = (),
) -> dict[str, Any]:
    """The key instants, every one on the containers' clock, in seconds after the first kill.

    The kills and restarts come from the Docker daemon's events (`docker`), which carry the
    containers' clock: a death is the `kill` event with SIGKILL (`die` only if no `kill` was
    heard: it comes later, when the container is torn down); without events, from the
    injector's journal (host clock, stamped after `docker kill` returned: later still). Client
    instants are host-clock and are moved by `offset`."""
    victim = [e for e in docker if e["node"] in victims]
    deaths = [e["t"] for e in victim if e["action"] == "kill" and e.get("signal") in ("9", "KILL")]
    source = "docker kill events (SIGKILL)"
    if not deaths:
        deaths = [e["t"] for e in victim if e["action"] == "die"]
        source = "docker die events"
    starts = [e["t"] for e in victim if e["action"] == "start"]
    torn_down = [e["t"] for e in victim if e["action"] == "die"]
    if not deaths:
        source = "injector journal"
        deaths = [_ts(f["ts"]) + offset for f in faults if f.get("event") == "fault_applied"]
        starts = [_ts(f["ts"]) + offset for f in faults if f.get("event") == "fault_recovered"]
    if not deaths:
        raise ValueError("no kill found: no docker `die` event and no fault_applied")
    t1 = min(deaths)
    if starts:
        starts = [t for t in starts if t > t1]

    def rel(t: float | None) -> float | None:
        return None if t is None else round(t - t1, 3)

    def first(items: Iterable[Any]) -> Any:
        return next(iter(items), None)

    after = [d for d in logs if d["_t"] >= t1]
    in_s = [d for d in after if d.get("shard") == shard]
    pre_vote = first(d for d in in_s if d.get("event") == "raft.pre_vote_started")
    election = first(d for d in in_s if d.get("event") == "raft.election_started")
    elected = first(d for d in in_s if d.get("event") == "raft.leader_elected")
    learned = [
        d
        for d in after
        if d.get("event") == "leader.changed" and d.get("shard") == shard and d.get("new")
    ]
    restarted = {
        node: first(
            d
            for d in after
            if d.get("event") == "storage.started" and node_of(d.get("component", "")) == node
        )
        for node in victims
    }
    ready = [
        d
        for d in after
        if d.get("event") == "replica.ready" and node_of(d.get("component", "")) in victims
    ]

    # a pair belongs to the window when its write was answered after the first kill
    answered = sorted(pairs, key=lambda p: p.t_write_end)
    before = [p for p in answered if p.t_write_end + offset < t1]
    window = [p for p in answered if p.t_write_end + offset >= t1]
    last_ok_before = max((p.t_write_end + offset for p in before if p.write == "ok"), default=None)
    first_fail = first(p for p in window if p.write != "ok")
    first_ok_back = first(
        p for p in window if p.write == "ok" and first_fail and p.t_start >= first_fail.t_start
    )
    back_at = first_ok_back.t_write_end + offset if first_ok_back else None
    failed = [p for p in window if p.write != "ok"]
    outage = [p for p in window if back_at is None or p.t_write_end + offset < back_at]
    reads_down = [p for p in outage if p.search_token == "previous"]
    reads_ok = [p for p in reads_down if p.search == "ok"]
    searches = [p for p in window if p.search == "ok"]
    t3 = max((d["_t"] for d in ready), default=None)
    committed = first(d for d in in_s if d.get("event") == "write.committed")

    # the availability probe: one surviving gateway, no retries, every 0.1 s
    probe_before = [p for p in probes if p.t_end + offset < t1 and p.status == "ok"]
    probe_after = [p for p in probes if p.t_end + offset >= t1]
    probe_fail = first(p for p in probe_after if p.status != "ok")
    probe_back = first(
        p
        for p in probe_after
        if p.status == "ok" and probe_fail and p.t_start >= probe_fail.t_start
    )
    probe_last_ok = max((p.t_end + offset for p in probe_before), default=None)
    probe_back_at = probe_back.t_end + offset if probe_back else None
    return {
        "t1_utc": datetime.fromtimestamp(t1, UTC).isoformat(timespec="milliseconds"),
        "kill_source": source,
        "kills_s": [rel(t) for t in sorted(deaths)],
        "torn_down_s": [rel(t) for t in sorted(torn_down) if t >= t1],
        "restarts_s": [rel(t) for t in sorted(starts)],
        "last_write_ok_before_kill_s": rel(last_ok_before),
        "pre_vote_s": rel(pre_vote["_t"]) if pre_vote else None,
        "election_s": rel(election["_t"]) if election else None,
        "leader_elected": (
            {
                "s": rel(elected["_t"]),
                "node": node_of(elected.get("component", "")),
                "term": elected.get("term"),
            }
            if elected
            else None
        ),
        "gateways_learned_s": sorted(
            {node_of(d.get("component", "")): rel(d["_t"]) for d in learned}.items()
        ),
        "first_write_failed": (
            {
                "started_s": rel(first_fail.t_start + offset),
                "status": first_fail.write,
                "attempts": first_fail.write_attempts,
            }
            if first_fail
            else None
        ),
        "first_write_ok_again": (
            {
                "started_s": rel(first_ok_back.t_start + offset),
                "answered_s": rel(back_at),
                "ms": round(first_ok_back.write_ms, 1),
                "attempts": first_ok_back.write_attempts,
            }
            if first_ok_back
            else None
        ),
        "client_write_gap_s": (
            round(back_at - last_ok_before, 3) if back_at and last_ok_before else None
        ),
        "first_commit_in_shard": (
            {
                "s": rel(committed["_t"]),
                "node": node_of(committed.get("component", "")),
                "term": committed.get("term"),
                "seq": committed.get("seq"),
            }
            if committed
            else None
        ),
        "probe": {
            "writes": len(probes),
            "last_ok_before_kill_s": rel(probe_last_ok),
            "first_failed_s": rel(probe_fail.t_start + offset) if probe_fail else None,
            "first_ok_again_s": rel(probe_back_at),
            "gap_s": (
                round(probe_back_at - probe_last_ok, 3) if probe_back_at and probe_last_ok else None
            ),
            "failed_by_status": dict(Counter(p.status for p in probe_after if p.status != "ok")),
        },
        "writes_in_window": {
            "total": len(window),
            "ok": len(window) - len(failed),
            "failed_by_status": dict(Counter(p.write for p in failed)),
            "unknown_outcome": sum(
                1 for p in failed if p.write in ("deadline_exceeded", "client_timeout")
            ),
        },
        "reads_while_writes_fail": {  # the search of section 4 with the last confirmed token
            "tried": len(reads_down),
            "answered": len(reads_ok),
            "partial": sum(1 for p in reads_ok if p.partial),
            "min_coverage": min(
                (p.coverage for p in reads_ok if p.coverage is not None), default=None
            ),
            "missing_reasons": dict(Counter(m.get("reason") for p in reads_ok for m in p.missing)),
            "shard_s_status": dict(Counter((p.shard_s or {}).get("status") for p in reads_ok)),
            "errors": dict(Counter(p.search for p in reads_down if p.search != "ok")),
        },
        "searches_in_window": {
            "answered": len(searches),
            "partial": sum(1 for p in searches if p.partial),
            "found_own_write": sum(1 for p in searches if p.hits_own),
            "own_token": sum(1 for p in searches if p.search_token == "own"),
        },
        "storage_restarted": {
            node: (
                {
                    "s": rel(d["_t"]),
                    "recovered_entries": d.get("recovered_entries"),
                    "recovery_ms": d.get("recovery_ms"),
                }
                if d
                else None
            )
            for node, d in restarted.items()
        },
        "replicas_ready_again": len(ready),
        "all_ready_s": rel(t3),
    }


def timeline_md(tl: dict[str, Any], shard: int, victims: Sequence[str]) -> str:
    w, r = tl["writes_in_window"], tl["reads_while_writes_fail"]
    commit, probe = tl["first_commit_in_shard"] or {}, tl["probe"]
    elected = tl["leader_elected"] or {}
    back = tl["first_write_ok_again"] or {}
    failed = tl["first_write_failed"] or {}
    restarted = "; ".join(
        f"{n}: {v['s']} s, {v['recovered_entries']} entradas en {v['recovery_ms']} ms"
        for n, v in tl["storage_restarted"].items()
        if v
    )
    learned = ", ".join(f"{n} {t} s" for n, t in tl["gateways_learned_s"])
    rows = [
        ("Última escritura confirmada antes del fallo", tl["last_write_ok_before_kill_s"]),
        (f"Mueren {', '.join(victims)} (SIGKILL)", tl["kills_s"]),
        ("Docker termina de desmontar los contenedores (`die`)", tl["torn_down_s"]),
        (
            "Primera escritura que falla",
            f"empezó a {failed.get('started_s')} s: {failed.get('status')}",
        ),
        (f"Pre-voto en s{shard}", tl["pre_vote_s"]),
        (f"Elección en s{shard}", tl["election_s"]),
        (
            f"Líder nuevo de s{shard}",
            f"{elected.get('node')} (término {elected.get('term')}) a {elected.get('s')} s",
        ),
        ("Gateways que aprenden el líder nuevo", learned or None),
        (
            f"Primera escritura comprometida en s{shard} (`write.committed`)",
            (
                f"{commit.get('node')}, término {commit.get('term')}, seq {commit.get('seq')}, "
                f"a {commit.get('s')} s"
            ),
        ),
        (
            "Sonda (un gateway vivo, sin reintentos): última confirmada antes / primera de nuevo",
            f"{probe.get('last_ok_before_kill_s')} s / {probe.get('first_ok_again_s')} s",
        ),
        (
            "Cliente con los 5 gateways: primera escritura confirmada de nuevo",
            f"empezó a {back.get('started_s')} s, respondida a {back.get('answered_s')} s",
        ),
        ("Vuelven los contenedores (`start` de Docker)", tl["restarts_s"]),
        ("Proceso storage arrancado (log leído del disco)", restarted or None),
        ("Todas sus réplicas listas otra vez", tl["all_ready_s"]),
    ]
    lines = [
        f"Fuente de los instantes del fallo: {tl['kill_source']}.",
        "",
        "| Evento | Δt desde la primera muerte (s) |",
        "|---|---|",
    ]
    lines += [f"| {name} | {value} |" for name, value in rows]
    lines += [
        "",
        f"Hueco de escrituras: sonda {probe.get('gap_s')} s "
        f"(fallos {probe.get('failed_by_status')}); "
        f"cliente con los 5 gateways {tl['client_write_gap_s']} s.",
        f"Escrituras respondidas tras la primera muerte: {w['total']}, confirmadas {w['ok']}, "
        f"fallidas {w['failed_by_status']} (resultado desconocido: {w['unknown_outcome']}).",
        f"Búsquedas mientras las escrituras fallaban (último token confirmado): {r['tried']}, "
        f"respondidas {r['answered']}, parciales {r['partial']}, cobertura mínima "
        f"{r['min_coverage']}, shard s{shard} {r['shard_s_status']}, motivos de ausencia "
        f"{r['missing_reasons']}, errores {r['errors']}.",
    ]
    return "\n".join(lines) + "\n"


# ───────────────────────────── main ─────────────────────────────


def run(args: argparse.Namespace) -> int:
    out: Path = args.out
    client_dir = out / "client"
    client_dir.mkdir(parents=True, exist_ok=True)
    history = client_dir / "history-pairs.jsonl"
    rng = random.Random(args.seed)

    status = admin_status()
    if not all_ready(status, args.num_shards):
        print(
            "the cluster is not ready (every replica ready, one leader per shard)", file=sys.stderr
        )
        return 1
    leader = leader_of(status, args.shard)
    assert leader is not None
    others = [n for n in NODES if n != leader]
    victims = [leader, *rng.sample(others, args.nodes - 1)]
    offset, offset_error = clock_offset_s()
    ids = ids_in_shard(args.shard, args.max_pairs, args.num_shards)
    (out / "status_before.json").write_text(json.dumps(status, indent=2) + "\n", "utf-8")

    pairs: list[Pair] = []
    stop = threading.Event()
    client = DVSClient(GATEWAYS, "dev-key-rw", timeout=5.0, history_path=str(history))

    def loop() -> None:
        with client:
            for i in range(args.seed_n):  # background data, as in section 4
                meta = {"lang": rng.choice(["es", "en"]), "price": rng.randint(1, 200)}
                vec = [round(rng.uniform(-1, 1), 4) for _ in range(128)]
                client.upsert("demo", f"seed-{i:03d}", vec, meta)
            last_token: dict[str, int] | None = None
            for i, vid in enumerate(ids):
                if stop.is_set():
                    break
                begin = time.monotonic()
                pair = one_pair(client, history, i, vid, rng, last_token)
                pairs.append(pair)
                last_token = pair.token or last_token
                time.sleep(max(0.0, args.period_s - (time.monotonic() - begin)))

    listener = DockerEvents()  # before any fault: the daemon forgets old events
    survivor = next(n for n in NODES if n not in victims)
    probe_url = f"http://127.0.0.1:{8081 + NODES.index(survivor)}"
    probes: list[Probe] = []

    def probing() -> None:
        probes.extend(
            write_probe(
                probe_url,
                client_dir / "history-probe.jsonl",
                ids_in_shard(args.shard, args.max_pairs * 3, args.num_shards, prefix="probe"),
                args.probe_period_s,
                stop,
            )
        )

    prober = threading.Thread(target=probing, name="probe")
    worker = threading.Thread(target=loop, name="pairs")
    worker.start()
    prober.start()
    time.sleep(args.warmup_s)
    faults = [f"node-kill:{n}" for n in victims]
    injector = [
        sys.executable,
        "-m",
        "experiments.faults_native",
        "--run-dir",
        str(args.run),
        "run",
        *(x for f in faults for x in ("--fault", f)),
        "--duration-seconds",
        str(args.down_s),
    ]
    if args.nodes > 2:
        injector.append("--beyond-tolerance")
    done = subprocess.run(injector, capture_output=True, text=True)
    (out / "injector.txt").write_text(done.stdout + done.stderr, "utf-8")
    deadline = time.monotonic() + args.ready_timeout_s
    while time.monotonic() < deadline:  # every replica of the restarted nodes ready again
        try:
            if all_ready(admin_status(), args.num_shards):
                break
        except ClientError:
            pass
        time.sleep(0.5)
    time.sleep(args.tail_s)
    stop.set()
    worker.join()
    prober.join()

    probe_history = client_dir / "history-probe.jsonl"
    probe_ids = [json.loads(x)["id"] for x in probe_history.read_text("utf-8").splitlines()]
    with DVSClient(GATEWAYS, "dev-key-rw", timeout=5.0, history_path=str(history)) as reader:
        # final strong reads of every id written: the checker's lost-write check
        for vid in [p.id for p in pairs] + sorted(set(probe_ids)):
            for _ in range(5):
                try:
                    reader.get("demo", vid, consistency="strong")
                    break
                except APIError as exc:
                    if exc.error_code == "not_found":
                        break
                    time.sleep(0.5)
                except ClientError:
                    time.sleep(0.5)

    time.sleep(1.0)  # the processes have written their last lines
    logs = load_logs(args.run / "logs")
    journal = [json.loads(x) for x in (args.run / "faults.jsonl").read_text("utf-8").splitlines()]
    docker = listener.stop()
    (out / "docker_events.json").write_text(json.dumps(docker, indent=2) + "\n", "utf-8")
    tl = timeline(pairs, logs, journal, args.shard, victims, offset, docker, probes)
    report = check_histories([client_dir])
    summary = {
        "shard": args.shard,
        "leader_before": leader,
        "victims": victims,
        "beyond_tolerance": args.nodes > 2,
        "clock_offset_s": round(offset, 4),
        "clock_offset_uncertainty_s": round(offset_error, 4),
        "pairs": len(pairs),
        "probe_gateway": probe_url,
        "probe_period_s": args.probe_period_s,
        "period_s": args.period_s,
        "down_s": args.down_s,
        "injector_exit": done.returncode,
        "timeline": tl,
        "checker": {
            k: report[k] for k in ("writes", "reads", "violations", "total_violations", "ok")
        },
    }
    (out / "pairs.jsonl").write_text("".join(json.dumps(asdict(p)) + "\n" for p in pairs), "utf-8")
    (out / "probes.jsonl").write_text(
        "".join(json.dumps(asdict(p)) + "\n" for p in probes), "utf-8"
    )
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", "utf-8")
    (out / "timeline.md").write_text(timeline_md(tl, args.shard, victims), "utf-8")
    (out / "status_after.json").write_text(json.dumps(admin_status(), indent=2) + "\n", "utf-8")
    print(json.dumps(summary, indent=2))
    return 0 if report["ok"] else 1


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    p.add_argument("--run", type=Path, required=True, help="runs/<run>: logs/ and faults.jsonl")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--shard", type=int, default=3, help="the shard of the pairs (s)")
    p.add_argument("--nodes", type=int, default=2, help="nodes killed; 3 = beyond tolerance")
    p.add_argument("--num-shards", type=int, default=8)
    p.add_argument("--period-s", type=float, default=0.25, help="one pair every so often")
    p.add_argument("--probe-period-s", type=float, default=0.1, help="one probe write every")
    p.add_argument("--warmup-s", type=float, default=8.0)
    p.add_argument("--down-s", type=float, default=15.0)
    p.add_argument("--tail-s", type=float, default=5.0)
    p.add_argument("--ready-timeout-s", type=float, default=120.0)
    p.add_argument("--seed-n", type=int, default=40)
    p.add_argument("--max-pairs", type=int, default=2000)
    p.add_argument("--seed", type=int, default=9)
    args = p.parse_args(argv)
    if not 2 <= args.nodes <= 3:
        p.error("--nodes must be 2 (the guarantee) or 3 (beyond it)")
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
