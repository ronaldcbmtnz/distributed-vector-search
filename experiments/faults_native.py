"""Fault injector of the phase 2 cluster (Compose project `dvs-f2`, nodes n1..n5; agreement A9).

A fault is written `KIND:TARGET[;key=value]...`:

| Kind | Target (parameters) | Effect → recovery |
|---|---|---|
| `node-kill` | node | `docker kill` (both processes die) → `docker start`, same volume |
| `node-pause` | node | `docker pause` (the node freezes) → `docker unpause` |
| `proc-kill` | node`/storage` or node`/gateway` | `kill -9` by pidfile → the supervisor |
| `proc-pause` | node`/storage` or node`/gateway` | `SIGSTOP` by pidfile (frozen) → `SIGCONT` |
| `netem` | node (`delay_ms`, `loss_pct`, `scope`) | `tc netem` on eth0 → qdisc removed |
| `partition` | `n1,n2\\|n3,n4,n5` | iptables DROP between groups → rules removed |
| `native-delay` | node or `all` (`ms`, `shards`, `ops`, `mode`) | InjectDelay → ClearFaults |

A node is `n1`..`n5`, or a role resolved when the fault starts: `leader:s0` (the leader of shard
0), `follower:s0` (its first ready follower), `leader:most` (the node that leads the most shards)
or `idle:1`, `idle:2` (the first, the second ready node that leads nothing). Lists inside a
parameter use `+` (`shards=0+1`).

`netem` slows what leaves the node. `scope=all` (the default) delays everything, the replies of
its gateway to the clients too; `scope=cluster` delays only what goes to the rest of the cluster
(consensus, its storage's replies, its gateway's calls to the other storages) and lets the
gateway's replies (TCP source port 8080) through: a slow node seen by its peers, with the client
to gateway leg healthy, as G8 assumes (RJ-12). Calls from a gateway to its own storage go through
`lo`, never delayed.

`proc-pause` is the one process that is neither dead nor answering: the kernel keeps its sockets
open, so callers get no connection error and only their deadlines end the calls, and the
supervisor does not restart it. On `SIGCONT` it resumes with the state it had, for example as the
leader of a term that is already over.

Several faults given together start at the same time (two simultaneous faults in one command).
More than 2 failed components (a node, a process, or each node outside the largest group of a
partition) are refused: Raft with 5 replicas tolerates 2. `--beyond-tolerance` allows more, to
show what happens past the guarantee. netem and native-delay slow components down; they do not
count as failed.

Every step goes to `<run_dir>/faults.jsonl` (monotonic and wall clock); after a recovery the
injector waits until the 5 nodes are healthy and every gateway sees a ready replica of each shard.

    python -m experiments.faults_native --run-dir runs/x info
    python -m experiments.faults_native --run-dir runs/x run --fault proc-kill:leader:s0/storage \\
        --fault node-kill:n4 --duration-seconds 10
    python -m experiments.faults_native --run-dir runs/x heal     # emergency cleanup
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = ROOT / "deploy" / "native" / "docker-compose.yml"
PROJECT = "dvs-f2"
NETWORK = f"{PROJECT}_dvs"
NODES = ("n1", "n2", "n3", "n4", "n5")
PROCESSES = ("storage", "gateway")
KINDS = (
    "node-kill",
    "node-pause",
    "proc-kill",
    "proc-pause",
    "netem",
    "partition",
    "native-delay",
)
PROCESS_FAULTS = ("proc-kill", "proc-pause")  # target NODE/storage or NODE/gateway
TOLERANCE = 2  # failed components that Raft with 5 replicas tolerates
NETEM_HANDLE = "7e57:"
NETEM_PARAMS = ("delay_ms", "loss_pct", "scope")
NETEM_SCOPES = ("all", "cluster")
GATEWAY_PORT = 8080  # inside the container (agreement A1): scope=cluster spares its replies
CHAIN = "DVS-PARTITION"
GATEWAYS = {node: f"http://127.0.0.1:{8080 + i}" for i, node in enumerate(NODES, start=1)}
IDLE_ROLE = re.compile(r"idle:[1-9]")  # the Nth node that leads nothing

Runner = Callable[[Sequence[str], float], str]
Probe = Callable[[str, Mapping[str, str]], tuple[int, Any] | None]


class FaultError(RuntimeError):
    """A fault was refused, unavailable or could not be recovered."""


@dataclass(frozen=True, slots=True)
class Fault:
    kind: str
    target: str
    params: tuple[tuple[str, str], ...] = ()

    def param(self, key: str, default: str | None = None) -> str | None:
        return dict(self.params).get(key, default)

    def __str__(self) -> str:
        extra = "".join(f";{k}={v}" for k, v in self.params)
        return f"{self.kind}:{self.target}{extra}"


def parse_fault(text: str) -> Fault:
    """`KIND:TARGET[;key=value]...` → Fault (syntax only; targets are resolved later)."""
    head, *pairs = text.strip().split(";")
    kind, sep, target = head.partition(":")
    if not sep or kind not in KINDS or not target:
        raise FaultError(f"bad fault {text!r}: expected KIND:TARGET with KIND in {KINDS}")
    params: list[tuple[str, str]] = []
    for pair in pairs:
        key, eq, value = pair.partition("=")
        if not eq or not key or not value:
            raise FaultError(f"bad parameter {pair!r} in {text!r}: expected key=value")
        params.append((key.strip(), value.strip()))
    return Fault(kind, target.strip(), tuple(params))


def _run_subprocess(args: Sequence[str], timeout_s: float) -> str:
    try:
        result = subprocess.run(
            list(args), cwd=ROOT, capture_output=True, text=True, check=False, timeout=timeout_s
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise FaultError(f"command unavailable or timed out: {' '.join(args[:3])}") from exc
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()[-800:]
        raise FaultError(f"command failed ({result.returncode}): {detail or args[0]}")
    return result.stdout.strip()


def _http_get(url: str, headers: Mapping[str, str]) -> tuple[int, Any] | None:
    """(status, JSON body or None), or None if nothing answered."""
    request = urllib.request.Request(url, headers=dict(headers))
    try:
        with urllib.request.urlopen(request, timeout=3) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as exc:
        return exc.code, None
    except (urllib.error.URLError, OSError, ValueError):
        return None


@dataclass
class NativeFaultController:
    run_dir: Path
    runner: Runner = _run_subprocess
    probe: Probe = _http_get
    command_timeout_s: float = 30.0
    health_timeout_s: float = 180.0
    admin_key: str = field(default_factory=lambda: os.environ.get("DVS_ADMIN_KEY", "dev-admin"))
    sleep: Callable[[float], None] = time.sleep

    def __post_init__(self) -> None:
        self.run_dir = Path(self.run_dir).resolve()
        runs_root = (ROOT / "runs").resolve()
        if not self.run_dir.is_relative_to(runs_root):
            raise FaultError(f"fault evidence must be written under {runs_root}")
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.journal = self.run_dir / "faults.jsonl"

    # ───────────────────────────── cluster facts ─────────────────────────────

    def _run(self, *args: str, timeout_s: float | None = None) -> str:
        return self.runner(args, self.command_timeout_s if timeout_s is None else timeout_s)

    def _compose(self, *args: str) -> list[str]:
        return ["docker", "compose", "--project-name", PROJECT, "--file", str(COMPOSE_FILE), *args]

    def container(self, node: str, *, require_running: bool = True) -> tuple[str, dict[str, Any]]:
        """The node's container id and its inspect data, after checking its Compose labels."""
        if node not in NODES:
            raise FaultError(f"unknown node {node!r}")
        ids = [i for i in self._run(*self._compose("ps", "--all", "--quiet", node)).split() if i]
        if len(ids) != 1:
            raise FaultError(f"expected one container for {node}, found {len(ids)}")
        info = self._inspect(ids[0])
        labels = info.get("Config", {}).get("Labels") or {}
        if (
            labels.get("com.docker.compose.project") != PROJECT
            or labels.get("com.docker.compose.service") != node
        ):
            raise FaultError(f"container of {node} is outside the {PROJECT} Compose project")
        if require_running and info.get("State", {}).get("Status") != "running":
            raise FaultError(f"{node} is not running")
        return ids[0], info

    def _inspect(self, container_id: str) -> dict[str, Any]:
        try:
            items = json.loads(self._run("docker", "inspect", container_id))
        except json.JSONDecodeError as exc:
            raise FaultError("docker inspect returned malformed data") from exc
        if not isinstance(items, list) or not items or not isinstance(items[0], dict):
            raise FaultError("docker inspect returned malformed data")
        return items[0]

    def _ip(self, info: dict[str, Any]) -> str:
        ip = (info.get("NetworkSettings", {}).get("Networks", {}).get(NETWORK) or {}).get(
            "IPAddress"
        )
        if not ip:
            raise FaultError(f"container {info.get('Name')} has no address on {NETWORK}")
        return str(ip)

    def admin_status(self) -> dict[str, Any]:
        """`/v1/admin/status` from the first gateway that answers."""
        headers = {"Authorization": f"Bearer {self.admin_key}"}
        for url in GATEWAYS.values():
            answer = self.probe(f"{url}/v1/admin/status", headers)
            if answer is not None and answer[0] == 200 and isinstance(answer[1], dict):
                return answer[1]
        raise FaultError("no gateway answered /v1/admin/status")

    def resolve_node(self, target: str, status: dict[str, Any] | None = None) -> str:
        """`n3`, or a role (`leader:sN`, `follower:sN`, `leader:most`, `idle:N`) resolved from the
        current admin status."""
        if target in NODES:
            return target
        if target == "leader:most" or IDLE_ROLE.fullmatch(target):
            ranked = nodes_by_leadership((status or self.admin_status()).get("replicas", []))
            if target == "leader:most":
                if not ranked or ranked[0][1] == 0:
                    raise FaultError("no shard has a ready leader right now")
                return ranked[0][0]
            idle = sorted(node for node, led in ranked if led == 0)
            wanted = int(target.partition(":")[2])
            if len(idle) < wanted:
                raise FaultError(f"{target}: only {len(idle)} ready nodes lead nothing right now")
            return idle[wanted - 1]
        role, sep, shard_text = target.partition(":s")
        if role not in ("leader", "follower") or not sep or not shard_text.isdigit():
            raise FaultError(
                f"bad node {target!r}: expected n1..n5, leader:sN, follower:sN, leader:most or "
                "idle:N"
            )
        shard = int(shard_text)
        replicas = (status or self.admin_status()).get("replicas", [])
        chosen = sorted(
            str(r["node_id"])
            for r in replicas
            if r.get("shard") == shard and r.get("role") == role and r.get("ready") is True
        )
        if not chosen:
            raise FaultError(f"shard {shard} has no ready {role} right now")
        return chosen[0]

    # ───────────────────────────── planning ─────────────────────────────

    def plan(self, faults: Sequence[Fault], *, beyond_tolerance: bool = False) -> list[Fault]:
        """Resolve role targets, refuse overlaps, and refuse more than 2 failed components."""
        status: dict[str, Any] | None = None
        resolved: list[Fault] = []
        for fault in faults:
            target = fault.target
            if fault.kind in ("node-kill", "node-pause", "netem", "native-delay", *PROCESS_FAULTS):
                node_part, slash, process = (
                    target.rpartition("/")
                    if "/" in target
                    else (
                        target,
                        "",
                        "",
                    )
                )
                if fault.kind in PROCESS_FAULTS and process not in PROCESSES:
                    raise FaultError(f"{fault.kind} needs NODE/storage or NODE/gateway: {target!r}")
                if fault.kind not in PROCESS_FAULTS and slash:
                    raise FaultError(f"{fault.kind} takes a node, not a process: {target!r}")
                if not (fault.kind == "native-delay" and node_part == "all"):
                    if node_part not in NODES and status is None:
                        status = self.admin_status()
                    node_part = self.resolve_node(node_part, status)
                target = f"{node_part}/{process}" if fault.kind in PROCESS_FAULTS else node_part
            elif fault.kind == "partition":
                groups = _groups(target)
                target = "|".join(",".join(g) for g in groups)
            resolved.append(Fault(fault.kind, target, fault.params))
        _check_overlaps(resolved)
        failed = failed_components(resolved)
        if len(failed) > TOLERANCE and not beyond_tolerance:
            raise FaultError(
                f"{len(failed)} failed components ({', '.join(sorted(failed))}): more than the "
                f"{TOLERANCE} the system tolerates; use --beyond-tolerance to do it on purpose"
            )
        return resolved

    # ───────────────────────────── apply / recover ─────────────────────────────

    def apply(self, fault: Fault) -> dict[str, Any]:
        """Apply one planned fault; returns the token that recovers it."""
        token: dict[str, Any] = {"fault": str(fault), "kind": fault.kind, "target": fault.target}
        self._record("fault_requested", token)
        try:
            if fault.kind in ("node-kill", "node-pause"):
                container_id, _ = self.container(fault.target)
                verb = ["kill", "--signal", "KILL"] if fault.kind == "node-kill" else ["pause"]
                self._run("docker", *verb, container_id)
                token["container_id"] = container_id
            elif fault.kind in PROCESS_FAULTS:
                node, _, process = fault.target.partition("/")
                container_id, _ = self.container(node)
                pid = self._pid(container_id, node, process)
                signal = "-9" if fault.kind == "proc-kill" else "-STOP"
                self._run("docker", "exec", "--user", "0", container_id, "kill", signal, str(pid))
                token.update({"container_id": container_id, "pid": pid})
            elif fault.kind == "netem":
                container_id, _ = self.container(fault.target)
                self._netem_add(container_id, fault)
                token["container_id"] = container_id
            elif fault.kind == "partition":
                token["containers"] = self._partition(_groups(fault.target))
            elif fault.kind == "native-delay":
                nodes = list(NODES) if fault.target == "all" else [fault.target]
                args = _delay_args(fault)
                token["containers"] = {}
                for node in nodes:
                    container_id, _ = self.container(node)
                    self._run(
                        "docker",
                        "exec",
                        container_id,
                        "python",
                        "-m",
                        "dvs.native.faults",
                        "delay",
                        *args,
                    )
                    token["containers"][node] = container_id
            else:
                raise FaultError(f"unsupported fault kind {fault.kind!r}")
        except Exception as exc:
            self._record("fault_failed", {**token, "error": f"{type(exc).__name__}: {exc}"})
            raise
        self._record("fault_applied", token)
        return token

    def recover(self, token: dict[str, Any]) -> None:
        """Undo one applied fault (without waiting for the cluster: see recover_all)."""
        kind = token["kind"]
        try:
            if kind == "node-kill":
                self._run("docker", "start", token["container_id"])
            elif kind == "node-pause":
                self._run("docker", "unpause", token["container_id"])
            elif kind == "proc-kill":
                self._wait_new_pid(token)
            elif kind == "proc-pause":
                self._resume(token)
            elif kind == "netem":
                self._netem_del(token["container_id"])
            elif kind == "partition":
                for container_id in token["containers"]:
                    self._run(
                        "docker", "exec", "--user", "0", container_id, "sh", "-c", _HEAL_SCRIPT
                    )
            elif kind == "native-delay":
                for container_id in token["containers"].values():
                    self._run(
                        "docker", "exec", container_id, "python", "-m", "dvs.native.faults", "clear"
                    )
            else:
                raise FaultError(f"cannot recover unknown fault kind {kind!r}")
        except Exception as exc:
            self._record(
                "fault_recovery_failed", {**token, "error": f"{type(exc).__name__}: {exc}"}
            )
            raise
        self._record("fault_recovered", token)

    def apply_all(
        self, faults: Sequence[Fault], *, beyond_tolerance: bool = False
    ) -> list[dict[str, Any]]:
        """Plan, then apply every fault at the same time. If one fails, undo the others."""
        planned = self.plan(faults, beyond_tolerance=beyond_tolerance)
        self._record("faults_started", {"faults": [str(f) for f in planned]})
        with ThreadPoolExecutor(max_workers=len(planned)) as pool:
            futures = [pool.submit(self.apply, fault) for fault in planned]
        tokens, errors = [], []
        for future in futures:
            try:
                tokens.append(future.result())
            except Exception as exc:
                errors.append(exc)
        if errors:
            for token in reversed(tokens):
                try:
                    self.recover(token)
                except Exception:
                    continue
            raise FaultError(f"could not apply every fault: {errors[0]}") from errors[0]
        return tokens

    def recover_all(
        self,
        tokens: Sequence[dict[str, Any]],
        *,
        before_waiting: Callable[[], None] | None = None,
    ) -> None:
        """Undo every fault (last applied first), then wait until the cluster is healthy.

        `before_waiting` runs right after the recovery actions, before that wait (the runner
        measures there how long the nodes take to be ready: container health only refreshes
        every few seconds)."""
        errors = []
        for token in reversed(tokens):
            try:
                self.recover(token)
            except Exception as exc:
                errors.append(exc)
        if errors:
            raise FaultError(f"could not recover every fault: {errors[0]}") from errors[0]
        if before_waiting is not None:
            before_waiting()
        self.wait_healthy()
        self._record("faults_recovered", {"faults": [t["fault"] for t in tokens]})

    def run(
        self, faults: Sequence[Fault], duration_s: float, *, beyond_tolerance: bool = False
    ) -> list[dict[str, Any]]:
        """Apply the faults together, hold them `duration_s`, recover and wait for health."""
        if not 0 < duration_s <= 3600:
            raise FaultError("fault duration must be between 0 and 3600 seconds")
        tokens = self.apply_all(faults, beyond_tolerance=beyond_tolerance)
        try:
            self.sleep(duration_s)
        finally:
            self.recover_all(tokens)
        return tokens

    def heal(self) -> list[str]:
        """Emergency cleanup after an interrupted run: start, unpause and clean every node."""
        done = []
        for node in NODES:
            try:
                container_id, info = self.container(node, require_running=False)
            except FaultError:
                continue
            state = info.get("State", {})
            if state.get("Paused"):
                self._run("docker", "unpause", container_id)
                done.append(f"{node}: unpaused")
            elif state.get("Status") != "running":
                self._run("docker", "start", container_id)
                done.append(f"{node}: started")
            scripts = (
                (_HEAL_SCRIPT, "partition rules"),
                (_NETEM_DEL, "netem"),
                (_CONT_SCRIPT, "paused processes resumed"),
            )
            for script, what in scripts:
                try:
                    self._run("docker", "exec", "--user", "0", container_id, "sh", "-c", script)
                    done.append(f"{node}: {what} removed")
                except FaultError:
                    pass  # nothing to remove
            with contextlib.suppress(FaultError):  # injection disabled, or node not ready yet
                self._run(
                    "docker", "exec", container_id, "python", "-m", "dvs.native.faults", "clear"
                )
        self._record("faults_healed", {"actions": done})
        self.wait_healthy()
        return done

    def wait_healthy(self) -> None:
        """Until the 5 containers are healthy and every gateway answers /v1/health with 200."""
        deadline = time.monotonic() + self.health_timeout_s
        last = "not checked yet"
        while True:
            try:
                for node in NODES:
                    _, info = self.container(node)
                    health = info.get("State", {}).get("Health", {}).get("Status")
                    if health != "healthy":
                        raise FaultError(f"{node} is {health}")
                for node, url in GATEWAYS.items():
                    answer = self.probe(f"{url}/v1/health", {})
                    if answer is None or answer[0] != 200:
                        raise FaultError(f"gateway of {node} not ready")
                return
            except FaultError as exc:
                last = str(exc)
            if time.monotonic() >= deadline:
                raise FaultError(f"cluster not healthy after {self.health_timeout_s:g} s: {last}")
            self.sleep(2.0)

    # ───────────────────────────── helpers ─────────────────────────────

    def _netem_add(self, container_id: str, fault: Fault) -> None:
        unknown = sorted({k for k, _ in fault.params} - set(NETEM_PARAMS))
        if unknown:  # a typo (`scop=cluster`) must not silently delay everything
            raise FaultError(f"netem takes {', '.join(NETEM_PARAMS)}; unknown: {unknown}")
        delay = fault.param("delay_ms")
        loss = fault.param("loss_pct")
        scope = fault.param("scope", "all")
        if delay is None and loss is None:
            raise FaultError("netem needs delay_ms and/or loss_pct")
        if scope not in NETEM_SCOPES:
            raise FaultError(f"netem scope must be one of {NETEM_SCOPES}: {scope!r}")
        rule: list[str] = []
        if delay is not None:
            if not _number_between(delay, 0, 60_000):
                raise FaultError("netem delay_ms must be in (0, 60000]")
            rule += ["delay", f"{float(delay):g}ms"]
        if loss is not None:
            if not _number_between(loss, 0, 100):
                raise FaultError("netem loss_pct must be in (0, 100]")
            rule += ["loss", f"{float(loss):g}%"]
        current = self._run("docker", "exec", container_id, "tc", "qdisc", "show", "dev", "eth0")
        if "netem" in current:
            raise FaultError("eth0 already has a netem qdisc; refusing to replace it")
        if scope == "cluster":
            script = _netem_cluster_script(rule)
            self._run("docker", "exec", "--user", "0", container_id, "sh", "-c", script)
            return
        self._run(
            "docker",
            "exec",
            "--user",
            "0",
            container_id,
            "tc",
            "qdisc",
            "add",
            "dev",
            "eth0",
            "root",
            "handle",
            NETEM_HANDLE,
            "netem",
            *rule,
        )

    def _netem_del(self, container_id: str) -> None:
        current = self._run("docker", "exec", container_id, "tc", "qdisc", "show", "dev", "eth0")
        if NETEM_HANDLE not in current or "netem" not in current:
            raise FaultError("our netem qdisc is gone or changed; refusing a broad cleanup")
        self._run("docker", "exec", "--user", "0", container_id, "sh", "-c", _NETEM_DEL)

    def _partition(self, groups: list[list[str]]) -> list[str]:
        """DROP, in both directions, every packet between nodes of different groups."""
        infos = {node: self.container(node) for group in groups for node in group}
        ips = {node: self._ip(info) for node, (_, info) in infos.items()}
        touched: list[str] = []
        try:
            for i, group in enumerate(groups):
                others = [ips[n] for j, g in enumerate(groups) if j != i for n in g]
                for node in group:
                    container_id = infos[node][0]
                    script = _partition_script(others)
                    self._run("docker", "exec", "--user", "0", container_id, "sh", "-c", script)
                    touched.append(container_id)
        except FaultError:
            for container_id in touched:  # never leave half a partition behind
                try:
                    self._run(
                        "docker", "exec", "--user", "0", container_id, "sh", "-c", _HEAL_SCRIPT
                    )
                except FaultError:
                    continue
            raise
        return touched

    def _pid(self, container_id: str, node: str, process: str) -> int:
        pid_file = f"/run/dvs/{process}.pid"
        pid = self._run("docker", "exec", container_id, "cat", pid_file).strip()
        if not pid.isdigit():
            raise FaultError(f"{node} has no valid {pid_file}")
        return int(pid)

    def _resume(self, token: dict[str, Any]) -> None:
        """SIGCONT to the paused process, if the pidfile still names it.

        A stopped child is not reaped, so the supervisor keeps the same pid; another pid means
        the process was replaced and the run is not what it claims to be."""
        node, _, process = str(token["target"]).partition("/")
        pid = self._pid(token["container_id"], node, process)
        if pid != token["pid"]:
            raise FaultError(f"{node}/{process} is pid {pid}, not the paused {token['pid']}")
        self._run("docker", "exec", "--user", "0", token["container_id"], "kill", "-CONT", str(pid))

    def _wait_new_pid(self, token: dict[str, Any]) -> None:
        """The supervisor restarts a killed process: wait until its pidfile names a new pid."""
        node, _, process = str(token["target"]).partition("/")
        deadline = time.monotonic() + self.health_timeout_s
        while True:
            try:
                pid = self._run(
                    "docker", "exec", token["container_id"], "cat", f"/run/dvs/{process}.pid"
                ).strip()
            except FaultError:
                pid = ""
            if pid.isdigit() and int(pid) != token["pid"]:
                token["new_pid"] = int(pid)
                return
            if time.monotonic() >= deadline:
                raise FaultError(f"the supervisor of {node} did not restart its {process}")
            self.sleep(0.5)

    def _record(self, event: str, data: dict[str, Any]) -> None:
        record = {
            "event": event,
            "ts": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "mono": time.monotonic(),
            **data,
        }
        with self.journal.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")


_HEAL_SCRIPT = (
    f"iptables -D INPUT -j {CHAIN} 2>/dev/null; iptables -D OUTPUT -j {CHAIN} 2>/dev/null; "
    f"iptables -F {CHAIN} 2>/dev/null; iptables -X {CHAIN}"
)
_NETEM_DEL = "tc qdisc del dev eth0 root"


def nodes_by_leadership(replicas: Iterable[Mapping[str, Any]]) -> list[tuple[str, int]]:
    """(node, shards it leads), most first (ties: lowest id), only nodes with every replica ready.

    A node with an unreachable or not ready replica is left out: it is not a healthy target."""
    led: dict[str, int] = {}
    unready: set[str] = set()
    for r in replicas:
        node = str(r.get("node_id") or str(r.get("replica_id", "")).partition("/")[2])
        led[node] = led.get(node, 0) + (r.get("role") == "leader")
        if r.get("ready") is not True:
            unready.add(node)
    ready = [(node, count) for node, count in led.items() if node not in unready]
    return sorted(ready, key=lambda item: (-item[1], item[0]))


def _netem_cluster_script(rule: Sequence[str]) -> str:
    """netem for everything but the gateway's replies to its clients (scope=cluster).

    A `prio` root qdisc whose priomap sends every packet to its third band, where netem sits; a
    u32 filter sends the packets with TCP source port 8080 to the first band, a plain FIFO. Same
    root handle as the plain netem, so `_NETEM_DEL` removes both; a failed step removes the root
    only if it is ours.
    """
    root = NETEM_HANDLE
    band = f"{root.rstrip(':')}:3"
    steps = [
        f"tc qdisc add dev eth0 root handle {root} prio bands 3 priomap {' '.join(['2'] * 16)}",
        f"tc qdisc add dev eth0 parent {band} handle 7e58: netem {' '.join(rule)}",
        f"tc filter add dev eth0 parent {root} protocol ip prio 1 u32"
        f" match ip sport {GATEWAY_PORT} 0xffff flowid {root.rstrip(':')}:1",
    ]
    ours = f"tc qdisc show dev eth0 | grep -q 'prio {root}'"  # never remove someone else's root
    return " && ".join(steps) + f" || {{ {ours} && {_NETEM_DEL}; exit 1; }}"


# SIGCONT to both processes of a node (a no-op for a running one) after an interrupted proc-pause.
_CONT_SCRIPT = "kill -CONT $(cat /run/dvs/storage.pid /run/dvs/gateway.pid)"


def _partition_script(other_ips: Iterable[str]) -> str:
    rules = " && ".join(
        f"iptables -A {CHAIN} -s {ip} -j DROP && iptables -A {CHAIN} -d {ip} -j DROP"
        for ip in other_ips
    )
    return (
        f"iptables -N {CHAIN} && iptables -I INPUT -j {CHAIN} && iptables -I OUTPUT -j {CHAIN}"
        f" && {rules}"
    )


def _groups(target: str) -> list[list[str]]:
    groups = [[n.strip() for n in part.split(",") if n.strip()] for part in target.split("|")]
    flat = [n for g in groups for n in g]
    if len(groups) < 2 or any(not g for g in groups):
        raise FaultError(f"a partition needs two or more groups, like n1,n2|n3,n4,n5: {target!r}")
    if any(n not in NODES for n in flat) or len(flat) != len(set(flat)):
        raise FaultError(f"partition groups must name distinct nodes n1..n5: {target!r}")
    return groups


def _delay_args(fault: Fault) -> list[str]:
    ms = fault.param("ms")
    if ms is None or not ms.isdigit() or not 0 < int(ms) <= 60_000:
        raise FaultError("native-delay needs ms=1..60000")
    args = ["--ms", ms, "--mode", fault.param("mode", "async") or "async"]
    shards = fault.param("shards")
    if shards:
        args += ["--shards", *shards.split("+")]
    ops = fault.param("ops")
    if ops:
        args += ["--ops", *ops.split("+")]
    return args


def _number_between(text: str, low: float, high: float) -> bool:
    try:
        value = float(text)
    except ValueError:
        return False
    return low < value <= high


def failed_components(faults: Iterable[Fault]) -> set[str]:
    """What counts against the tolerance: whole nodes, single processes and, in a partition,
    every node outside its largest group (with 3 groups, `n1|n2|n3,n4,n5` cuts off 2 nodes, not
    just the smallest group). Slowdowns (netem, native-delay) do not count."""
    nodes: set[str] = set()
    processes: set[str] = set()
    for fault in faults:
        if fault.kind in ("node-kill", "node-pause"):
            nodes.add(fault.target)
        elif fault.kind in PROCESS_FAULTS:
            processes.add(fault.target)
        elif fault.kind == "partition":
            groups = _groups(fault.target)
            largest = max(range(len(groups)), key=lambda i: len(groups[i]))
            nodes.update(n for i, g in enumerate(groups) if i != largest for n in g)
    processes = {p for p in processes if p.partition("/")[0] not in nodes}
    return nodes | processes


def _check_overlaps(faults: Sequence[Fault]) -> None:
    whole = [f.target for f in faults if f.kind in ("node-kill", "node-pause")]
    if len(whole) != len(set(whole)):
        raise FaultError("the same node is killed or paused twice")
    for fault in faults:
        node = fault.target.partition("/")[0]
        if fault.kind not in ("node-kill", "node-pause", "partition") and node in whole:
            raise FaultError(f"{fault} acts on {node}, which another fault kills or pauses")
    processes = [f.target for f in faults if f.kind in PROCESS_FAULTS]
    if len(processes) != len(set(processes)):
        raise FaultError("the same process is killed or paused twice")
    if sum(f.kind == "partition" for f in faults) > 1:
        raise FaultError("only one partition at a time")
    netem = [f.target for f in faults if f.kind == "netem"]
    if len(netem) != len(set(netem)):
        raise FaultError("two netem faults on the same node")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Fault injector of the phase 2 cluster (dvs-f2).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(__doc__ or "").split("\n\n", 1)[1],
    )
    parser.add_argument("--run-dir", type=Path, required=True, help="where faults.jsonl goes")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("info", help="containers, addresses and shard leaders")
    run = sub.add_parser("run", help="apply faults together, hold them, recover")
    run.add_argument("--fault", action="append", required=True, help="KIND:TARGET[;k=v] (repeat)")
    run.add_argument("--duration-seconds", type=float, default=10.0)
    run.add_argument(
        "--beyond-tolerance",
        action="store_true",
        help="allow more than 2 failed components (on purpose)",
    )
    sub.add_parser("heal", help="emergency cleanup: start, unpause and clean every node")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        controller = NativeFaultController(args.run_dir)
        if args.command == "info":
            nodes = {}
            for node in NODES:
                container_id, info = controller.container(node, require_running=False)
                nodes[node] = {
                    "container": container_id[:12],
                    "state": info.get("State", {}).get("Status"),
                    "health": info.get("State", {}).get("Health", {}).get("Status"),
                    "ip": (
                        info.get("NetworkSettings", {}).get("Networks", {}).get(NETWORK) or {}
                    ).get("IPAddress"),
                }
            status = controller.admin_status()
            leaders = {
                f"s{r['shard']}": r["node_id"]
                for r in status.get("replicas", [])
                if r.get("role") == "leader"
            }
            print(json.dumps({"nodes": nodes, "leaders": dict(sorted(leaders.items()))}, indent=2))
        elif args.command == "run":
            faults = [parse_fault(text) for text in args.fault]
            tokens = controller.run(
                faults, args.duration_seconds, beyond_tolerance=args.beyond_tolerance
            )
            print(json.dumps({"status": "recovered", "faults": [t["fault"] for t in tokens]}))
        else:
            print(json.dumps({"status": "healed", "actions": controller.heal()}, indent=2))
        return 0
    except FaultError as exc:
        print(f"fault injector refused or failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
