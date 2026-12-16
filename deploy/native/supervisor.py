"""Supervisor of one native node (one container): `python deploy/native/supervisor.py`.

It starts the node's two processes (agreement A6) and keeps them running:
- storage: `python -m dvs.native.node` (the Raft node, the default), or the fake storage
  (`python -m tools.fake_cluster --node-id $DVS_NODE_ID`) when DVS_STORAGE_IMPL=fake, to try the
  gateway without Raft;
- gateway: `uvicorn dvs.api.main_native:app` on 0.0.0.0:8080 ($DVS_GATEWAY_PORT).

Each process's pid is written to $DVS_PID_DIR/<name>.pid (default /run/dvs, agreement A1), so a
fault can `kill -9` exactly one of them. A process that dies is started again after a pause that
grows 0.5 s, 1 s, 2 s... up to 5 s, and goes back to 0.5 s once a run lasted 10 s. An exit code
that a restart cannot fix is not retried: storage 2 (bad configuration) and 3 (corrupt log: the
node must not come back empty, since an empty replica could vote). The other process keeps
running and the container reports unhealthy.

SIGTERM / SIGINT (docker stop): no more restarts; SIGTERM to both processes, SIGKILL after 10 s.
Logs: JSON lines (dvs.obs), also in $DVS_RUN_DIR/logs/supervisor-<node>-<pid>.jsonl (every
container runs its supervisor with the same pid, so the node tells the files apart).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import sys
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

log = logging.getLogger("dvs.supervisor")

EXIT_CONFIG = 2  # same meaning as the storage process's exit code 2
STORAGE_FATAL = frozenset({2, 3})  # dvs.native.node: bad configuration, corrupt log


@dataclass(frozen=True, slots=True)
class Program:
    name: str
    command: tuple[str, ...]
    fatal_exit_codes: frozenset[int] = frozenset()


@dataclass(frozen=True, slots=True)
class RestartPolicy:
    first_delay_s: float = 0.5
    max_delay_s: float = 5.0
    stable_after_s: float = 10.0  # a run this long resets the pause

    def next_delay(self, previous: float | None, uptime_s: float) -> float:
        if previous is None or uptime_s >= self.stable_after_s:
            return self.first_delay_s
        return min(self.max_delay_s, previous * 2)


def programs_from_env(env: Mapping[str, str]) -> list[Program]:
    """The node's two programs, from DVS_NODE_ID, DVS_STORAGE_IMPL and DVS_GATEWAY_PORT."""
    node = env.get("DVS_NODE_ID", "")
    if not node:
        raise ValueError("DVS_NODE_ID is required")
    impl = env.get("DVS_STORAGE_IMPL", "real")
    python = sys.executable
    if impl == "fake":
        storage = Program("storage", (python, "-m", "tools.fake_cluster", "--node-id", node))
    elif impl == "real":
        storage = Program("storage", (python, "-m", "dvs.native.node"), STORAGE_FATAL)
    else:
        raise ValueError(f"DVS_STORAGE_IMPL must be 'fake' or 'real', not {impl!r}")
    port = env.get("DVS_GATEWAY_PORT", "8080")
    gateway = Program(
        "gateway",
        (python, "-m", "uvicorn", "dvs.api.main_native:app", "--host", "0.0.0.0", "--port", port),
    )
    return [storage, gateway]


@dataclass
class Supervisor:
    programs: Sequence[Program]
    pid_dir: Path
    policy: RestartPolicy = field(default_factory=RestartPolicy)
    stop_timeout_s: float = 10.0
    starts: Counter[str] = field(default_factory=Counter)  # runs started, per program
    given_up: set[str] = field(default_factory=set)  # programs not restarted (fatal exit code)
    _stopping: asyncio.Event = field(default_factory=asyncio.Event, init=False, repr=False)

    def stop(self) -> None:
        """Stop restarting, end both processes and return from run()."""
        self._stopping.set()

    async def run(self) -> None:
        self.pid_dir.mkdir(parents=True, exist_ok=True)
        names = [p.name for p in self.programs]
        log.info("supervisor started", extra={"event": "supervisor.started", "programs": names})
        await asyncio.gather(*(self._keep(p) for p in self.programs))
        await self._stopping.wait()  # a program given up leaves the container up, unhealthy
        log.info("supervisor stopped", extra={"event": "supervisor.stopped"})

    async def _keep(self, program: Program) -> None:
        delay: float | None = None
        while not self._stopping.is_set():
            started = time.monotonic()
            code = await self._run_once(program)
            uptime = time.monotonic() - started
            if self._stopping.is_set():
                return
            fields = {"program": program.name, "exit_code": code, "uptime_s": round(uptime, 3)}
            if code is not None and code in program.fatal_exit_codes:
                log.error(
                    "process exited with a code a restart cannot fix: not restarted",
                    extra={"event": "process.given_up", **fields},
                )
                self.given_up.add(program.name)
                return
            delay = self.policy.next_delay(delay, uptime)
            log.warning(
                "process exited: restart",
                extra={"event": "process.restart", "delay_s": delay, **fields},
            )
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stopping.wait(), delay)

    async def _run_once(self, program: Program) -> int | None:
        """Run the program until it exits (its exit code) or the supervisor stops."""
        try:
            process = await asyncio.create_subprocess_exec(*program.command)
        except OSError as e:
            log.error("cannot start process", extra={"event": "process.error", "error": str(e)})
            return None
        self.starts[program.name] += 1
        pid_file = self.pid_dir / f"{program.name}.pid"
        _write_atomically(pid_file, f"{process.pid}\n")
        log.info(
            "process started",
            extra={"event": "process.started", "program": program.name, "child_pid": process.pid},
        )
        exited = asyncio.create_task(process.wait())
        stopping = asyncio.create_task(self._stopping.wait())
        try:
            await asyncio.wait({exited, stopping}, return_when=asyncio.FIRST_COMPLETED)
            if not exited.done():  # stopping: SIGTERM, then SIGKILL
                with contextlib.suppress(ProcessLookupError):
                    process.terminate()
                done, _ = await asyncio.wait({exited}, timeout=self.stop_timeout_s)
                if not done:
                    with contextlib.suppress(ProcessLookupError):
                        process.kill()
            return await exited
        finally:
            stopping.cancel()
            with contextlib.suppress(FileNotFoundError):
                pid_file.unlink()


def _write_atomically(path: Path, text: str) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


async def _serve(supervisor: Supervisor) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):  # Windows (development only)
            loop.add_signal_handler(sig, supervisor.stop)
    await supervisor.run()


def main() -> int:
    from dvs.obs import setup_logging

    setup_logging(f"supervisor-{os.environ.get('DVS_NODE_ID') or 'unknown'}")
    try:
        programs = programs_from_env(os.environ)
    except ValueError as e:
        log.error("bad configuration", extra={"event": "supervisor.config_error", "error": str(e)})
        return EXIT_CONFIG
    supervisor = Supervisor(programs, Path(os.environ.get("DVS_PID_DIR", "/run/dvs")))
    asyncio.run(_serve(supervisor))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
