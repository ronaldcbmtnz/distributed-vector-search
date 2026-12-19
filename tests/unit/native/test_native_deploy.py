"""J-13: the node supervisor, the health probe and the Compose of 5 nodes.

The supervisor runs small Python programs that die or hang; the probe talks to one node of the
fake cluster and to a local HTTP server; the Compose, the Dockerfiles and the configuration are
checked against each other without Docker (the image itself is built by `make up-native`).
"""

from __future__ import annotations

import asyncio
import contextlib
import http.server
import importlib.util
import logging
import os
import re
import signal
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import yaml

from dvs.config import load_config
from dvs.native import probe
from tools.fake_cluster import FakeCluster

ROOT = Path(__file__).resolve().parents[3]
NATIVE = ROOT / "deploy" / "native"


def load_script(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"native_{name}", NATIVE / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


sup = load_script("supervisor")
check_cluster = load_script("check_cluster")
FAST = sup.RestartPolicy(first_delay_s=0.05, max_delay_s=0.2, stable_after_s=5.0)


def program(name: str, code: str, fatal: tuple[int, ...] = ()) -> Any:
    return sup.Program(name, (sys.executable, "-c", code), frozenset(fatal))


async def until(condition: Callable[[], bool], timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached in time")
        await asyncio.sleep(0.02)


@contextlib.asynccontextmanager
async def running(supervisor: Any) -> Any:
    task = asyncio.create_task(supervisor.run())
    try:
        yield supervisor
    finally:
        supervisor.stop()
        await asyncio.wait_for(task, 30)


def restart_delays(caplog: pytest.LogCaptureFixture, name: str) -> list[float]:
    return [
        r.delay_s
        for r in caplog.records
        if getattr(r, "event", None) == "process.restart" and r.program == name
    ]


def pid_in(path: Path) -> int | None:
    try:
        return int(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


# ───────────────────────────── supervisor ─────────────────────────────


def test_restart_pauses_grow_up_to_the_cap_and_reset_after_a_stable_run() -> None:
    policy = sup.RestartPolicy()
    delays: list[float] = []
    previous = None
    for _ in range(6):
        previous = policy.next_delay(previous, uptime_s=1.0)
        delays.append(previous)
    assert delays == [0.5, 1.0, 2.0, 4.0, 5.0, 5.0]
    assert policy.next_delay(5.0, uptime_s=10.0) == 0.5  # it ran 10 s: a new episode


async def test_a_process_that_dies_is_restarted_with_growing_pauses(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="dvs.supervisor")
    supervisor = sup.Supervisor([program("storage", "raise SystemExit(1)")], tmp_path, FAST)
    async with running(supervisor):
        await until(lambda: supervisor.starts["storage"] >= 5)
    assert restart_delays(caplog, "storage")[:4] == [0.05, 0.1, 0.2, 0.2]


async def test_a_run_long_enough_resets_the_pause(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="dvs.supervisor")
    policy = sup.RestartPolicy(first_delay_s=0.05, max_delay_s=0.2, stable_after_s=0.2)
    code = "import time; time.sleep(0.4); raise SystemExit(1)"
    supervisor = sup.Supervisor([program("storage", code)], tmp_path, policy)
    async with running(supervisor):
        await until(lambda: supervisor.starts["storage"] >= 3)
    assert set(restart_delays(caplog, "storage")) == {0.05}


async def test_a_killed_process_comes_back_with_a_new_pid(tmp_path: Path) -> None:
    sleeper = program("gateway", "import time; time.sleep(120)")
    supervisor = sup.Supervisor([sleeper], tmp_path, FAST)
    pid_file = tmp_path / "gateway.pid"
    async with running(supervisor):
        await until(lambda: pid_in(pid_file) is not None)
        first = pid_in(pid_file)
        assert first is not None
        os.kill(first, signal.SIGTERM)  # what a fault does with the pidfile (kill -9 in Linux)
        await until(lambda: pid_in(pid_file) not in (None, first))
        assert supervisor.starts["gateway"] == 2
    assert not pid_file.exists()  # stopped: no pidfile left behind


async def test_an_exit_code_a_restart_cannot_fix_is_not_retried(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="dvs.supervisor")
    corrupt = program("storage", "raise SystemExit(3)", fatal=(3,))
    supervisor = sup.Supervisor(
        [corrupt, program("gateway", "import time; time.sleep(120)")], tmp_path, FAST
    )
    async with running(supervisor):
        await until(lambda: "storage" in supervisor.given_up)
        await asyncio.sleep(0.3)  # longer than any pause: no second start
        assert supervisor.starts["storage"] == 1
        assert pid_in(tmp_path / "gateway.pid") is not None  # the other process keeps running
    assert restart_delays(caplog, "storage") == []
    assert not (tmp_path / "gateway.pid").exists()


async def test_stop_ends_every_process(tmp_path: Path) -> None:
    supervisor = sup.Supervisor(
        [
            program("storage", "import time; time.sleep(120)"),
            program("gateway", "import time; time.sleep(120)"),
        ],
        tmp_path,
        FAST,
    )
    async with running(supervisor):
        await until(lambda: all((tmp_path / f"{n}.pid").exists() for n in ("storage", "gateway")))
        pids = [pid_in(tmp_path / f"{n}.pid") for n in ("storage", "gateway")]
    assert supervisor.starts == {"storage": 1, "gateway": 1}
    assert not list(tmp_path.glob("*.pid"))
    assert all(pid is not None for pid in pids)


def test_programs_follow_a6() -> None:
    real, gateway = sup.programs_from_env({"DVS_NODE_ID": "n3"})  # the real node by default (RJ-02)
    assert real.command[1:] == ("-m", "dvs.native.node")
    assert real.fatal_exit_codes == frozenset({2, 3})  # bad config, corrupt log
    assert gateway.command[1:] == (
        "-m",
        "uvicorn",
        "dvs.api.main_native:app",
        "--host",
        "0.0.0.0",
        "--port",
        "8080",
    )
    fake, _ = sup.programs_from_env({"DVS_NODE_ID": "n3", "DVS_STORAGE_IMPL": "fake"})
    assert fake.command[1:] == ("-m", "tools.fake_cluster", "--node-id", "n3")
    assert fake.fatal_exit_codes == frozenset()
    with pytest.raises(ValueError, match="DVS_NODE_ID"):
        sup.programs_from_env({})
    with pytest.raises(ValueError, match="DVS_STORAGE_IMPL"):
        sup.programs_from_env({"DVS_NODE_ID": "n1", "DVS_STORAGE_IMPL": "ray"})


# ───────────────────────────── probe ─────────────────────────────


@contextlib.contextmanager
def http_server(status: int) -> Iterator[str]:
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(status)
            self.end_headers()

        def log_message(self, *args: Any) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}/v1/health"
    finally:
        server.shutdown()
        server.server_close()


def closed_port() -> int:
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def test_the_probe_checks_only_its_own_node() -> None:
    fake = FakeCluster(
        {"n1": "127.0.0.1:0"}, 2, load_config(NATIVE / "config.local.yaml").collection_specs
    )
    await fake.start()
    try:
        storage = fake.address("n1")
        assert await asyncio.to_thread(probe.storage_problem, storage, 2.0) is None
        with http_server(503) as cluster_not_ready:  # the gateway answers: this node is fine
            args = ["--storage", storage, "--gateway", cluster_not_ready]
            assert await asyncio.to_thread(probe.main, args) == 0
    finally:
        await fake.stop()


def test_the_probe_fails_when_a_process_does_not_answer(capsys: pytest.CaptureFixture[str]) -> None:
    dead = f"127.0.0.1:{closed_port()}"
    assert probe.storage_problem(dead, 1.0) is not None
    assert probe.gateway_problem(f"http://{dead}/v1/health", 1.0) is not None
    with http_server(200) as gateway:
        assert probe.main(["--storage", dead, "--gateway", gateway, "--timeout", "1"]) == 1
    assert "storage" in capsys.readouterr().err


# ───────────────────────────── cluster readiness ─────────────────────────────


def test_check_cluster_waits_for_every_gateway(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(check_cluster.importlib.util, "find_spec", lambda name: None)
    raw = yaml.safe_load((NATIVE / "config.native.yaml").read_text(encoding="utf-8"))
    raw["cluster"]["replication_factor"] = 3
    config = tmp_path / "config.yaml"
    monkeypatch.setenv("DVS_CONFIG", str(config))
    with http_server(200) as a, http_server(200) as b, http_server(503) as not_ready:
        for gateways, expected in (((a, b, a), 0), ((a, b, not_ready), 1)):
            raw["nodes"] = [
                {"node_id": f"n{i}", "storage": f"n{i}:7000", "gateway": url.split("/")[2]}
                for i, url in enumerate(gateways, start=1)
            ]
            if expected == 0:  # addresses must be unique: n3 uses a third ready server
                with http_server(200) as c:
                    raw["nodes"][2]["gateway"] = c.split("/")[2]
                    config.write_text(yaml.safe_dump(raw), encoding="utf-8")
                    assert check_cluster.main(["--timeout", "1.5"]) == 0
            else:
                config.write_text(yaml.safe_dump(raw), encoding="utf-8")
                assert check_cluster.main(["--timeout", "1.5"]) == 1


def test_check_cluster_refuses_an_image_with_ray(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(check_cluster.importlib.util, "find_spec", lambda name: object())
    assert check_cluster.main(["--timeout", "0"]) == 1


# ───────────────────────────── Compose, images and configuration ─────────────────────────────


def compose() -> dict[str, Any]:
    data = yaml.safe_load((NATIVE / "docker-compose.yml").read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def test_the_compose_has_five_nodes_as_agreed_in_a1() -> None:
    data = compose()
    assert data["name"] == "dvs-f2"
    nodes = [f"n{i}" for i in range(1, 6)]
    assert sorted(data["services"]) == nodes
    assert sorted(data["volumes"]) == [f"{n}-data" for n in nodes]
    for i, node in enumerate(nodes, start=1):
        service = data["services"][node]
        assert service["image"] == "dvs-native:py312"
        assert service["environment"]["DVS_NODE_ID"] == node
        assert service["environment"]["DVS_STORAGE_IMPL"] == "${DVS_STORAGE_IMPL:-real}"
        assert service["environment"]["DVS_LOG_LEVEL"] == "${DVS_LOG_LEVEL:-INFO}"
        assert service["ports"] == [f"127.0.0.1:808{i}:8080"]  # loopback only
        assert f"{node}-data:/data" in service["volumes"]
        assert "NET_ADMIN" in service["cap_add"]
        assert service["healthcheck"]["test"] == ["CMD", "python", "-m", "dvs.native.probe"]
        assert service["init"] is True


def test_every_node_has_a_fixed_address_that_every_container_knows() -> None:
    """Review H2: Docker's DNS does not resolve a stopped container, and gRPC then dropped the
    address of a node that was down and only saw it again at its next DNS retry, seconds after it
    came back. Fixed IPs and the 5 names in /etc/hosts of every container take DNS out of it."""
    data = compose()
    subnet = data["networks"]["dvs"]["ipam"]["config"][0]["subnet"]
    assert subnet == "${DVS_NET:-172.30.207}.0/24"
    hosts = data["x-node"]["extra_hosts"]
    for i, node in enumerate([f"n{i}" for i in range(1, 6)], start=1):
        address = data["services"][node]["networks"]["dvs"]["ipv4_address"]
        assert address == f"${{DVS_NET:-172.30.207}}.1{i}"
        assert f"{node}:{address}" in hosts
        assert data["services"][node]["extra_hosts"] == hosts  # through the x-node anchor


def test_the_configuration_matches_the_compose_and_the_processes() -> None:
    config = load_config(NATIVE / "config.native.yaml")
    assert [n.node_id for n in config.nodes] == [f"n{i}" for i in range(1, 6)]
    for node in config.nodes:  # service name = host name; ports of A1
        assert node.storage == f"{node.node_id}:7000"
        assert node.gateway == f"{node.node_id}:8080"
    raw = yaml.safe_load((NATIVE / "config.native.yaml").read_text(encoding="utf-8"))
    assert raw["storage"]["data_dir"] == "/data"  # the node's volume
    assert probe.STORAGE.endswith(":7000") and probe.GATEWAY.startswith("http://127.0.0.1:8080/")


@pytest.mark.parametrize("dockerfile", ["Dockerfile", "Dockerfile.offline"])
def test_the_images_copy_existing_files_and_refuse_ray(dockerfile: str) -> None:
    text = (NATIVE / dockerfile).read_text(encoding="utf-8")
    assert "find_spec('ray') is None" in text
    assert "[ray]" not in text and "pip install ray" not in text
    for line in re.findall(r"^COPY (.+)$", text, flags=re.MULTILINE):
        *sources, _target = line.split()
        for source in sources:
            if source.startswith(".venv"):
                continue  # the developer's Linux venv (offline variant)
            assert (ROOT / source).exists(), f"{dockerfile}: COPY of a missing {source}"
    assert 'CMD ["python", "/workspace/deploy/native/supervisor.py"]' in text
