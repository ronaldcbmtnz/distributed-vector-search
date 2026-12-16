"""J-12: five native gateway processes in front of the fake cluster; two of them are killed.

The SDK must keep working through the other three without losing or duplicating a write. Every
write is applied exactly once: its shard's applied sequence grows by one per write, even when a
gateway dies after forwarding it and the client retries it elsewhere with the same request_id.

The gateways are real processes (uvicorn, as in `make run-native-local`) killed with SIGKILL
(TerminateProcess on Windows). The fake cluster runs in the test process, so the test reads the
shards' state directly. Everything listens on 127.0.0.1.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import socket
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from dvs.client import AsyncDVSClient
from dvs.config import load_config
from dvs.core.hashing import shard_for
from tools.fake_cluster import FakeCluster

ROOT = Path(__file__).resolve().parents[3]
LOCAL = ROOT / "deploy" / "native" / "config.local.yaml"
NODES = ("n1", "n2", "n3", "n4", "n5")
SHARDS = 2
RW_KEY = "dev-key-rw"
STARTUP_S = 90.0  # five Python processes importing the API at once, on a slow machine


@dataclass
class Gateway:
    node: str
    url: str
    process: subprocess.Popen[bytes]
    log: Path

    def kill(self) -> None:
        """Crash it: no clean shutdown, requests in flight are cut."""
        self.process.kill()
        self.process.wait(timeout=10)

    def log_tail(self) -> str:
        try:
            return self.log.read_text(encoding="utf-8", errors="replace")[-2000:]
        except OSError as e:
            return f"(no log: {e})"


def free_ports(count: int) -> list[int]:
    sockets = [socket.socket(socket.AF_INET, socket.SOCK_STREAM) for _ in range(count)]
    try:
        for s in sockets:
            s.bind(("127.0.0.1", 0))
        return [int(s.getsockname()[1]) for s in sockets]
    finally:
        for s in sockets:
            s.close()


def write_config(fake: FakeCluster, ports: list[int], directory: Path) -> Path:
    """The local configuration, pointed at the fake cluster and at this test's gateway ports."""
    raw = yaml.safe_load(LOCAL.read_text(encoding="utf-8"))
    raw["nodes"] = [
        {"node_id": node, "storage": fake.address(node), "gateway": f"127.0.0.1:{port}"}
        for node, port in zip(NODES, ports, strict=True)
    ]
    raw["cluster"] = {"num_shards": SHARDS, "replication_factor": len(NODES)}
    raw["gateway"] = {"status_poll_ms": 100, "leader_retry": 1}
    path = directory / "config.yaml"
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    return path


def start_gateway(node: str, port: int, config: Path, directory: Path) -> Gateway:
    log = directory / f"gateway-{node}.log"
    env = {
        **os.environ,
        "DVS_CONFIG": str(config),
        "DVS_NODE_ID": node,
        "DVS_RUN_DIR": str(directory / f"run-{node}"),
        # the code next to this test, whatever copy of the package the environment installed
        "PYTHONPATH": os.pathsep.join(
            p for p in (str(ROOT / "src"), str(ROOT), os.environ.get("PYTHONPATH")) if p
        ),
    }
    command = [sys.executable, "-m", "uvicorn", "dvs.api.main_native:app"]
    command += ["--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"]
    with log.open("wb") as out:
        process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=out, stderr=subprocess.STDOUT)
    return Gateway(node, f"http://127.0.0.1:{port}", process, log)


async def wait_ready(gateway: Gateway) -> None:
    """Until /v1/health answers 200: the gateway knows a ready replica of every shard."""
    deadline = time.monotonic() + STARTUP_S
    async with httpx.AsyncClient(timeout=2.0) as http:
        while True:
            if gateway.process.poll() is not None:
                raise AssertionError(f"gateway {gateway.node} exited:\n{gateway.log_tail()}")
            with contextlib.suppress(httpx.TransportError):
                if (await http.get(gateway.url + "/v1/health")).status_code == 200:
                    return
            if time.monotonic() > deadline:
                raise AssertionError(f"gateway {gateway.node} not ready:\n{gateway.log_tail()}")
            await asyncio.sleep(0.2)


@pytest.fixture
async def cluster(tmp_path: Path) -> AsyncIterator[tuple[FakeCluster, list[Gateway]]]:
    specs = load_config(LOCAL).collection_specs
    fake = FakeCluster({node: "127.0.0.1:0" for node in NODES}, SHARDS, specs)
    await fake.start()
    gateways: list[Gateway] = []
    try:
        ports = free_ports(len(NODES))
        config = write_config(fake, ports, tmp_path)
        gateways = [
            start_gateway(node, port, config, tmp_path)
            for node, port in zip(NODES, ports, strict=True)
        ]
        await asyncio.gather(*(wait_ready(g) for g in gateways))
        yield fake, gateways
    finally:
        for gateway in gateways:
            if gateway.process.poll() is None:
                gateway.kill()
        await fake.stop()


def vector(x: float) -> list[float]:
    return [x] + [0.0] * 127


def read_history(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


async def test_two_of_five_gateways_die_and_every_write_is_applied_once(
    cluster: tuple[FakeCluster, list[Gateway]], tmp_path: Path
) -> None:
    fake, gateways = cluster
    victims = [gateways[1], gateways[3]]
    victim_urls = {g.url for g in victims}
    ids = [f"w{i}" for i in range(60)]
    before = [fake.core(s).applied_seq for s in range(SHARDS)]
    history = tmp_path / "history.jsonl"
    in_flight = asyncio.Semaphore(6)
    completed = 0
    killed_at = float("inf")  # monotonic, like the history's t_inv_mono

    async with AsyncDVSClient(
        [g.url for g in gateways], api_key=RW_KEY, history_path=str(history)
    ) as client:

        async def write(position: int, item: str) -> dict[str, Any]:
            nonlocal completed, killed_at
            async with in_flight:
                result = await client.upsert("demo", item, vector(float(position)))
            completed += 1
            if completed == 20:  # a third of the way, with writes in flight: crash two gateways
                for gateway in victims:
                    gateway.kill()
                killed_at = time.monotonic()
            return result

        results = await asyncio.gather(*(write(i, item) for i, item in enumerate(ids)))

    assert [r["id"] for r in results] == ids  # every write confirmed

    # no write applied twice: each shard's sequence grew by exactly its number of writes
    after = [fake.core(s).applied_seq for s in range(SHARDS)]
    writes_per_shard = [sum(shard_for("demo", i, SHARDS) == s for i in ids) for s in range(SHARDS)]
    assert [a - b for a, b in zip(after, before, strict=True)] == writes_per_shard
    for position, item in enumerate(ids):  # and none lost
        stored = fake.core(shard_for("demo", item, SHARDS)).get("demo", item)
        assert stored is not None
        assert float(stored.vector[0]) == pytest.approx(float(position))

    records = read_history(history)
    assert len(records) == len(ids)
    assert all(r["outcome"] == "ok" for r in records)
    failed = [a for r in records for a in r["failed_attempts"]]
    assert any(a["gateway"] in victim_urls for a in failed), "no request met a dead gateway"
    assert all(a["gateway"] in victim_urls for a in failed), "a live gateway failed"
    # every write that started after the crash was answered by one of the three survivors. Not
    # "recorded after": a write answered by a victim just before the kill may be recorded later.
    late = [r for r in records if r["t_inv_mono"] > killed_at]
    assert late and not {r["gateway"] for r in late} & victim_urls


class LoseFirstWriteAnswer(httpx.AsyncBaseTransport):
    """Delivers the first write to its gateway and waits for the answer (the shard has applied it),
    then drops the connection: what the client sees when a gateway dies after forwarding a write.
    """

    def __init__(self) -> None:
        self._inner = httpx.AsyncHTTPTransport()
        self.lost: tuple[str, dict[str, Any]] | None = None

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await self._inner.handle_async_request(request)
        if self.lost is None and request.method == "PUT":
            body = await response.aread()
            await response.aclose()
            gateway = f"{request.url.scheme}://{request.url.host}:{request.url.port}"
            self.lost = (gateway, json.loads(body))
            raise httpx.ReadError("connection lost before the answer arrived", request=request)
        return response

    async def aclose(self) -> None:
        await self._inner.aclose()


async def test_a_write_whose_answer_is_lost_is_applied_once(
    cluster: tuple[FakeCluster, list[Gateway]], tmp_path: Path
) -> None:
    fake, gateways = cluster
    shard = shard_for("demo", "lost", SHARDS)
    before = fake.core(shard).applied_seq
    history = tmp_path / "history.jsonl"
    transport = LoseFirstWriteAnswer()

    async with AsyncDVSClient(
        [g.url for g in gateways],
        api_key=RW_KEY,
        transport=transport,
        history_path=str(history),
    ) as client:
        result = await client.upsert("demo", "lost", vector(7.0))
        assert transport.lost is not None
        lost_gateway, lost_answer = transport.lost
        # the retry, on another gateway with the same request_id, got the stored result back
        assert result["token"] == lost_answer["token"]
        assert fake.core(shard).applied_seq == before + 1  # applied once
        read = await client.get("demo", "lost", consistency="read_your_writes")
        assert read["vector"][0] == pytest.approx(7.0)

    record = read_history(history)[0]
    assert record["outcome"] == "ok"
    assert record["failed_attempts"] == [{"gateway": lost_gateway, "error": "connection_lost"}]
    assert record["gateway"] not in (None, lost_gateway)
