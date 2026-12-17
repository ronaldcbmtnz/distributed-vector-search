"""J-11: the native gateway (create_app + CoordinatorBackend over gRPC) against the fake cluster.

The black-box contract suite (tests/contract) runs against it too, over real HTTP: see the
"hecho cuando" of J-11 in docs/PLAN_FASE2.md.
"""

from __future__ import annotations

import asyncio
import os
import pkgutil
import subprocess
import sys
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

import dvs.native
from dvs.config import Config, load_config
from dvs.core.hashing import shard_for
from dvs.native.gateway import build_app
from tools.fake_cluster import FakeCluster

ROOT = Path(__file__).resolve().parents[3]
LOCAL = ROOT / "deploy" / "native" / "config.local.yaml"
RW = {"Authorization": "Bearer dev-key-rw"}
ADMIN = {"Authorization": "Bearer dev-admin"}
NODES = ("n1", "n2", "n3")


def config_for(fake: FakeCluster) -> Config:
    """The local configuration, pointed at the fake cluster's real ports, polling every 0.1 s."""
    raw = yaml.safe_load(LOCAL.read_text(encoding="utf-8"))
    raw["nodes"] = [
        {"node_id": n, "storage": fake.address(n), "gateway": f"127.0.0.1:{18080 + i}"}
        for i, n in enumerate(fake.node_ids, start=1)
    ]
    raw["cluster"] = {"num_shards": fake.num_shards, "replication_factor": len(fake.node_ids)}
    raw["gateway"] = {"status_poll_ms": 100, "leader_retry": 1}
    return Config.model_validate(raw)


@pytest.fixture
async def env() -> AsyncIterator[tuple[FakeCluster, httpx.AsyncClient]]:
    fake = FakeCluster({n: "127.0.0.1:0" for n in NODES}, 2, load_config(LOCAL).collection_specs)
    await fake.start()
    app = build_app(config_for(fake), node_id="n1", configure_logging=False)
    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
                yield fake, client
    finally:
        await fake.stop()


def vector(x: float = 1.0) -> list[float]:
    return [x] + [0.0] * 127


def id_in_shard(shard: int) -> str:
    return next(f"v{i}" for i in range(1000) if shard_for("demo", f"v{i}", 2) == shard)


async def eventually(check: Callable[[], Any], timeout_s: float = 3.0) -> None:
    for _ in range(int(timeout_s / 0.05)):
        if await check():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition not reached in time")


async def test_writes_and_reads_go_through_grpc(
    env: tuple[FakeCluster, httpx.AsyncClient],
) -> None:
    _, client = env
    body = {"vector": vector(), "metadata": {"cat": "c1"}, "request_id": "r1"}
    put = await client.put("/v1/collections/demo/vectors/a", json=body, headers=RW)
    assert put.status_code == 200, put.text
    got = await client.get(
        "/v1/collections/demo/vectors/a", params={"consistency": "strong"}, headers=RW
    )
    assert got.status_code == 200 and got.json()["metadata"] == {"cat": "c1"}
    search = {"vector": vector(), "k": 5, "consistency": "strong"}
    found = await client.post("/v1/collections/demo/search", json=search, headers=RW)
    assert found.status_code == 200, found.text
    assert not found.json()["partial"] and [r["id"] for r in found.json()["results"]] == ["a"]


async def test_strong_search_during_an_election_reports_the_shard_unserved(
    env: tuple[FakeCluster, httpx.AsyncClient],
) -> None:
    """A4: a `strong` read that finds no leader (not_leader without a hint) leaves the shard
    missing as `unserved`, not `unreachable`: the replica answered, it just cannot serve it."""
    fake, client = env
    fake.set_mode(fake.leader(0), "electing", [0])
    search = {"vector": vector(), "k": 5, "consistency": "strong"}
    found = await client.post("/v1/collections/demo/search", json=search, headers=RW)
    assert found.status_code == 200, found.text
    body = found.json()
    assert body["partial"] and body["missing_shards"] == [{"shard": 0, "reason": "unserved"}]


async def test_a_leader_change_is_followed(env: tuple[FakeCluster, httpx.AsyncClient]) -> None:
    fake, client = env
    fake.set_leader(0, "n3")  # the gateway learns it from the not_leader hint (or a poll)
    vid = id_in_shard(0)
    body = {"vector": vector(), "metadata": {}, "request_id": "r2"}
    put = await client.put(f"/v1/collections/demo/vectors/{vid}", json=body, headers=RW)
    assert put.status_code == 200, put.text


@pytest.mark.parametrize(("map_cache_ttl", "follows"), [(None, True), (2000, False)])
async def test_writes_follow_a_dead_leader_s_successor_within_one_poll(
    map_cache_ttl: int | None, follows: bool
) -> None:
    """RJ-04: a leader that dies leaves no `not_leader` hint, so the gateway learns its successor
    only from the Status poll. With the deployed timeouts (`map_cache_ttl` 0) a write reaches the
    new leader about one poll later; with the phase 1 value (2000 ms, the cause of the 3.5 s
    failover of class E in RJ-05) the coordinator keeps sending to the dead one."""
    deployed = load_config(ROOT / "deploy" / "native" / "config.native.yaml")
    fake = FakeCluster({n: "127.0.0.1:0" for n in NODES}, 2, load_config(LOCAL).collection_specs)
    await fake.start()
    base = config_for(fake)
    ttl = deployed.timeouts_ms.map_cache_ttl if map_cache_ttl is None else map_cache_ttl
    config = base.model_copy(
        update={
            "gateway": base.gateway.model_copy(
                update={"status_poll_ms": deployed.gateway.status_poll_ms}
            ),
            "timeouts_ms": base.timeouts_ms.model_copy(update={"map_cache_ttl": ttl}),
        }
    )
    app = build_app(config, node_id="n2", configure_logging=False)
    vid = id_in_shard(0)
    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:

                async def put(request_id: str) -> int:
                    body = {"vector": vector(), "metadata": {}, "request_id": request_id}
                    path = f"/v1/collections/demo/vectors/{vid}"
                    return (await client.put(path, json=body, headers=RW)).status_code

                assert await put("before") == 200  # the coordinator now holds a map: n1 leads
                old = fake.leader(0)
                await fake.stop_node(old)  # dies without naming anyone
                fake.set_leader(0, next(n for n in NODES if n != old))
                budget_s = 2 * deployed.gateway.status_poll_ms / 1000  # 1 s: half the old TTL
                deadline = asyncio.get_running_loop().time() + budget_s
                accepted = False
                attempt = 0
                while not accepted and asyncio.get_running_loop().time() < deadline:
                    attempt += 1
                    accepted = await put(f"after-{attempt}") == 200
                    await asyncio.sleep(0.02)
                assert accepted is follows
    finally:
        await fake.stop()


async def test_health_follows_the_latest_poll(env: tuple[FakeCluster, httpx.AsyncClient]) -> None:
    fake, client = env

    async def health_is(code: int) -> bool:
        return (await client.get("/v1/health")).status_code == code

    await eventually(lambda: health_is(200))
    for node in NODES:  # shard 1 has no ready replica anywhere
        fake.set_mode(node, "unserved", [1])
    await eventually(lambda: health_is(503))
    fake.clear_modes()
    await eventually(lambda: health_is(200))


async def test_admin_status_has_the_nodes_and_raft_fields(
    env: tuple[FakeCluster, httpx.AsyncClient],
) -> None:
    _, client = env
    status = (await client.get("/v1/admin/status", headers=ADMIN)).json()
    assert [(n["node_id"], n["reachable"]) for n in status["nodes"]] == [(n, True) for n in NODES]
    replicas = {r["replica_id"]: r for r in status["replicas"]}
    leader = replicas["s0/n1"]
    assert (leader["role"], leader["term"], leader["leader_hint"]) == ("leader", 1, "n1")
    assert {"last_index", "elections", "queue_depth", "applied_seq"} <= set(leader)


def test_no_native_module_imports_ray() -> None:
    """Agreement of phase 2: Ray is forbidden in dvs.native and in the native entry point."""
    modules = [m.name for m in pkgutil.walk_packages(dvs.native.__path__, prefix="dvs.native.")]
    modules.append("dvs.api.main_native")
    code = (
        "import importlib, sys\n"
        f"for m in {modules!r}:\n"
        "    importlib.import_module(m)\n"
        "print('ray' in sys.modules)\n"
    )
    env = {**os.environ, "DVS_CONFIG": str(LOCAL)}
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, env=env, check=True
    )
    assert result.stdout.strip() == "False"
