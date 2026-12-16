"""J-15: real SDK histories, written against the native gateway and the fake cluster, pass the
history checker; the same history with one final read turned older fails it."""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
import yaml

from dvs.client import AsyncDVSClient
from dvs.client.errors import APIError
from dvs.config import Config, load_config
from dvs.native.gateway import build_app
from experiments.history_checker import check_histories
from tools.fake_cluster import FakeCluster

ROOT = Path(__file__).resolve().parents[3]
LOCAL = ROOT / "deploy" / "native" / "config.local.yaml"
NODES = ("n1", "n2", "n3")


def config_for(fake: FakeCluster) -> Config:
    raw = yaml.safe_load(LOCAL.read_text(encoding="utf-8"))
    raw["nodes"] = [
        {"node_id": n, "storage": fake.address(n), "gateway": f"127.0.0.1:{18180 + i}"}
        for i, n in enumerate(fake.node_ids, start=1)
    ]
    raw["cluster"] = {"num_shards": fake.num_shards, "replication_factor": len(fake.node_ids)}
    raw["gateway"] = {"status_poll_ms": 100, "leader_retry": 1}
    return Config.model_validate(raw)


@pytest.fixture
async def gateway() -> AsyncIterator[httpx.ASGITransport]:
    fake = FakeCluster({n: "127.0.0.1:0" for n in NODES}, 2, load_config(LOCAL).collection_specs)
    await fake.start()
    app = build_app(config_for(fake), node_id="n1", configure_logging=False)
    try:
        async with app.router.lifespan_context(app):
            yield httpx.ASGITransport(app=app)
    finally:
        await fake.stop()


def vector(x: float) -> list[float]:
    return [x] + [0.0] * 127


async def test_real_histories_pass_and_an_older_final_read_fails(
    gateway: httpx.ASGITransport, tmp_path: Path
) -> None:
    history = tmp_path / "history-e2e.jsonl"
    async with AsyncDVSClient(
        "http://gw",
        api_key="dev-key-rw",
        transport=gateway,
        history_path=str(history),
        max_retries=0,
    ) as client:
        for i in range(6):
            await client.upsert("demo", f"k{i}", vector(float(i)))
        await client.upsert("demo", "k0", vector(10.0))
        await client.delete("demo", "k1")
        await client.batch(
            "demo", [{"id": "k6", "vector": vector(6.0)}, {"id": "k7", "vector": vector(7.0)}]
        )
        own = await client.get("demo", "k0", consistency="read_your_writes")
        assert own["vector"][0] == 10.0
        await client.get("demo", "k2")
        with pytest.raises(APIError):
            await client.get("demo", "k1", consistency="strong")
        for i in range(8):  # final strong reads of every id
            with contextlib.suppress(APIError):
                await client.get("demo", f"k{i}", consistency="strong")

    report = check_histories([history])
    assert report["ok"] is True, report
    assert report["writes"] == {"ok": 10}
    assert report["reads"]["read_your_writes"] == 1
    assert report["reads"]["final"] == 9

    records = [json.loads(line) for line in history.read_text(encoding="utf-8").splitlines()]
    ryw = next(r for r in records if r["op"] == "get" and r["consistency"] == "read_your_writes")
    second_k0 = [r for r in records if r["op"] == "upsert" and r["id"] == "k0"][1]
    assert ryw["min_seq"] == second_k0["token"]["seq"]  # the client's own token for k0
    assert ryw["result_summary"]["seq"] == second_k0["token"]["seq"]

    # a final read of k0 that shows its first version: the second write was lost
    first_k0 = next(r for r in records if r["op"] == "upsert" and r["id"] == "k0")
    final_k0 = [r for r in records if r["op"] == "get" and r["id"] == "k0"][-1]
    final_k0["result_summary"]["seq"] = first_k0["token"]["seq"]
    tampered = tmp_path / "tampered"
    tampered.mkdir()
    (tampered / "history-e2e.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in records), encoding="utf-8"
    )
    broken = check_histories([tampered])
    assert broken["violations"]["lost_write"] == 1
    assert broken["total_violations"] == 1
