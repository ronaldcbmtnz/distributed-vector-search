"""`kill -9` of a storage process in the middle of writes, judged by the history checker.

Five real `python -m dvs.native.node` processes (cluster.py: FileLogStore with fsync, real gRPC)
and the native gateway in this process. Several SDK clients write, delete and read through the
gateway and record their histories. While they run, the node that leads shard 0 gets `kill -9`
(nothing flushed, nothing closed); the others go on; then it starts again on the same data
directory. Checked:
- it recovers its log from disk (`storage.started` with `recovered_entries` > 0);
- it catches up: every replica of the node is ready again and applies up to its shard leader's
  commit index, and its own copy of every id equals what a final `strong` read returns;
- the histories pass the checker: no confirmed write lost, read-your-writes held, no deleted id
  back, no request applied twice, no two writes at the same position of a shard.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import sys
from collections import Counter
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest

from dvs.client import AsyncDVSClient
from dvs.client.errors import APIError, ClientError
from dvs.core.hashing import shard_for
from dvs.native.gateway import build_app
from experiments.history_checker import check_histories
from tests.integration.native.cluster import NODES, SHARDS, LocalCluster, until, vector

pytestmark = [
    pytest.mark.native,
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX processes and signals"),
]

# A modest load: the point is correctness across the crash, not throughput. With more writers
# the five processes, the gateway and the clients compete for the CPU of one host and the fast
# test timing (cluster.py) starts elections that have nothing to do with the crash.
WRITERS = 2
IDS_PER_WRITER = 24  # few ids per writer: each one is overwritten, so it has several versions
DELETE_SHARE = 0.1
RYW_SHARE = 0.3  # share of confirmed upserts followed by a read_your_writes get
PHASE_WRITES = {"before": 40, "down": 40, "after": 20}  # confirmed writes to wait for
PHASE_TIMEOUT_S = 60


@pytest.fixture
async def cluster(tmp_path: Path) -> AsyncIterator[LocalCluster]:
    async with LocalCluster(tmp_path) as c:
        yield c


@pytest.fixture
async def gateway(cluster: LocalCluster) -> AsyncIterator[httpx.ASGITransport]:
    """The native gateway of the cluster, served in this process (no port, no uvicorn)."""
    app = build_app(cluster.config, node_id="n1", configure_logging=False)
    async with app.router.lifespan_context(app):
        yield httpx.ASGITransport(app=app)


def sdk(gateway: httpx.ASGITransport, history: Path, client_id: str) -> AsyncDVSClient:
    return AsyncDVSClient(
        "http://gw",
        api_key="dev-key-rw",
        transport=gateway,
        history_path=str(history),
        client_id=client_id,
    )


async def writer(
    index: int,
    client: AsyncDVSClient,
    ids: list[str],
    stop: asyncio.Event,
    confirmed: Counter[str],
    phase: list[str],
) -> None:
    """Upserts and deletes on its own ids until `stop`. A failed request is only recorded in the
    history (unknown or refused, the SDK classifies it); the checker judges it later."""
    rng = random.Random(index)
    n = 0
    while not stop.is_set():
        vid = rng.choice(ids)
        n += 1
        upsert = rng.random() >= DELETE_SHARE
        try:
            if upsert:
                await client.upsert("demo", vid, vector(float(n)), {"writer": index, "n": n})
            else:
                await client.delete("demo", vid)
        except ClientError:
            await asyncio.sleep(0.05)  # e.g. 503 while shard 0 elects a new leader
            continue
        confirmed[phase[0]] += 1
        if upsert and rng.random() < RYW_SHARE:
            with contextlib.suppress(ClientError):  # a failed read proves nothing: skipped
                await client.get("demo", vid, consistency="read_your_writes")


async def test_kill_9_mid_writes_recovers_catches_up_and_the_checker_finds_nothing(
    cluster: LocalCluster, gateway: httpx.ASGITransport, tmp_path: Path
) -> None:
    leaders = await cluster.stable_leaders(timeout_s=PHASE_TIMEOUT_S)
    victim = leaders[0][0]
    client_dir = tmp_path / "client"
    client_dir.mkdir()
    ids = {w: [f"w{w}-{j}" for j in range(IDS_PER_WRITER)] for w in range(WRITERS)}
    confirmed: Counter[str] = Counter()
    phase = ["before"]  # when each confirmed write came back: before / down / after
    stop = asyncio.Event()

    clients = [sdk(gateway, client_dir / f"history-w{w}.jsonl", f"w{w}") for w in range(WRITERS)]
    loop = asyncio.get_running_loop()
    tasks = [
        loop.create_task(writer(w, clients[w], ids[w], stop, confirmed, phase))
        for w in range(WRITERS)
    ]
    try:
        await wait_for_writes(confirmed, "before")
        cluster.kill(victim)  # SIGKILL while the writers keep going
        phase[0] = "down"
        survivors = [n for n in NODES if n != victim]
        await cluster.stable_leaders(survivors, timeout_s=PHASE_TIMEOUT_S)
        await wait_for_writes(confirmed, "down")

        cluster.start(victim)  # same data directory
        phase[0] = "after"
        await cluster.stable_leaders(timeout_s=PHASE_TIMEOUT_S)  # every replica ready again
        await wait_for_writes(confirmed, "after")
    finally:
        stop.set()
        await asyncio.gather(*tasks)
        for client in clients:
            await client.aclose()

    # it recovered its log from disk, not from the others (events() goes file by file, and the
    # files are named by pid: order the two starts by time)
    started = sorted(cluster.events(victim, "storage.started"), key=lambda e: e["mono"])
    assert len(started) == 2, started
    assert started[0]["recovered_entries"] == 0, started[0]  # a fresh cluster
    assert started[1]["recovered_entries"] > 0, started[1]

    # final strong reads of every id, recorded too: the checker compares them with the writes
    finals: dict[str, int | None] = {}
    async with sdk(gateway, client_dir / "history-final.jsonl", "final") as reader:
        for vid in sorted(v for group in ids.values() for v in group):
            try:
                finals[vid] = (await reader.get("demo", vid, consistency="strong"))["seq"]
            except APIError as exc:
                assert exc.error_code == "not_found", (vid, exc.error_code, str(exc))
                finals[vid] = None

    async def caught_up() -> bool:
        states = await cluster.statuses()
        if len(states) != len(NODES):
            return False
        replicas = [r for st in states.values() for r in st.replicas]
        commit = {r.shard: r.commit_seq for r in replicas if r.role == "leader"}
        mine = {r.shard: r.applied_seq for r in states[victim].replicas}
        return len(commit) == SHARDS and all(mine[s] >= commit[s] for s in range(SHARDS))

    await until(caught_up, PHASE_TIMEOUT_S, f"{victim} applies up to every leader's commit index")
    for vid, seq in finals.items():  # its own copy is the one every strong read sees
        shard = shard_for("demo", vid, SHARDS)
        got = await cluster.transport.get(
            f"s{shard}/{victim}", shard, "demo", vid, 0, 2.0, "eventual"
        )
        if seq is None:
            assert got.status == "not_found", (vid, got.status)
        else:
            assert got.status == "ok" and got.item is not None, (vid, got.status)
            assert got.item.version == seq, (vid, got.item.version, seq)

    report = check_histories([client_dir])
    print(
        f"\n{victim} killed; confirmed writes {dict(confirmed)}; "
        f"writes {report['writes']}; violations {report['total_violations']}"
    )
    assert report["ok"] is True, report
    assert report["total_violations"] == 0, report


async def wait_for_writes(confirmed: Counter[str], phase: str) -> None:
    async def enough() -> bool:
        return confirmed[phase] >= PHASE_WRITES[phase]

    await until(enough, PHASE_TIMEOUT_S, f"{PHASE_WRITES[phase]} confirmed writes {phase}")
