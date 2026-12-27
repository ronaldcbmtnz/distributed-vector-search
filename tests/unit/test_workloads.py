"""J3-02: the loads of phase 3 (W2 to W5 and E3) against the contract stub."""

from __future__ import annotations

import json
import socket
import threading
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from dvs.client import DVSClient
from dvs.core.hashing import shard_for
from experiments import runner_native as rn
from experiments import workloads as wl
from experiments.analysis import load_histories, read_latencies

VECTORS, QUERIES = 300, 38


def run(port: int, out: Path, name: str, *options: str) -> dict[str, Any]:
    """A whole run of runner_native against the stub: its run.json."""
    size = ["--vectors", str(VECTORS), "--queries", str(QUERIES), "--n-clusters", "8"]
    base = ["--run-id", name, "--gateways", f"http://127.0.0.1:{port}", "--output-dir", str(out)]
    assert rn.main([*base, *size, "--clients", "4", "--no-final-reads", *options]) == 0
    data: dict[str, Any] = json.loads((out / name / "run.json").read_text(encoding="utf-8"))
    assert data["status"] == "completed"
    assert data["history_check"]["ok"] is True, data["history_check"]
    return data


def load_writes(run_dir: Path) -> list[dict[str, Any]]:
    """The writes of the load clients (not the loader, nor the setup of E3)."""
    return [
        h
        for h in load_histories(run_dir / "client")
        if h["op"] == "upsert" and not str(h["client_id"]).endswith(("-loader", "-setup"))
    ]


# ───────────────────────────── the mix (W2, W4) ─────────────────────────────


@pytest.mark.parametrize(("percent", "writes"), [(5, 2), (20, 10), (70, 89)])
def test_the_mix_has_one_search_per_query_and_its_share_of_writes(
    stub_port: int, tmp_path: Path, percent: int, writes: int
) -> None:
    result = run(stub_port, tmp_path, "mix", "--scenario", "mix", "--write-percent", str(percent))
    assert (result["completed_searches"], result["completed_writes"]) == (QUERIES, writes)
    assert result["writes"] == writes and result["recall_at_k"] == 1.0
    rows = read_latencies(tmp_path / "mix" / "client" / "latencies.csv")
    assert all(row["status"] == "ok" for row in rows)
    # different ids: no write meets another one, and nothing is said about conflicts
    ids = [h["id"] for h in load_writes(tmp_path / "mix")]
    assert len(set(ids)) == len(ids) == writes
    assert "write_conflicts" not in result
    report = (tmp_path / "mix" / "report.md").read_text(encoding="utf-8")
    assert f"{QUERIES} searches + {writes} upserts ({percent}% writes)" in report


def test_the_ratio_holds_at_every_moment_even_with_a_stuck_client(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """With a fixed share per client, a frozen gateway would leave a quarter of the load undone."""
    others_done, taken = threading.Event(), defaultdict(int)

    class Client:
        def __init__(self, **options: Any) -> None:
            self.name = str(options["client_id"])

        def __enter__(self) -> Client:
            return self

        def __exit__(self, *_: object) -> None:
            pass

        def _call(self, *_: Any, **__: Any) -> dict[str, Any]:
            taken[self.name] += 1
            if self.name.endswith("-00"):
                assert others_done.wait(timeout=10)
            elif sum(taken.values()) == 100:
                others_done.set()
            return {"results": [], "partial": False, "coverage": 1.0}

        search = upsert = _call

    monkeypatch.setattr(wl, "DVSClient", Client)
    started = threading.Event()
    rows = wl.run_ratio_workload(
        base_url="",
        api_key="",
        collection="demo",
        queries=np.zeros((80, 4), dtype=np.float32),
        gt_ids=np.zeros((80, 1), dtype=np.int64),
        clients=4,
        k=1,
        run_id="t",
        history_dir=tmp_path,
        workload_started=started,
        write_percent=20,
    )
    assert started.is_set()
    rows.sort(key=lambda row: row["operation_index"])
    assert [row["operation_index"] for row in rows] == list(range(100))
    for done in range(1, 101):
        assert abs(sum(row["op"] == "upsert" for row in rows[:done]) - 0.2 * done) < 1
    assert taken["t-mix-00"] <= 1


# ───────────────────────────── one hot shard (W3), and conflicts (F12) ───────────────────────


def test_the_ids_of_a_hot_shard_live_in_it() -> None:
    ids = wl.ids_in_shard("r-hot", 5, 8, "demo")
    assert len(set(ids)) == wl.SHARED_IDS
    assert {shard_for("demo", item, 8) for item in ids} == {5}
    with pytest.raises(ValueError, match="the cluster has 8"):
        wl.ids_in_shard("r-hot", 8, 8, "demo")


def test_a_hot_shard_takes_every_write_of_the_mix(stub_port: int, tmp_path: Path) -> None:
    options = ["--scenario", "mix", "--write-percent", "70", "--hot-shard", "0"]
    result = run(stub_port, tmp_path, "hot", *options)
    ids = {h["id"] for h in load_writes(tmp_path / "hot")}
    assert ids <= set(wl.ids_in_shard("hot-hot", 0, 1, "demo")) and len(ids) > 1
    assert result["recall_at_k"] == 1.0  # the searches do not see these writes
    assert isinstance(result["write_conflicts"], int)
    assert "Hot shard" in (tmp_path / "hot" / "report.md").read_text(encoding="utf-8")


@pytest.mark.parametrize("options", [[], ["--hot-shard", "0"]])
def test_every_id_of_e3_has_several_writers(
    stub_port: int, tmp_path: Path, options: list[str]
) -> None:
    """In turns of 16, with 2 or 4 writers each id had only one: its writes never met (F12)."""
    result = run(stub_port, tmp_path, "e3", "--scenario", "e3", "--queries", "200", *options)
    writers: dict[str, set[str]] = defaultdict(set)
    for h in load_writes(tmp_path / "e3"):
        writers[h["id"]].add(h["client_id"])
    assert len(writers) == wl.SHARED_IDS
    assert {len(clients) for clients in writers.values()} == {2}  # 4 clients: 2 of them write
    if options:
        assert set(writers) == set(wl.ids_in_shard("e3-hot", 0, 1, "demo"))
    assert result["e3_check"]["ok"] is True and result["e3_check"]["checked"] == 200
    assert isinstance(result["write_conflicts"], int)


def test_only_confirmed_writes_of_one_id_at_the_same_time_are_a_conflict() -> None:
    def write(item: str, start: float, end: float, outcome: str = "ok") -> dict[str, Any]:
        times = {"t_inv_mono": start, "t_resp_mono": end}
        return {"op": "upsert", "collection": "demo", "id": item, "outcome": outcome, **times}

    apart = [write("a", 0, 1), write("a", 1, 2), write("b", 0, 2)]
    assert rn.write_conflicts(apart) == 0
    # two start inside the first one, which outlasts them
    assert rn.write_conflicts([write("a", 0, 9), write("a", 1, 2), write("a", 3, 4)]) == 2
    assert rn.write_conflicts([write("a", 0, 9), write("a", 1, 2, outcome="timeout")]) == 0
    assert rn.write_conflicts([write("a", 0, 9), {**write("a", 1, 2), "op": "get"}]) == 0


# ───────────────────────────── large k and wide filters (W5) ─────────────────────────────


def test_a_filtered_search_is_judged_against_the_vectors_that_pass(
    stub_port: int, tmp_path: Path
) -> None:
    options = ["--scenario", "e2", "--k", "100", "--filter-percent", "60"]
    result = run(stub_port, tmp_path, "wide", *options)
    assert result["filter"] == {"price": {"$lt": 600.0}}
    assert 100 < result["filter_passes"] < VECTORS
    assert result["recall_at_k"] == 1.0
    # and it is the filter that gives that recall: without it, other vectors are the nearest
    data = tmp_path / "wide" / "dataset" / "demo"
    _, truth, _ = rn.filtered_truth(data, 60, 100)
    unfiltered = np.load(data / "gt_ids.npy")[:, :100]
    assert unfiltered.shape == truth.shape and not np.array_equal(truth, unfiltered)
    with pytest.raises(ValueError, match="fewer than k"):
        rn.filtered_truth(data, 1, 100)


# ───────────────────────────── the timeout of the clients ─────────────────────────────


@pytest.mark.parametrize(
    "scenario", [["e1"], ["e2"], ["e3"], ["mix", "--write-percent", "20"]], ids=lambda s: s[0]
)
def test_the_timeout_is_for_the_clients_of_the_load(
    stub_port: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scenario: list[str]
) -> None:
    timeouts: dict[str, float] = {}

    class Client(DVSClient):
        def __init__(self, **options: Any) -> None:
            timeouts[str(options["client_id"])] = options["timeout"]
            super().__init__(**options)

    monkeypatch.setattr(wl, "DVSClient", Client)
    monkeypatch.setattr(rn, "DVSClient", Client)
    result = run(stub_port, tmp_path, "t", "--client-timeout", "2.5", "--scenario", *scenario)
    assert result["client_timeout_s"] == 2.5
    load = {name: s for name, s in timeouts.items() if not name.endswith(("-loader", "-setup"))}
    assert len(load) == 4 and set(load.values()) == {2.5}
    assert {s for name, s in timeouts.items() if name not in load} == {10.0}


def test_a_client_gives_up_on_a_frozen_gateway_after_its_timeout(tmp_path: Path) -> None:
    with socket.socket() as frozen:  # accepts connections and never answers, like a paused node
        frozen.bind(("127.0.0.1", 0))
        frozen.listen()
        rows = wl.run_search_workload(
            base_url=f"http://127.0.0.1:{frozen.getsockname()[1]}",
            api_key="dev-key-rw",
            collection="demo",
            queries=np.ones((1, 4), dtype=np.float32),
            gt_ids=np.zeros((1, 1), dtype=np.int64),
            k=1,
            run_id="t",
            clients=1,
            history_dir=tmp_path,
            workload_started=threading.Event(),
            timeout=0.3,
        )
    assert rows[0]["status"].startswith("error:")
    assert 290 <= rows[0]["latency_ms"] < 3000
