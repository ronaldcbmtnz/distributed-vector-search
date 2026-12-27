"""P2 and P3: every search against the exact answer of the shards that answered it."""

from __future__ import annotations

import asyncio
import json
import queue
import socket
import tarfile
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import uvicorn

from dvs.config import load_config
from dvs.core.hashing import shard_for
from dvs.native.gateway import build_app
from experiments import coverage as cov
from experiments import record_f3
from experiments import runner_native as rn
from experiments.archive import archive_run
from experiments.data_gen import DatasetParams, compute_exact_topk, generate_and_write
from experiments.exp_native import verdict
from tests.unit.native.test_history_end_to_end import LOCAL, config_for
from tests.unit.test_catalog_f3 import catalog
from tests.unit.test_exp_native import GOOD, GOOD_FAULT, make_run
from tests.unit.test_workloads import run
from tools.fake_cluster import FakeCluster
from tools.stub_server.backend import StubBackend

SHARDS, N, K, QUERIES = 8, 400, 10, 30
OUT = "native-delay:all;ms=5000;shards=1"


@pytest.fixture(scope="module")
def data(tmp_path_factory: pytest.TempPathFactory) -> Path:
    size = {"n": N, "dim": 16, "n_clusters": 5, "n_queries": QUERIES, "k_gt": 40}
    out = tmp_path_factory.mktemp("data")
    return generate_and_write(DatasetParams("demo", 7, metric="L2", output_dir=out, **size))


def truth_of(data: Path, depth: int = 40, passing: np.ndarray | None = None) -> cov.Truth:
    deep = np.load(data / "gt_ids.npy")[:, :depth]
    if passing is not None:
        vectors, queries = np.load(data / "vectors.npy"), np.load(data / "queries.npy")
        deep, _ = compute_exact_topk(vectors[passing], queries, passing, "L2", depth)
    return cov.Truth(
        data, deep, k=K, run_id="r", collection="demo", num_shards=SHARDS, passing=passing
    )


def by_hand(
    data: Path, query: int, missing: set[int], passing: np.ndarray | None = None
) -> list[int]:
    """The same answer from the definition, one vector at a time."""
    vectors, point = np.load(data / "vectors.npy"), np.load(data / "queries.npy")[query]
    distances = [
        (float(np.sum((vectors[i].astype(np.float64) - point.astype(np.float64)) ** 2)), int(i))
        for i in (range(N) if passing is None else passing)
        if shard_for("demo", f"r-{i}", SHARDS) not in missing
    ]
    return [i for _, i in sorted(distances)[:K]]


# ───────────────────────────── the right answer ─────────────────────────────


@pytest.mark.parametrize("missing", [set(), {1}, {0, 5}, {0, 1, 2, 3}, set(range(7))])
@pytest.mark.parametrize("depth", [K, 40])
def test_the_right_answer_is_the_top_k_of_the_shards_that_are_left(
    data: Path, missing: set[int], depth: int
) -> None:
    """Also when the deep list ends before it has k of them, and it has to be computed again."""
    truth = truth_of(data, depth)
    for query in range(QUERIES):
        assert truth.expected(query, missing) == by_hand(data, query, missing)
    lost = sum(shard_for("demo", f"r-{i}", SHARDS) in missing for i in range(N))
    assert truth.share(missing) == pytest.approx(1 - lost / N)
    assert truth.expected(0, range(SHARDS)) == []


def test_with_a_filter_only_the_vectors_that_pass_count(data: Path) -> None:
    passing = np.arange(0, N, 9)  # 45 vectors: with four shards out some answers have fewer than k
    truth = truth_of(data, 20, passing)
    for missing in ({1}, {0, 1, 2, 3}, {0, 1, 2, 3, 4, 5}):
        assert truth.expected(3, missing) == by_hand(data, 3, missing, passing)
    assert len(truth.expected(3, {0, 1, 2, 3, 4, 5})) < 45


# ───────────────────────────── what each search returned ─────────────────────────────


def row(truth: cov.Truth, query: int, missing: list[int], **change: Any) -> dict[str, Any]:
    """The row of a search that an honest cluster answered without `missing`."""
    returned = truth.expected(query, missing)
    best = truth.expected(query, [])
    honest = {
        "op": "search",
        "query": query,
        "strict": False,
        "status": "partial" if missing else "ok",
        "coverage": (SHARDS - len(missing)) / SHARDS,
        "missing": missing,
        "returned": returned,
        "recall": len(set(returned) & set(best)) / K,
        "t_inv": 10.0 + query,
        "t_resp": 10.3 + query,
    }
    return honest | change


def refused(query: int, missing: list[int], **change: Any) -> dict[str, Any]:
    return {
        "op": "search",
        "query": query,
        "strict": True,
        "status": cov.REFUSED,
        "coverage": None,
        "missing": missing,
        "returned": [],
        "recall": None,
        "t_inv": 10.0 + query,
        "t_resp": 11.2 + query,
    } | change


def test_an_honest_cluster_is_always_right_and_the_recall_is_what_was_in_reach(data: Path) -> None:
    truth = truth_of(data)
    rows = [row(truth, q, missing) for q in range(QUERIES) for missing in ([], [1], [1, 4])]
    found = cov.answers(rows, truth, None)
    assert (found["judged"], found["wrong"], found["why"]) == (3 * QUERIES, 0, {})
    assert found["in_fault"] is None
    whole, one, two = found["by_coverage"]
    assert (whole["coverage"], one["coverage"], two["coverage"]) == (1.0, 0.875, 0.75)
    assert (whole["recall"], whole["min"], whole["intact"], whole["vectors"]) == (1, 1, 1, 1)
    assert 1 > one["recall"] > two["recall"] and one["intact"] < 1
    # the recall is the share of the true neighbours that live in the shards that answered
    near = [truth.shard_of[truth.expected(q, [])] for q in range(QUERIES)]
    assert one["recall"] == pytest.approx(np.mean([np.mean(shards != 1) for shards in near]))


def _swap(items: list[int]) -> list[int]:
    return [items[1], items[0], *items[2:]]


@pytest.mark.parametrize("missing", [[], [1]])
@pytest.mark.parametrize("wrong", ["lost", "other", "foreign", "order", "twice", "short"])
def test_every_wrong_result_is_caught(data: Path, missing: list[int], wrong: str) -> None:
    truth = truth_of(data)
    good = truth.expected(0, missing)
    after = by_hand_next(truth, 0, missing)
    returned: list[int | str] = {
        "lost": [*good[:4], *good[5:], after],  # the next one took the place of a true neighbour
        "other": [*good[:-1], after],
        "foreign": ["x-write-1", *good[1:]],
        "order": _swap(good),
        "twice": [*good[:-1], good[0]],
        "short": good[:-1],
    }[wrong]
    found = cov.answers([row(truth, 0, missing, returned=returned)], truth, None)
    assert found["why"] == {"results": 1}
    assert found["examples"][0]["expected"] == good


def by_hand_next(truth: cov.Truth, query: int, missing: list[int]) -> int:
    """The vector that comes right after the right answer."""
    near = [int(i) for i in truth.deep[query] if truth.shard_of[i] not in missing]
    return near[K]


def test_a_result_from_a_shard_that_did_not_answer_is_caught(data: Path) -> None:
    """The answer would be better than it can be: the label is false."""
    truth = truth_of(data)
    query = next(q for q in range(QUERIES) if 1 in truth.shard_of[truth.expected(q, [])])
    whole = truth.expected(query, [])
    assert cov.answers([row(truth, query, [1], returned=whole)], truth, None)["wrong"] == 1


@pytest.mark.parametrize(
    "change",
    [
        {"status": "ok"},  # it lost a shard and does not say so
        {"coverage": 1.0},
        {"coverage": 0.75},
        {"missing": []},
    ],
)
def test_a_false_label_is_caught(data: Path, change: dict[str, Any]) -> None:
    truth = truth_of(data)
    assert cov.answers([row(truth, 0, [1]) | change], truth, None)["why"] == {"label": 1}


def test_a_search_that_wants_everything_never_gets_a_part(data: Path) -> None:
    truth = truth_of(data)
    found = cov.answers([row(truth, 0, [1], strict=True), refused(1, [1])], truth, None)
    assert found["why"] == {"partial answer to a search that did not allow it": 1}
    assert found["unnamed"] == 0
    assert cov.answers([refused(1, [])], truth, None)["unnamed"] == 1


def test_only_the_searches_inside_the_fault_are_counted_apart(data: Path) -> None:
    truth = truth_of(data)
    rows = [
        row(truth, 0, [1]),  # 10.0 .. 10.3
        row(truth, 5, [1]),
        row(truth, 6, [], strict=True),
        refused(7, [1]),
        row(truth, 8, []) | {"status": "error:timeout", "returned": [], "coverage": None},
        row(truth, 9, [1]),  # ends after the fault: 19.0 .. 19.3
        {"op": "upsert"},
    ]
    found = cov.answers(rows, truth, (12.0, 19.2), asked=11.0)
    assert found["before_ms"] == pytest.approx(300)  # only the first one had ended by then
    assert cov.answers(rows, truth, (12.0, 19.2), asked=5.0)["before_ms"] is None
    inside = found["in_fault"]
    tolerant, strict = inside["tolerant"], inside["strict"]
    assert (tolerant["searches"], tolerant["partial"], tolerant["other"]) == (2, 1, 1)
    assert (strict["searches"], strict["complete"], strict["refused"]) == (2, 1, 1)
    assert tolerant["missing"] == strict["missing"] == [1]
    assert strict["ms"]["refused"]["p50"] == pytest.approx(1200)


# ───────────────────────────── before and during ─────────────────────────────


def replica(shard: int, applied: int, commit: int, ready: bool = True) -> dict[str, Any]:
    return {"shard": shard, "ready": ready, "applied_seq": applied, "commit_seq": commit}


@pytest.mark.parametrize(
    ("replicas", "expected"),
    [
        ([replica(0, 5, 5), replica(0, 5, 5), replica(1, 2, 2)], True),
        ([replica(0, 5, 5), replica(0, 4, 4)], False),  # behind, and it does not know it
        ([replica(0, 5, 5), replica(0, 5, 5, ready=False)], False),
        ([replica(0, 5, 5), {"shard": 0, "ready": False}], False),  # nobody answered for it
        ([], False),
    ],
)
def test_the_load_waits_until_every_replica_has_the_data(
    replicas: list[dict[str, Any]], expected: bool
) -> None:
    assert cov.settled({"body": {"replicas": replicas}}) is expected
    assert cov.settled(None) is False


def test_the_wait_ends_with_the_data_or_gives_up() -> None:
    late = iter([None, {"body": {"replicas": [replica(0, 1, 2)]}}])
    ready = {"body": {"replicas": [replica(0, 2, 2)]}}
    assert cov.wait_settled(lambda: next(late, ready), poll_s=0.01) is not None
    assert cov.wait_settled(lambda: None, timeout_s=0.05, poll_s=0.01) is None


def operation(item: str, op: str, start: float, end: float, **more: Any) -> dict[str, Any]:
    times = {"t_inv_mono": start, "t_resp_mono": end}
    return {"op": op, "collection": "demo", "id": item, "outcome": "ok", **times, **more}


def test_what_each_shard_served_during_the_fault() -> None:
    item = {shard_for("demo", f"a{i}", 2): f"a{i}" for i in range(20)}
    histories = [
        operation(item[0], "upsert", 9, 11),  # started before the fault
        operation(item[0], "upsert", 12, 13),
        operation(item[0], "upsert", 14, 21),  # confirmed when the fault was over
        operation(item[0], "upsert", 15, 16, outcome="timeout"),
        operation(item[1], "upsert", 11, 12, outcome="error"),
        operation(item[0], "get", 12, 13, consistency="strong"),
        operation(
            item[0], "get", 12, 13, consistency="strong", outcome="error", error_code="not_found"
        ),
        operation(
            item[1], "get", 12, 13, consistency="strong", outcome="error", error_code="unavailable"
        ),
        operation(item[1], "get", 12, 13, consistency="eventual"),
        {"op": "search", "t_inv_mono": 12, "t_resp_mono": 13, "outcome": "ok"},
    ]
    served = cov.service_per_shard(histories, (10, 20), 2, rn.READ_LEVELS, rn.WRITE_OPS)
    assert (served["s0"]["writes"], served["s0"]["writes_failed"]) == (1, 2)
    assert (served["s1"]["writes"], served["s1"]["writes_failed"]) == (0, 1)
    assert (served["s0"]["gap_s"], served["s1"]["gap_s"]) == (7, 10)
    assert served["s0"]["reads"]["strong"] == 2 and served["s1"]["reads"]["eventual"] == 1
    assert served["s1"]["reads_failed"]["strong"] == 1


# ───────────────────────────── the verdict ─────────────────────────────


def shard(writes: int = 9, eventual: int = 9, strong: int = 9) -> dict[str, Any]:
    reads = {"eventual": eventual, "read_your_writes": strong, "strong": strong}
    none = dict.fromkeys(reads, 0)
    return {"writes": writes, "writes_failed": 0, "gap_s": 0.3, "reads": reads} | {
        "reads_failed": none
    }


def kind(**change: Any) -> dict[str, Any]:
    base = {"searches": 5, "complete": 0, "partial": 0, "refused": 0, "other": 0}
    return base | {"ms": {}, "missing": [1]} | change


def judged(**change: Any) -> dict[str, Any]:
    inside = {"tolerant": kind(partial=5), "strict": kind(refused=5)}
    whole = {"searches": 10, "judged": 5, "wrong": 0, "why": {}, "examples": [], "unnamed": 0}
    return whole | {"by_coverage": [], "in_fault": inside, "before_ms": 30.0} | change


DEAD = shard(0, 0, 0)
P2_RUN = GOOD_FAULT | {
    "settled_s": 0.2,
    "answers": judged(),
    "service_in_fault": {"s0": shard(), "s1": DEAD},
}


def inside(tolerant: dict[str, Any], strict: dict[str, Any]) -> dict[str, Any]:
    return {"answers": judged(in_fault={"tolerant": tolerant, "strict": strict})}


@pytest.mark.parametrize(
    ("change", "place", "message"),
    [
        ({}, None, ""),
        ({"answers": judged(why={"results": 2})}, "broken", "2 búsquedas mal"),
        ({"answers": judged(why={"results": 2}), "settled_s": None}, "review", "atrasada"),
        ({"answers": judged(why={"label": 2}), "settled_s": None}, "broken", "label"),
        ({"answers": judged(unnamed=3)}, "review", "qué shards faltan"),
        (inside(kind(searches=0), kind(refused=5)), "unusable", "ninguna búsqueda empezó"),
        (inside(kind(partial=5), kind(searches=0)), "unusable", "todo o nada"),
        (inside(kind(partial=4, other=1), kind(refused=5)), "review", "sin respuesta"),
        (inside(kind(partial=4, complete=1), kind(refused=5)), "review", "etiqueta"),
        (inside(kind(partial=5, missing=[1, 6]), kind(refused=5)), "review", "también s6"),
        ({"service_in_fault": {"s0": shard(), "s1": shard(1, 0, 0)}}, "unusable", "s1 siguió"),
        ({"service_in_fault": {"s0": shard(0), "s1": DEAD}}, "broken", "s0 dejó de servir"),
        ({"service_in_fault": {"s0": shard(strong=0), "s1": DEAD}}, "broken", "s0 dejó"),
        ({"failover": {"per_shard": {"s1": {"failover_s": 23.1}}}}, None, ""),
        ({"failover": {"per_shard": {"s1": {"failover_s": None}}}}, "review", "s1 no volvió"),
        ({"answers": judged(before_ms=99.0)}, None, ""),
        ({"answers": judged(before_ms=230.0)}, "review", "230 ms de mediana antes"),
        # on a host that was slow already, a healthy shard that stops accuses nobody
        (
            {
                "answers": judged(before_ms=230.0),
                "service_in_fault": {"s0": shard(0), "s1": DEAD},
            },
            "review",
            "s0 dejó de servir",
        ),
    ],
)
def test_the_verdict_of_a_shard_that_is_out(
    tmp_path: Path, change: dict[str, Any], place: str | None, message: str
) -> None:
    s = catalog(x={"course": ["P2"], "faults": [OUT]})["x"]
    found = verdict(s, make_run(tmp_path, fault=True), P2_RUN | change)
    assert [k for k, texts in found.items() if texts] == ([place] if place else []), found
    assert place is None or message in " ".join(found[place])


def test_without_a_majority_nothing_is_confirmed_and_strong_does_not_answer(tmp_path: Path) -> None:
    faults = [f"node-kill:n{i}" for i in (3, 4, 5)]
    args = {"scenario": "e2", "beyond-tolerance": True}
    s = catalog(x={"course": ["P2"], "args": args, "faults": faults})["x"]
    run_dir = make_run(tmp_path, fault=True)
    calm = shard(0, 9, 0)
    reads = {"checked": True, "all": {}, "majority": False}
    searches = inside(kind(complete=5, missing=[]), kind(complete=5, missing=[]))
    good = P2_RUN | searches | {"reads_in_fault": reads, "service_in_fault": {"s0": calm}}
    assert not any(verdict(s, run_dir, good).values())
    for served in (shard(1, 9, 0), shard(0, 9, 1)):
        broken = verdict(s, run_dir, good | {"service_in_fault": {"s0": served}})["broken"]
        assert "sin mayoría" in broken[0]
    # with a majority, confirming them is the right thing to do
    majority = {"checked": True, "all": {}, "majority": True}
    assert not verdict(
        s, run_dir, good | {"reads_in_fault": majority, "service_in_fault": {"s0": shard()}}
    )["broken"]


def test_every_run_with_searches_is_judged_not_only_p2_and_p3(tmp_path: Path) -> None:
    s = catalog(x={})["x"]
    found = verdict(
        s, make_run(tmp_path), GOOD | {"settled_s": 0.1, "answers": judged(why={"results": 1})}
    )
    assert "mal contestadas" in found["broken"][0]


# ───────────────────────────── a whole run ─────────────────────────────


@pytest.mark.parametrize("scenario", [["e2"], ["e1"], ["mix", "--write-percent", "20"]])
def test_half_of_the_searches_ask_for_everything_and_all_are_judged(
    stub_port: int, tmp_path: Path, scenario: list[str]
) -> None:
    data = run(stub_port, tmp_path, "p2", "--scenario", *scenario, "--strict-half")
    lines = (tmp_path / "p2" / "client" / "answers.jsonl").read_text(encoding="utf-8").splitlines()
    kept = [json.loads(line) for line in lines]
    assert len(kept) == data["completed_searches"] == data["answers"]["judged"]
    assert abs(2 * sum(a["strict"] for a in kept) - len(kept)) <= 4  # each client, one in two
    assert data["answers"]["wrong"] == 0 and data["settled_s"] is not None
    assert [c["recall"] for c in data["answers"]["by_coverage"]] == [1.0]
    report = (tmp_path / "p2" / "report.md").read_text(encoding="utf-8")
    assert "Every search against the exact answer" in report


def test_without_the_option_no_search_asks_for_everything(stub_port: int, tmp_path: Path) -> None:
    run(stub_port, tmp_path, "plain", "--scenario", "e2")
    lines = (tmp_path / "plain" / "client" / "answers.jsonl").read_text(encoding="utf-8")
    assert '"strict": true' not in lines
    archive_run(tmp_path / "plain", tmp_path / "dest", "plain")
    with tarfile.open(tmp_path / "dest" / "plain" / "client" / "histories.tar.gz") as tar:
        assert "client/answers.jsonl" in tar.getnames()


def test_the_option_needs_searches(tmp_path: Path) -> None:
    base = ["--run-id", "bad", "--output-dir", str(tmp_path), "--scenario", "e3"]
    assert rn.main([*base, "--strict-half"]) == 1


def test_a_server_that_loses_a_result_is_caught_by_a_whole_run(
    stub_port: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = StubBackend.search

    async def lossy(self: StubBackend, req: Any) -> Any:
        found = await original(self, req)
        object.__setattr__(found, "hits", found.hits[:-1])
        return found

    monkeypatch.setattr(StubBackend, "search", lossy)
    data = run(stub_port, tmp_path, "lossy", "--scenario", "e2")
    assert data["answers"]["wrong"] == data["answers"]["judged"] > 0


@pytest.fixture
def real_gateway() -> Iterator[tuple[int, FakeCluster]]:
    """The gateway of the cluster over HTTP, with three nodes and 8 shards behind it."""
    fake = FakeCluster(
        {n: "127.0.0.1:0" for n in ("n1", "n2", "n3")}, SHARDS, load_config(LOCAL).collection_specs
    )
    started: queue.Queue[int] = queue.Queue()
    stop = threading.Event()

    async def serve() -> None:
        await fake.start()
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = int(s.getsockname()[1])
        app = build_app(config_for(fake), node_id="n1", configure_logging=False)
        server = uvicorn.Server(uvicorn.Config(app, port=port, log_level="warning"))
        task = asyncio.create_task(server.serve())
        while not server.started:
            await asyncio.sleep(0.02)
        started.put(port)
        while not stop.is_set():
            await asyncio.sleep(0.05)
        server.should_exit = True
        await task
        await fake.stop()

    thread = threading.Thread(target=lambda: asyncio.run(serve()), daemon=True)
    thread.start()
    try:
        yield started.get(timeout=20), fake
    finally:
        stop.set()
        thread.join(timeout=20)


def test_the_real_gateway_without_a_shard_is_right_about_the_other_seven(
    real_gateway: tuple[int, FakeCluster], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P2 and P3 from end to end: the shard dies on every node when the data is loaded."""
    port, fake = real_gateway
    original = rn.run_search_workload

    def workload(**options: Any) -> list[dict[str, Any]]:
        for node in fake.node_ids:
            fake.set_mode(node, "down", [1])
        return original(**options)

    monkeypatch.setattr(rn, "run_search_workload", workload)
    options = ["--scenario", "e2", "--strict-half", "--max-retries", "1"]
    data = run(port, tmp_path, "p3", *options)
    found = data["answers"]
    assert (found["wrong"], found["unnamed"]) == (0, 0), found["examples"]
    (level,) = found["by_coverage"]  # every answer lost the same shard
    assert level["coverage"] == 0.875 and level["recall"] < 1.0
    rows = [
        json.loads(line)
        for line in (tmp_path / "p3" / "client" / "answers.jsonl").read_text("utf-8").splitlines()
    ]
    assert {(r["strict"], r["status"]) for r in rows} == {(False, "partial"), (True, cov.REFUSED)}
    assert all(r["missing"] == [1] for r in rows)
    assert data["recall_at_k"] == pytest.approx(level["recall"])  # the refused ones have none


def test_the_record_shows_the_recall_and_what_each_shard_served(tmp_path: Path) -> None:
    s = catalog(x={"course": ["P2"], "faults": [OUT], "args": {"strict-half": True}})["x"]
    levels = [
        {"coverage": c, "searches": 5, "recall": r, "min": 0.4, "intact": 0.25, "vectors": v}
        for c, r, v in ((1.0, 1.0, 1.0), (0.875, 0.8712, 0.874))
    ]
    data = P2_RUN | {"answers": judged(by_coverage=levels), "strict_half": True}
    text = record_f3.render(s, make_run(tmp_path, fault=True), data)
    assert "| 0,875 | 5 | 0,874 | 0,8712 | 0,4 | 25,0 % |" in text
    assert "| Todo o nada | 5 | 0 | 0 | 5 | 0 | s1 |" in text
    assert "| s1 | 0 / 0 |" in text and "allow_partial=false" in text
    assert "Mediana antes de pedir el fallo: 30,0 ms" in text
