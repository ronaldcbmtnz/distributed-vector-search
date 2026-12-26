"""F11: the load that writes an id and reads it back a while later, and what it counts."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import pytest

from dvs.core.hashing import shard_for
from dvs.core.model import GetResult, ShardInfo, ShardMap
from experiments import record_f3
from experiments import runner_native as rn
from experiments import workloads as wl
from experiments.analysis import load_histories, read_latencies
from experiments.exp_native import verdict
from tests.unit.test_catalog_f3 import catalog
from tests.unit.test_exp_native import GOOD
from tools.stub_server.backend import StubBackend

LAG_S = 0.4  # how late the "followers" of the stub are
READS = 4


@pytest.fixture
def late_stub(stub_port: int, monkeypatch: pytest.MonkeyPatch) -> int:
    """A stub with 3 shards where an `eventual` read shows a write only LAG_S after it."""
    old: dict[str, tuple[float, Any]] = {}  # id -> when it was last written, and what it had before
    write, get = StubBackend.write, StubBackend.get

    async def late_write(self: StubBackend, ops: Any) -> Any:
        for op in ops:
            old[op.id] = (time.monotonic(), self._core.get(op.collection, op.id))
        return await write(self, ops)

    async def late_get(self: StubBackend, c: str, vid: str, level: Any, *rest: Any) -> GetResult:
        written_at, before = old.get(vid, (0.0, None))
        if level == "eventual" and time.monotonic() - written_at < LAG_S:
            return GetResult("ok" if before else "not_found", 0, "stub/r0", 0, before)
        return await get(self, c, vid, level, *rest)

    async def three_shards(self: StubBackend) -> ShardMap:
        return ShardMap(1, tuple(ShardInfo(s, "stub/r0", ("stub/r0",), ("stub",)) for s in "012"))

    monkeypatch.setattr(StubBackend, "write", late_write)
    monkeypatch.setattr(StubBackend, "get", late_get)
    monkeypatch.setattr(StubBackend, "shard_map", three_shards)
    monkeypatch.setattr(wl, "SETTLE_S", LAG_S + 0.1)
    monkeypatch.setenv("DVS_RUN_ID", "a-stub-writes-no-logs")
    return stub_port


def run(port: int, out: Path, *options: str) -> int:
    size = ["--vectors", "50", "--queries", str(READS), "--n-clusters", "4", "--dim", "128"]
    base = ["--run-id", "back", "--gateways", f"http://127.0.0.1:{port}", "--output-dir", str(out)]
    return rn.main([*base, *size, "--scenario", "read-back", *options])


def test_only_eventual_misses_its_own_write_and_only_for_a_while(
    late_stub: int, tmp_path: Path
) -> None:
    delays = ["--read-after", f"0,{round(1000 * LAG_S) + 200}"]
    assert run(late_stub, tmp_path, "--clients", "3", *delays) == 0
    data = json.loads((tmp_path / "back" / "run.json").read_text(encoding="utf-8"))
    assert data["read_after_ms"] == [0, 600] and data["history_check"]["ok"] is True
    cells = {(c["level"], c["delay_ms"]): c for c in data["read_back"]["cells"]}
    assert len(cells) == 6 and all(c["reads"] == READS for c in cells.values())
    missed = {key: c["missed"] for key, c in cells.items() if c["missed"]}
    assert missed == {("eventual", 0): READS}
    # the monotonic clock of Windows moves in steps of 15.6 ms
    assert all(c["waited_ms"] > c["delay_ms"] - 20 for c in cells.values())
    # the stub writes no gateway logs: unknown is not zero
    assert {c["redirected"] for c in cells.values()} == {None}
    report = (tmp_path / "back" / "report.md").read_text(encoding="utf-8")
    assert "4 times per consistency level and delay" in report
    assert "| `eventual` | 0 |" in report
    # a late read shows the version before, so it is not counted as an error of the load
    rows = read_latencies(tmp_path / "back" / "client" / "latencies.csv")
    assert {r["status"] for r in rows} == {"ok"}


def test_each_client_has_a_shard_and_a_level_for_itself(late_stub: int, tmp_path: Path) -> None:
    assert run(late_stub, tmp_path, "--clients", "3", "--read-after", "0,5") == 0
    mine: dict[str, set[Any]] = {}
    for h in load_histories(tmp_path / "back" / "client"):
        if "-back-" in str(h["client_id"]):
            seen = mine.setdefault(h["client_id"], set())
            seen.add(("shard", shard_for("demo", h["id"], 3)))
            if h["op"] == "get":
                seen.add(("level", h["consistency"]))
    assert sorted(mine.values(), key=str) == sorted(
        ({("shard", s), ("level", level)} for s, level in enumerate(rn.READ_LEVELS)), key=str
    )


def test_more_clients_than_shards_are_refused(
    late_stub: int, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(late_stub, tmp_path, "--clients", "6", "--read-after", "0") == 1
    assert "needs a shard per client: there are 3" in capsys.readouterr().err


@pytest.mark.parametrize("text", ["0,0", "-1", "10001", "", "a", "5,"])
def test_bad_delays_are_refused(text: str) -> None:
    with pytest.raises(SystemExit):
        rn._parser().parse_args(["--run-id", "x", f"--read-after={text}"])


# ───────────────────────────── what is counted ─────────────────────────────

IDS = {0: {0: "a", 50: "b"}, 1: {0: "c", 50: "d"}}


def op(kind: str, item: str, t: float, seq: int | None, level: str = "", **extra: Any) -> dict:
    shape = {"token": {"shard": 0, "seq": seq}} if kind == "upsert" else {"consistency": level}
    summary = {"result_summary": {"seq": seq}} if kind == "get" else {}
    times = {"t_inv_mono": t, "t_resp_mono": t + 0.001}
    base = {"client_id": "r-back-00", "op": kind, "id": item, "outcome": "ok"}
    return {**base, **times, **shape, **summary, **extra}


def cell(result: dict[str, Any], level: str, delay: int) -> dict[str, Any]:
    return next(c for c in result["cells"] if (c["level"], c["delay_ms"]) == (level, delay))


def test_a_read_is_judged_by_the_last_confirmed_write_of_its_id() -> None:
    failed = {"outcome": "error", "http_status": 503, "error_code": "unavailable"}
    absent = {"outcome": "error", "http_status": 404, "error_code": "not_found"}
    histories = [
        op("upsert", "a", 1.0, 10),
        op("get", "a", 1.1, 10, "eventual"),
        op("upsert", "a", 2.0, 12),
        op("get", "a", 2.1, 10, "eventual"),  # the version before
        op("upsert", "a", 3.0, 14),
        op("get", "a", 3.1, None, "eventual", **absent),  # not even the version before
        op("upsert", "a", 4.0, 16),
        op("get", "a", 4.1, None, "eventual", **failed),  # nobody answered: it saw nothing
        op("upsert", "a", 5.0, None, outcome="timeout", token=None),
        op("get", "a", 5.1, 16, "eventual"),  # of an unknown write nothing can be said
        op("upsert", "b", 6.0, 18),
        op("get", "b", 6.051, 18, "eventual"),
        op("get", "a", 9.0, 16, "strong", client_id="r-final-00"),  # not of this load
    ]
    result = rn.read_back(histories, IDS, {})
    now = cell(result, "eventual", 0)
    assert (now["reads"], now["missed"], now["failed"]) == (3, 2, 1)
    later = cell(result, "eventual", 50)
    assert (later["reads"], later["missed"], later["waited_ms"]) == (1, 0, 50.0)
    assert (
        cell(result, "strong", 0)["reads"] == 0 and cell(result, "strong", 0)["waited_ms"] is None
    )


def test_a_redirect_belongs_to_the_read_whose_token_the_replica_lacked() -> None:
    level = "read_your_writes"
    histories = [
        op("upsert", "c", 1.0, 10),
        op("get", "c", 1.1, 10, level),
        op("upsert", "d", 2.0, 11),
        op("get", "d", 2.1, 11, level),
        op("upsert", "c", 3.0, 12),
        op("get", "c", 3.1, 12, level),
    ]
    # a replica at 9 lacked 10 and one at 11 lacked 12: both reads waited 0 ms
    result = rn.read_back(histories, IDS, {1: [9, 11]})
    assert cell(result, level, 0)["redirected"] == 2 and cell(result, level, 50)["redirected"] == 0
    assert result["unexplained_redirects"] == 0
    # a second one for the same read, one after the last token, and one in another shard
    result = rn.read_back(histories, IDS, {1: [9, 9, 12], 0: [3]})
    assert cell(result, level, 0)["redirected"] == 1
    assert result["unexplained_redirects"] == 3
    assert rn.read_back(histories, IDS, None)["unexplained_redirects"] is None


def test_the_redirects_of_searches_and_of_other_runs_are_not_counted(tmp_path: Path) -> None:
    window = ("2026-12-25T10:00:00.000Z", "2026-12-25T10:05:00.000Z")
    assert rn.stale_redirects(tmp_path, *window) is None
    ts = "2026-12-25T10:01:00.000Z"
    event = {"ts": ts, "event": "search.stale_redirect", "shard": 2, "applied_seq": 7}
    earlier = {**event, "ts": "2026-12-25T09:59:00.000Z"}  # another run on the same cluster
    lines = [earlier, event, {**event, "query_id": "q1"}, {"ts": ts, "event": "search.done"}]
    text = "\n".join(json.dumps(line) for line in lines) + '\n{"event":"search.stale_redirect","sh'
    (tmp_path / "gateway-n1.jsonl").write_text(text, encoding="utf-8")
    assert rn.stale_redirects(tmp_path, *window) == {2: [7]}


# ───────────────────────────── verdict and record ─────────────────────────────


def cells(**changed: dict[str, Any]) -> dict[str, Any]:
    base = {"delay_ms": 0, "reads": 200, "missed": 0, "redirected": 0, "failed": 0}
    levels = [
        {"level": level, **base, "waited_ms": 0.3, **changed.get(level, {})}
        for level in rn.READ_LEVELS
    ]
    return {"cells": levels, "unexplained_redirects": 0}


def test_a_token_that_does_not_show_its_write_breaks_a_guarantee(tmp_path: Path) -> None:
    entry = {"scenario": "read-back", "clients": 3, "read-after": "0,50,150"}
    s = catalog(x={"course": ["F11", "P5"], "args": entry})["x"]
    (tmp_path / "client").mkdir()

    def judge(back: dict[str, Any]) -> dict[str, list[str]]:
        return verdict(s, tmp_path, {**GOOD, "read_back": back})

    fine = judge(cells(eventual={"missed": 150}))
    assert fine == {"unusable": [], "broken": [], "review": []}  # eventual promises nothing
    assert "2 lecturas" in judge(cells(read_your_writes={"missed": 2}))["broken"][0]
    assert "1 lecturas" in judge(cells(strong={"missed": 1}))["broken"][0]
    assert "sin lecturas" in judge(cells(strong={"reads": 0}))["unusable"][0]
    assert "3 redirecciones" in judge({**cells(), "unexplained_redirects": 3})["review"][0]
    assert "sin logs" in judge({**cells(), "unexplained_redirects": None})["review"][0]


def test_the_record_has_the_table_of_the_window() -> None:
    back = cells(eventual={"missed": 151}, strong={"redirected": None})
    table = record_f3._read_back_table(back)
    assert "| `eventual` | 0 | 0,3 | 200 | 151 (75,5 %) | 0 (0,0 %) | 0 |" in table
    assert "| `strong` | 0 | 0,3 | 200 | 0 (0,0 %) | — | 0 |" in table


def test_the_record_does_not_count_reads_by_id_as_writes(late_stub: int, tmp_path: Path) -> None:
    assert run(late_stub, tmp_path, "--clients", "3", "--read-after", "0") == 0
    data = json.loads((tmp_path / "back" / "run.json").read_text(encoding="utf-8"))
    n = record_f3.numbers(tmp_path / "back", data)
    assert (n["writes"], n["gets"]) == (3 * READS + 3, 3 * READS)  # and the first version of each
    text = "\n".join(record_f3._runner_table(tmp_path / "back", data))
    assert f"| Lecturas por id | {3 * READS} |" in text
