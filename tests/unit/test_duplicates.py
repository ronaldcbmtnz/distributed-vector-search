"""F9: the load that delivers every write twice, and what it counts."""

from __future__ import annotations

import dataclasses
import json
import queue
import threading
import time
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from experiments import record_f3, workloads
from experiments import runner_native as rn
from experiments.analysis import load_histories
from experiments.exp_native import verdict
from tests.unit.test_catalog_f3 import catalog
from tests.unit.test_exp_native import GOOD
from tools.stub_server.backend import StubBackend

WRITES = 40


@pytest.fixture
def stub(stub_port: int, monkeypatch: pytest.MonkeyPatch) -> int:
    monkeypatch.setenv("DVS_RUN_ID", "a-stub-writes-no-logs")
    return stub_port


def run(port: int, out: Path, *options: str) -> dict[str, Any]:
    """Two names of the same stub play two gateways."""
    size = ["--vectors", "50", "--queries", str(WRITES), "--n-clusters", "4", "--clients", "4"]
    urls = f"http://127.0.0.1:{port},HTTP://127.0.0.1:{port}"
    base = ["--run-id", "twice", "--gateways", urls, "--output-dir", str(out)]
    assert rn.main([*base, *size, "--scenario", "duplicate", *options]) == 0
    data: dict[str, Any] = json.loads((out / "twice" / "run.json").read_text(encoding="utf-8"))
    return data


def copies(run_dir: Path) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for h in load_histories(run_dir / "client"):
        if "-copy-" in h["client_id"]:
            out.setdefault(h["request_id"], []).append(h)
    return out


def test_both_copies_leave_at_once_through_two_gateways(stub: int, tmp_path: Path) -> None:
    data = run(stub, tmp_path, "--resend-after", "0")
    twice = data["duplicates"]
    assert (twice["writes"], twice["both_confirmed"], twice["same_answer"]) == (WRITES,) * 3
    assert twice["one_confirmed"] == 0 and twice["overlapped"] > 0
    assert twice["after_newer"] == 0  # every write has its own id
    # the stub writes no storage logs: unknown is not zero
    assert (twice["from_table"], twice["by_new_leader"]) == (None, None)
    assert data["history_check"]["ok"] is True and data["completed_writes"] == 2 * WRITES
    pairs = copies(tmp_path / "twice")
    assert all(len({h["gateway"] for h in pair}) == 2 for pair in pairs.values())


def test_a_copy_that_ends_first_does_not_break_the_last_pair(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The second copy waits, the first one arrives, is answered at once and is over: the second
    one may not have woken up yet."""

    class FirstArrivesLast:
        def __init__(self) -> None:
            self.queue: queue.SimpleQueue[Any] = queue.SimpleQueue()

        def put(self, item: Any) -> None:
            self.queue.put(item)
            time.sleep(0.002 if item is not None else 0)

        def get(self) -> Any:
            return self.queue.get()

    class NoClient:
        def __init__(self, **_: Any) -> None: ...
        def __enter__(self) -> NoClient:
            return self

        def __exit__(self, *_: object) -> None: ...

    monkeypatch.setattr(workloads, "SimpleQueue", FirstArrivesLast)
    monkeypatch.setattr(workloads, "DVSClient", NoClient)
    monkeypatch.setattr(workloads, "_upsert", lambda *_, **__: {})
    for _ in range(5):
        rows = workloads.run_duplicate_workload(
            base_url="http://a,http://b",
            api_key="k",
            collection="c",
            queries=np.zeros((1, 2)),
            writes=24,
            resend_after_ms=0,
            clients=8,
            run_id="r",
            history_dir=Path("."),
            workload_started=threading.Event(),
        )
        assert len(rows) == 48


def test_a_late_copy_does_not_undo_a_newer_version(stub: int, tmp_path: Path) -> None:
    data = run(stub, tmp_path, "--resend-after", "300", "--hot-shard", "0")
    twice = data["duplicates"]
    assert twice["same_answer"] == twice["both_confirmed"] == WRITES
    assert twice["after_newer"] > 0 and twice["overlapped"] == 0
    assert data["history_check"]["ok"] is True
    for pair in copies(tmp_path / "twice").values():
        first, second = sorted(pair, key=lambda h: h["t_inv_mono"])
        # the 300 ms count from just before the first copy leaves, which a busy machine delays
        assert second["t_inv_mono"] - first["t_inv_mono"] > 0.2


def test_a_system_without_deduplication_is_caught(
    stub: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write, sent = StubBackend.write, 0

    async def forgetful(self: StubBackend, ops: Any) -> Any:
        nonlocal sent
        sent += 1
        return await write(
            self, [dataclasses.replace(op, request_id=f"{op.request_id}-{sent}") for op in ops]
        )

    monkeypatch.setattr(StubBackend, "write", forgetful)
    data = run(stub, tmp_path, "--resend-after", "0")
    assert data["duplicates"]["same_answer"] == 0
    assert data["history_check"]["violations"]["duplicate_applied"] == WRITES


# ───────────────────────────── the counts ─────────────────────────────


def write(
    copy: str, request: str, t: tuple[float, float], seq: int | None, item: str = "x", gw: int = 1
) -> dict[str, Any]:
    token = None if seq is None else {"shard": 0, "seq": seq}
    return {
        "client_id": f"r-copy-00-{copy}",
        "op": "upsert",
        "id": item,
        "request_id": request,
        "t_inv_mono": t[0],
        "t_resp_mono": t[1],
        "outcome": "timeout" if seq is None else "ok",
        "token": token,
        "result_summary": None if seq is None else {"created": True, "token": token},
        "gateway": f"http://127.0.0.1:{8080 + gw}",
    }


def test_the_hard_cases_are_counted_apart() -> None:
    histories = [
        write("a", "together", (1.0, 1.5), 5, "p"),
        write("b", "together", (1.0, 1.5), 5, "p", gw=2),
        write("a", "same-gateway", (1.0, 1.5), 6, "q"),
        write("b", "same-gateway", (1.0, 1.5), 6, "q"),
        write("a", "old", (2.0, 2.1), 7),
        write("a", "newer", (2.2, 2.3), 8),
        write("b", "old", (5.0, 5.1), 7, gw=2),  # x is already at 8
        write("b", "newer", (5.2, 5.3), 8, gw=2),  # x is still at 8
        write("a", "lost", (6.0, 7.0), None, "z"),
        write("b", "lost", (9.0, 9.1), 9, "z", gw=2),  # the late copy tells what happened
        {**write("a", "other", (1.0, 1.1), 3), "client_id": "r-loader"},
    ]
    logs = ({"together": "n1", "old": "n1", "newer": "n2"}, {"old": {"n3"}, "newer": {"n2"}})
    assert rn.duplicates(histories, logs) == {
        "writes": 5,
        "both_confirmed": 4,
        "one_confirmed": 1,
        "same_answer": 4,
        "overlapped": 1,
        "after_newer": 1,
        "from_table": 2,
        "by_new_leader": 1,  # `old`: confirmed by n1, answered again by n3
    }


def test_who_answered_reads_the_storage_logs(tmp_path: Path) -> None:
    assert rn.who_answered(tmp_path) is None
    lines = {
        "n1": [{"event": "write.committed", "node_id": "n1", "request_id": "r1"}],
        "n2": [
            {"event": "write.dedup_hit", "node_id": "n2", "request_id": "r1"},
            {"event": "raft.leader_elected", "node_id": "n2"},
        ],
    }
    for node, events in lines.items():
        text = "\n".join(json.dumps(e) for e in events) + '\n{"event": "write.dedup_hit", "no'
        (tmp_path / f"storage-{node}.jsonl").write_text(text, encoding="utf-8")
    assert rn.who_answered(tmp_path) == ({"r1": "n1"}, {"r1": {"n2"}})


def test_extra_positions_are_the_ones_no_confirmed_write_explains() -> None:
    def status(*applied: tuple[int, int]) -> dict[str, Any]:
        return {"body": {"replicas": [{"shard": s, "applied_seq": a} for s, a in applied]}}

    before = status((0, 1), (0, 1), (1, 1))
    histories = [
        write("a", "r1", (1.0, 1.1), 2),
        write("b", "r1", (1.0, 1.1), 2),
        write("a", "r2", (1.0, 1.1), None),
    ]
    assert rn.extra_positions(histories, before, status((0, 1), (0, 2), (1, 1))) == 0
    assert rn.extra_positions(histories, before, status((0, 3), (0, 2), (1, 1))) == 1
    assert rn.extra_positions(histories, before, None) is None
    assert rn.extra_positions(histories, before, status((0, 3))) is None  # s1 is missing
    assert rn.unanswered(histories) == 1
    assert rn.unanswered([*histories, write("b", "r2", (2.0, 2.1), 3)]) == 0


# ───────────────────────────── verdict and record ─────────────────────────────

FINE = {
    "writes": 100,
    "both_confirmed": 100,
    "one_confirmed": 0,
    "same_answer": 100,
    "overlapped": 90,
    "after_newer": 0,
    "from_table": 10,
    "by_new_leader": 0,
    "extra_positions": 0,
    "new_leaders": 0,
    "unanswered": 0,
}


def test_the_verdict_asks_for_the_case_that_each_entry_is_about(tmp_path: Path) -> None:
    (tmp_path / "client").mkdir()

    def judge(after: int, faults: list[str], **changed: Any) -> dict[str, list[str]]:
        args = {"scenario": "duplicate", "resend-after": after}
        s = catalog(x={"course": ["F9"], "args": args, "faults": faults})["x"]
        data = {**GOOD, "resend_after_ms": after, "duplicates": {**FINE, **changed}}
        if faults:
            data |= {"fault_status": "recovered", "reads_in_fault": {"checked": True}}
        return verdict(s, tmp_path, data)

    assert judge(0, []) == {"unusable": [], "broken": [], "review": []}
    assert "a la vez" in judge(0, [], overlapped=0)["unusable"][0]
    assert "3 escrituras" in judge(0, [], same_answer=97)["broken"][0]
    assert (
        "2 posiciones" in judge(0, [], extra_positions=6, new_leaders=3, unanswered=1)["review"][0]
    )
    assert judge(0, [], extra_positions=6, new_leaders=6)["review"] == []
    assert "sin estado" in judge(0, [], extra_positions=None)["review"][0]
    kill = ["node-kill:leader:s0"]
    assert "líder distinto" in judge(3000, kill)["unusable"][0]
    assert judge(3000, kill, by_new_leader=4)["unusable"] == []


def test_the_record_has_the_table_of_the_copies() -> None:
    table = record_f3._duplicates_table({**FINE, "from_table": None})
    assert "| Con la misma respuesta (token y `created`) | 100 |" in table
    assert "| Duplicado contestado con el resultado guardado | — |" in table
