"""P6 and W6: the bulk load as the workload, with a fault in the middle of it."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from dvs.client.errors import APIError, TransportError
from experiments import record_f3
from experiments import runner_native as rn
from experiments.analysis import load_histories
from tests.unit.test_runner_native import dataset
from tools.stub_server.backend import StubBackend


class Batches:
    """Answers each batch with the next of `answers`: an exception, or the ids it does not
    confirm. Afterwards it confirms everything."""

    def __init__(self, *answers: Exception | set[str]) -> None:
        self.answers = list(answers)
        self.sent: list[list[tuple[str, str]]] = []

    def batch(self, collection: str, items: list[dict[str, Any]]) -> dict[str, Any]:
        self.sent.append([(item["id"], item["request_id"]) for item in items])
        answer = self.answers.pop(0) if self.answers else set()
        if isinstance(answer, Exception):
            raise answer
        error = {"error": {"code": "unavailable"}}
        bad = [item["id"] in answer for item in items]
        return {"results": [{"ok": not b, **(error if b else {})} for b in bad]}


def bulk(client: Batches, tmp_path: Path) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    started = threading.Event()
    result = rn.bulk_load(client, "demo", dataset(tmp_path), "r1", 5, started)  # type: ignore[arg-type]
    assert started.is_set()
    return result


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(rn.time, "sleep", lambda s: None)


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (TransportError("request timed out", timeout=True), "TransportError"),
        (APIError("no", status_code=503, error_code="unavailable"), "unavailable"),
        (APIError("busy", status_code=429, error_code="overloaded"), "overloaded"),
    ],
)
def test_a_batch_without_an_answer_is_sent_again_with_the_same_request_ids(
    failure: Exception, code: str, tmp_path: Path, no_sleep: None
) -> None:
    client = Batches(failure)
    rows, load = bulk(client, tmp_path)
    assert len(client.sent) == 2 and client.sent[0] == client.sent[1]
    assert load["loaded"] == 5 and load["retried_items"] == 5
    assert load["item_errors"] == {code: 5} and load["split_batches"] == 0
    assert [r["status"] for r in rows] == ["error:unconfirmed_items:5", "ok"]


def test_a_refused_batch_stops_the_load(tmp_path: Path, no_sleep: None) -> None:
    client = Batches(APIError("bad key", status_code=401, error_code="unauthorized"))
    with pytest.raises(APIError, match="bad key"):
        bulk(client, tmp_path)
    assert len(client.sent) == 1


def test_a_batch_confirmed_in_part_sends_again_only_the_rest(
    tmp_path: Path, no_sleep: None
) -> None:
    client = Batches({"r1-v1", "r1-v3"})
    rows, load = bulk(client, tmp_path)
    assert [item for item, _ in client.sent[1]] == ["r1-v1", "r1-v3"]
    assert (load["batches"], load["split_batches"], load["retried_items"]) == (2, 1, 2)
    assert load["item_errors"] == {"unavailable": 2} and load["loaded"] == 5
    assert rows[0]["status"] == "error:unconfirmed_items:2"


class ScriptedFaults:
    """Instead of the injector: only the journal, with the times of the real one."""

    def __init__(self, run_dir: Path) -> None:
        self.journal = run_dir / "faults.jsonl"

    def _record(self, event: str, **data: Any) -> None:
        with self.journal.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"event": event, "mono": time.monotonic(), **data}) + "\n")

    def plan(self, faults: Sequence[Any], *, beyond_tolerance: bool) -> None: ...

    def apply_all(self, faults: Sequence[Any], *, beyond_tolerance: bool) -> list[dict[str, Any]]:
        self._record("fault_applied", fault="proc-kill:n1/gateway")
        return [{"fault": str(f), "kind": f.kind, "target": f.target} for f in faults]

    def recover_all(self, tokens: Sequence[dict[str, Any]], *, before_waiting: Any) -> None:
        self._record("fault_recovered", fault="proc-kill:n1/gateway")


def test_the_fault_falls_in_the_middle_of_the_load(
    stub_port: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write = StubBackend.write

    async def slow_write(self: StubBackend, ops: Any) -> Any:
        if len(ops) > 1:  # a batch: the load has to last longer than the fault
            await asyncio.sleep(0.1)
        return await write(self, ops)

    monkeypatch.setattr(StubBackend, "write", slow_write)
    monkeypatch.setattr(rn, "ROOT", tmp_path)
    monkeypatch.setattr(rn, "NativeFaultController", ScriptedFaults)
    monkeypatch.setenv("DVS_RUN_ID", "a-stub-writes-no-logs")
    options = ["--run-id", "p6", "--gateways", f"http://127.0.0.1:{stub_port}", "--no-final-reads"]
    options += ["--output-dir", str(tmp_path / "runs"), "--n-clusters", "8", "--queries", "5"]
    options += ["--scenario", "load", "--clients", "1", "--vectors", "400", "--batch-size", "10"]
    options += ["--fault", "proc-kill:n1/gateway", "--fault-after", "1", "--fault-duration", "1"]
    assert rn.main(options) == 0
    run_dir = tmp_path / "runs" / "p6"
    run = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    assert run["fault_status"] == "recovered" and run["history_check"]["ok"] is True
    load = run["load"]
    assert (load["loaded"], load["batches"], load["split_batches"]) == (400, 40, 0)
    assert run["loaded_vectors"] == 400 and load["vectors_per_second"] > 0
    windows = run["fault_windows"]
    assert all(windows[when]["writes"] > 0 for when in ("before", "during", "after")), windows
    # nothing was loaded before: each vector is confirmed once, and by the load itself
    writers = {h["client_id"] for h in load_histories(run_dir / "client") if h["op"] == "upsert"}
    assert writers == {"p6-bulk", "p6-probe-s0"}
    report = (run_dir / "report.md").read_text(encoding="utf-8")
    assert "bulk load of 400 vectors in batches of 10" in report and "Bulk load: 400" in report
    table = "\n".join(record_f3._runner_table(run_dir, run))
    assert "| Lotes enviados / confirmados solo en parte | 40 / 0 |" in table
