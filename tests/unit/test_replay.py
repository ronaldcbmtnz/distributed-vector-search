"""F21: the captured writes that somebody repeats, and what counts as a breach."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from dvs.api.auth import Authenticator
from dvs.core.shard_core import ShardCore
from experiments import record_f3, replay
from experiments import runner_native as rn
from experiments.exp_native import verdict
from experiments.replay import ATTACKS, KINDS, Captured, altered, as_expected, replays
from tests.unit.test_catalog_f3 import catalog
from tests.unit.test_exp_native import GOOD, GOOD_FAULT
from tools.stub_server.backend import StubBackend

DOCUMENTS = 20


@pytest.fixture
def stub(stub_port: int, monkeypatch: pytest.MonkeyPatch) -> int:
    monkeypatch.setenv("DVS_RUN_ID", "a-stub-writes-no-logs")
    monkeypatch.setattr(replay, "PACE_S", 0.01)
    return stub_port


def run(port: int, out: Path, *options: str) -> dict[str, Any]:
    urls = f"http://127.0.0.1:{port},HTTP://127.0.0.1:{port}"
    size = ["--vectors", "50", "--n-clusters", "4", "--clients", "4", "--queries", str(DOCUMENTS)]
    base = ["--run-id", "f21", "--gateways", urls, "--output-dir", str(out)]
    assert rn.main([*base, *size, "--scenario", "replay", "--resend-after", "50", *options]) == 0
    data: dict[str, Any] = json.loads((out / "f21" / "run.json").read_text(encoding="utf-8"))
    return data


def test_a_repeated_write_changes_nothing_and_opens_nothing(stub: int, tmp_path: Path) -> None:
    data = run(stub, tmp_path, "--hot-shard", "0")
    f21 = data["replays"]
    assert (f21["captured"], f21["abandoned"]) == (DOCUMENTS, 0)
    assert f21["by_kind"] == {kind: DOCUMENTS // len(KINDS) for kind in KINDS}
    every = {"good": DOCUMENTS, "wrong": 0, "unanswered": 0}
    assert f21["attacks"] == {name: every for name in ATTACKS}, f21["examples"]
    assert (f21["changed"], f21["unread"], f21["extra_positions"]) == (0, 0, 0)
    assert (f21["from_table"], f21["by_new_leader"]) == (None, None)  # the stub writes no logs
    assert data["history_check"]["ok"] is True
    # two or three writes per document: SCRIPTS
    assert data["completed_writes"] == DOCUMENTS // len(KINDS) * 12
    for path in (tmp_path / "f21" / "client").glob("*.jsonl"):
        assert "dev-key" not in path.read_text(encoding="utf-8")


def _no_deduplication(patch: pytest.MonkeyPatch) -> None:
    """A system that applies again whatever it gets."""
    patch.setattr(ShardCore, "lookup_dedup", lambda self, op: None)
    original = ShardCore.apply

    def apply(self: ShardCore, entry: Any) -> Any:
        self._dedup.clear()
        return original(self, entry)

    patch.setattr(ShardCore, "apply", apply)


def test_without_deduplication_every_kind_of_write_is_caught(
    stub: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each script has to end in a state that the second application of its write changes."""
    _no_deduplication(monkeypatch)
    f21 = run(stub, tmp_path)["replays"]
    assert f21["changed"] == DOCUMENTS and f21["extra_positions"] > 0
    assert f21["attacks"]["altered"]["wrong"] == DOCUMENTS
    lines = (tmp_path / "f21" / "client").glob("replays-*.jsonl")
    cases = [json.loads(x) for path in lines for x in path.read_text("utf-8").splitlines()]
    # the token of the second application is another one, whatever the kind of write
    assert not any(c["attacks"]["identical"]["good"] for c in cases)


def test_a_table_that_answers_strangers_is_caught(
    stub: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nothing is written twice, but whoever repeats the request learns that the write existed."""
    monkeypatch.setattr(
        Authenticator, "authorize", staticmethod(lambda p, collection, action: None)
    )
    f21 = run(stub, tmp_path)["replays"]
    assert f21["attacks"]["read-only key"] == {"good": 0, "wrong": DOCUMENTS, "unanswered": 0}
    assert f21["attacks"]["identical"]["good"] == DOCUMENTS and f21["changed"] == 0


def test_a_conflict_that_is_not_detected_is_caught(
    stub: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def ignores_the_content(self: ShardCore, op: Any) -> Any:
        found = self._dedup.get((op.collection, op.id, op.request_id))
        return found and found[1]

    monkeypatch.setattr(ShardCore, "lookup_dedup", ignores_the_content)
    f21 = run(stub, tmp_path)["replays"]
    assert f21["attacks"]["altered"]["wrong"] == DOCUMENTS and f21["changed"] == 0


def test_a_document_that_its_owner_could_not_finish_is_not_attacked(
    stub: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original, writes = StubBackend.write, iter(range(10_000))

    async def sometimes_down(self: StubBackend, ops: Any) -> Any:
        if next(writes) == 5 and ops[0].id.startswith("f21-taped"):
            raise RuntimeError("down")
        return await original(self, ops)

    monkeypatch.setattr(StubBackend, "write", sometimes_down)
    f21 = run(stub, tmp_path)["replays"]
    assert (f21["captured"], f21["abandoned"]) == (DOCUMENTS - 1, 1)
    assert f21["changed"] == 0 and f21["attacks"]["identical"]["good"] == DOCUMENTS - 1


def captured(method: str, path: str, body: Any, answer: Any) -> Captured:
    content = json.dumps(body).encode() if body else b""
    return Captured(method, path, {"authorization": "Bearer k"}, content, 200, answer)


def test_the_altered_copy_keeps_the_document_and_the_request_id() -> None:
    put = altered(captured("PUT", "/c/x", {"vector": [1], "metadata": {}, "request_id": "r"}, {}))
    body = json.loads(put.content)
    assert (put.path, body["request_id"], body["metadata"]) == ("/c/x", "r", {"by": "attacker"})
    gone = altered(captured("DELETE", "/c/x?request_id=r", None, {}))
    assert (gone.method, gone.path, json.loads(gone.content)["request_id"]) == (
        "PATCH",
        "/c/x",
        "r",
    )


def test_an_identical_copy_must_get_exactly_the_same_answer() -> None:
    token = {"shard": 0, "seq": 7}
    original = captured("PUT", "/c/x", None, {"id": "x", "token": token, "created": True})
    assert as_expected("identical", original, 200, {"id": "x", "token": token, "created": True})
    assert not as_expected(
        "identical", original, 200, {"id": "x", "token": token, "created": False}
    )
    assert not as_expected("identical", original, 201, original.answer)
    # the stored result is not for a stranger, not even inside an error
    assert not as_expected("no key", original, 200, original.answer)
    assert as_expected("no key", original, 401, {"error": {"code": "unauthenticated"}})


def answers(*statuses: int) -> tuple[httpx.Client, list[str]]:
    asked: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        asked.append(request.url.host)
        status = statuses[min(len(asked), len(statuses)) - 1]
        if status == 0:
            raise httpx.ConnectError("down")
        code = {503: "unavailable", 409: "idempotency_conflict"}.get(status)
        return httpx.Response(status, json={"error": {"code": code}} if code else {"id": "x"})

    return httpx.Client(transport=httpx.MockTransport(handle)), asked


def test_the_attacker_insists_until_somebody_decides(monkeypatch: pytest.MonkeyPatch) -> None:
    c = captured("PUT", "/c/x", {"request_id": "r"}, {"id": "x"})
    http, asked = answers(0, 503, 200)
    result = replay.replay(http, ["http://a", "http://b", "http://c"], "identical", c, 1, c)
    assert (result["good"], result["tries"], asked) == (True, 3, ["b", "c", "a"])
    monkeypatch.setattr(replay, "RETRY_FOR_S", 0.3)
    http, _ = answers(503)
    assert replay.replay(http, ["http://a"], "identical", c, 0, c)["good"] is None


def test_the_new_leader_and_the_final_state_are_counted() -> None:
    def case(n: int, left: int | None, good: bool | None = True) -> dict[str, Any]:
        attacks = {name: {"good": good} for name in ATTACKS}
        return {
            **{"case": n, "kind": KINDS[n], "id": f"d{n}", "request_id": f"r{n}"},
            **{"left_seq": left, "attacks": attacks},
        }

    def final(item: str, seq: int | None) -> dict[str, Any]:
        read = {"op": "get", "client_id": "x-final-00", "id": item, "outcome": "ok"}
        if seq is None:
            return {**read, "outcome": "error", "error_code": "not_found"}
        return {**read, "result_summary": {"seq": seq}}

    cases = [case(0, 5), case(1, None), case(2, 9, None), case(3, 8, False)]
    cases.append({"case": 4, "kind": "batch", "id": "d4", "abandoned": True})
    histories = [final("d0", 5), final("d1", 3), final("d2", 9)]  # d1 is back; d3 was not read
    logs = ({"r0": "n1", "r1": "n1", "r3": "n1"}, {"r0": {"n1"}, "r1": {"n1", "n2"}, "r3": {"n3"}})
    found = replays(cases, histories, logs)
    assert (found["captured"], found["abandoned"]) == (4, 1)
    assert found["attacks"]["altered"] == {"good": 2, "wrong": 1, "unanswered": 1}
    assert [e["case"] for e in found["examples"]] == [3, 3, 3, 3]
    assert (found["changed"], found["changed_ids"], found["unread"]) == (1, ["d1"], 1)
    assert (found["from_table"], found["by_new_leader"]) == (3, 2)


CLEAN: dict[str, Any] = {
    **{"captured": 10, "by_kind": {"upsert": 10}, "abandoned": 1, "examples": []},
    "attacks": {name: {"good": 10, "wrong": 0, "unanswered": 0} for name in ATTACKS},
    **{"changed": 0, "changed_ids": [], "unread": 0, "from_table": 10, "by_new_leader": 4},
    **{"extra_positions": 3, "new_leaders": 2, "unanswered": 1},
}


def test_the_verdict_and_the_record(tmp_path: Path) -> None:
    (scenario,) = catalog(F21={"course": ["F21"], "faults": ["node-kill:leader:s0"]}).values()

    def judge(**changes: Any) -> dict[str, list[str]]:
        return verdict(scenario, tmp_path, {**GOOD_FAULT, "replays": {**CLEAN, **changes}})

    def attacks(**changes: int) -> dict[str, Any]:
        one = {"good": 10, "wrong": 0, "unanswered": 0, **changes}
        return {**CLEAN["attacks"], "altered": one}

    assert judge() == {"unusable": [], "broken": [], "review": []}
    assert "altered" in judge(attacks=attacks(wrong=2))["broken"][0]
    assert len(judge(changed=1)["broken"]) == 1
    for useless in (
        {"attacks": attacks(good=0, unanswered=10)},
        {"unread": 1},
        {"by_new_leader": 0},
        {"by_new_leader": None},
    ):
        assert len(judge(**useless)["unusable"]) == 1, useless
    assert len(judge(extra_positions=4)["review"]) == 1
    assert verdict(scenario, tmp_path, GOOD)["unusable"]  # nobody repeated anything
    table = "\n".join(record_f3._replays_table(CLEAN))
    assert "| Otro contenido con su `request_id`: 409 | 10 | 0 | 0 |" in table
