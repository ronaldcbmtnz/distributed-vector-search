"""F20: the requests without permission, and what counts as a breach."""

from __future__ import annotations

import json
import tarfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

from dvs.api.auth import Authenticator, KeyBeforeBody, Principal
from dvs.core.errors import PermissionDenied
from experiments import intruders as module
from experiments import record_f3
from experiments import runner_native as rn
from experiments.archive import archive_run
from experiments.exp_native import verdict
from experiments.intruders import (
    CASES,
    EVERYTHING,
    OTHER,
    WRITES,
    intruders,
    read_attempts,
    refused,
    request,
    send,
)
from tests.unit.test_catalog_f3 import catalog
from tests.unit.test_exp_native import GOOD, GOOD_FAULT


@pytest.fixture
def stub(stub_port: int, monkeypatch: pytest.MonkeyPatch) -> int:
    monkeypatch.setenv("DVS_RUN_ID", "a-stub-writes-no-logs")
    monkeypatch.setattr(module, "PACE_S", 0.002)
    monkeypatch.setattr(module, "LARGE_BODY", module.LARGE_BODY.replace(b"0.1," * 1_990_000, b""))
    return stub_port


def run(port: int, out: Path, *options: str) -> dict[str, Any]:
    """Two names of the same stub play two gateways; the load lasts two rounds of the cases."""
    urls = f"http://127.0.0.1:{port},HTTP://127.0.0.1:{port}"
    size = ["--vectors", "50", "--n-clusters", "4", "--clients", "2", "--queries", "10"]
    base = ["--run-id", "f20", "--gateways", urls, "--output-dir", str(out)]
    pace = ["--scenario", "replay", "--resend-after", "1500"]
    assert rn.main([*base, *size, *pace, "--intruders", *options]) == 0
    data: dict[str, Any] = json.loads((out / "f20" / "run.json").read_text(encoding="utf-8"))
    return data


def test_every_gateway_refuses_every_case(stub: int, tmp_path: Path) -> None:
    data = run(stub, tmp_path)
    f20 = data["intruders"]
    assert f20["attempts"] == f20["answered"] >= 2 * len(CASES)
    assert (f20["wrong"], f20["examples"], f20["never_answered"]) == (0, [], [])
    assert set(f20["by_status"]) == {"401", "403"}
    assert (f20["changed"], f20["created"], f20["unread"]) == ([], [], [])
    assert f20["extra_positions"] == 0 and data["history_check"]["ok"] is True
    assert f20["large_ms"] and f20["in_fault"] == 0
    # the stub writes no logs: unknown is not zero
    assert (f20["past_the_gateway"], f20["keys_in_logs"]) == (None, None)


def test_what_is_refused_would_be_done_with_the_right_key(stub: int) -> None:
    """The positive control: a request that nobody could send right would be refused by anybody."""
    who = {op: "Bearer dev-key-rw" for _, op, _ in CASES} | {"status": "Bearer dev-admin"}
    url, headers = f"http://127.0.0.1:{stub}", {"Authorization": "Bearer dev-key-rw"}
    with httpx.Client() as http:
        for n, op in enumerate(sorted(set(who) - {"large body"})):
            owned = {"vector": [1.0] * 128, "metadata": {}, "request_id": f"owned-{n}"}
            for collection in ("demo", OTHER):
                path = f"{url}/v1/collections/{collection}/vectors/owned"
                assert http.put(path, json=owned, headers=headers).status_code == 200
            wanted = request(op, "demo", "owned", f"new-{n}", f"r-{n}", [9.0] * 128)
            answer = send(http, url, who[op].removeprefix("Bearer "), *wanted)
            assert answer.is_success, (op, answer.text)
            if op == "batch":
                assert all(item["ok"] for item in answer.json()["results"])


def test_the_cases_cover_every_operation_of_the_contract() -> None:
    strangers = {"no key", "unknown key", "digest of a key"}
    asked = {(who, op) for who, op, _ in CASES}
    assert len(asked) == len(CASES)
    assert {(who, op) for who in strangers for op in EVERYTHING} <= asked
    assert {(who, op) for who in ("read-only key", "admin key") for op in WRITES} <= asked
    assert all(status == (401 if who in strangers else 403) for who, _, status in CASES)


Breach = Callable[[pytest.MonkeyPatch], None]


def _no_permissions(patch: pytest.MonkeyPatch) -> None:
    patch.setattr(Authenticator, "authorize", staticmethod(lambda p, collection, action: None))


def _reader_writes(patch: pytest.MonkeyPatch) -> None:
    def authorize(p: Principal, collection: str, action: str) -> None:
        if collection not in p.read | p.write:
            raise PermissionDenied("no", collection=collection)

    patch.setattr(Authenticator, "authorize", staticmethod(authorize))


def _any_key(patch: pytest.MonkeyPatch) -> None:
    everybody = Principal("x", frozenset({"demo"}), frozenset({"demo"}), True)

    async def through(self: KeyBeforeBody, scope: Any, receive: Any, send: Any) -> None:
        await self.app(scope, receive, send)

    patch.setattr(KeyBeforeBody, "__call__", through)
    patch.setattr(Authenticator, "authenticate", lambda self, header: everybody)


@pytest.mark.parametrize("breach", [_no_permissions, _reader_writes, _any_key])
def test_a_gateway_that_lets_them_in_is_caught(
    breach: Breach, stub: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    breach(monkeypatch)
    f20 = run(stub, tmp_path)["intruders"]
    assert f20["wrong"] > 0 and f20["examples"]
    assert f20["changed"] and f20["created"]


def attempt(at: float, took: float = 0.002, **other: Any) -> dict[str, Any]:
    base = {"gateway": "http://a", "who": "no key", "op": "get", "expected": 401, "status": 401}
    base |= {"refusal": "unauthenticated", "t_inv_mono": at, "t_resp_mono": at + took}
    return {**base, **other}


def test_a_refusal_with_anything_else_is_not_a_refusal() -> None:
    assert refused(attempt(0))
    assert not refused(attempt(0, refusal=None))  # 401 with a body of its own
    assert not refused(attempt(0, refusal="permission_denied"))
    assert not refused(attempt(0, status=200))
    assert not refused(attempt(0, status=503, refusal="unavailable"))


def test_the_fault_and_the_logs_are_counted(tmp_path: Path) -> None:
    attempts = [
        attempt(1),
        attempt(5),
        attempt(5, gateway="http://b", took=0.1),
        attempt(5, status=None, gateway="http://c"),
        attempt(9.999, took=0.01),  # answered when the fault was over
        attempt(6, op="large body", took=0.5),
    ]
    lines = ["f20-intruder-1-7 got in", "a key: s3cret", "f20-owner-before", "nothing"]
    (tmp_path / "gateway-n1.jsonl").write_text("\n".join(lines), encoding="utf-8")
    found = intruders(attempts, (4.0, 10.0), tmp_path, "f20", ["s3cret"])
    assert (found["attempts"], found["answered"], found["no_answer"]) == (6, 5, 1)
    assert (found["in_fault"], found["in_fault_gateways"]) == (2, 2)
    assert found["ms"]["max"] == 100.0 and found["large_ms"]["max"] == 500.0
    assert (found["past_the_gateway"], found["keys_in_logs"]) == (1, 1)
    assert "no key: get (http://c)" in found["never_answered"]
    assert "no key: get (http://a)" not in found["never_answered"]


CLEAN: dict[str, Any] = {
    **{"attempts": 9, "answered": 8, "no_answer": 1, "by_status": {"401": 5, "403": 3}},
    **{"wrong": 0, "examples": [], "never_answered": [], "in_fault": 4, "in_fault_gateways": 4},
    **{"ms": {"p50": 1.0, "p99": 2.0, "max": 3.0}, "in_fault_ms": None, "large_ms": None},
    **{"past_the_gateway": 0, "keys_in_logs": 0, "changed": [], "created": [], "unread": []},
    **{"extra_positions": 3, "new_leaders": 2, "unanswered": 1},
}


def test_the_verdict_and_the_record(tmp_path: Path) -> None:
    (scenario,) = catalog(F20={"course": ["F20"], "faults": ["node-kill:leader:s0"]}).values()

    def judge(**changes: Any) -> dict[str, list[str]]:
        return verdict(scenario, tmp_path, {**GOOD_FAULT, "intruders": {**CLEAN, **changes}})

    assert judge() == {"unusable": [], "broken": [], "review": []}
    for broken in (
        {"wrong": 1},
        {"changed": ["a"]},
        {"created": ["a"]},
        {"past_the_gateway": 1},
        {"keys_in_logs": 1},
    ):
        assert len(judge(**broken)["broken"]) == 1, broken
    for useless in (
        {"never_answered": ["no key: get (http://a)"]},
        {"unread": ["a"]},
        {"past_the_gateway": None},
        {"in_fault": 0},
    ):
        assert len(judge(**useless)["unusable"]) == 1, useless
    assert (
        len(judge(extra_positions=4)["review"]) == len(judge(extra_positions=None)["review"]) == 1
    )
    assert verdict(scenario, tmp_path, GOOD)["unusable"]  # nobody tried
    table = "\n".join(record_f3._intruders_table(CLEAN))
    assert "8 (5 con 401, 3 con 403)" in table and "1,0 / 2,0 / 3,0" in table


def test_the_attempts_are_archived_and_no_key_is_written_down(stub: int, tmp_path: Path) -> None:
    run(stub, tmp_path)
    archived = archive_run(tmp_path / "f20", tmp_path / "archive") / "client" / "histories.tar.gz"
    with tarfile.open(archived) as tar:
        names = {Path(name).name for name in tar.getnames()}
    assert {"intruder-1.jsonl", "intruder-2.jsonl", "replays-00.jsonl"} <= names
    assert read_attempts(tmp_path / "f20" / "client")
    for path in (tmp_path / "f20").rglob("*"):
        if path.is_file() and path.suffix in {".jsonl", ".json", ".md"}:
            text = path.read_text(encoding="utf-8")
            assert not any(key in text for key in ("dev-key-rw", "dev-key-ro", "Bearer")), path
