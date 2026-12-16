"""J-12: SDK failover between gateways (cooldown, same request_id, history trail).

The gateways here are scripted behind one MockTransport; tests/unit/native/test_gateway_failover.py
kills real gateway processes in front of the fake cluster.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from dvs.client import AsyncDVSClient, DVSClient, FailoverPolicy, TransportError
from dvs.client.errors import APIError

UNAVAILABLE = {"error": {"code": "unavailable", "message": "no leader", "details": {}}}
OVERLOADED = {"error": {"code": "overloaded", "message": "busy", "details": {}}}
NOT_FOUND = {"error": {"code": "not_found", "message": "missing", "details": {}}}


class Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


class Gateways:
    """Scripted gateways gw1..gwN: each host answers as its behaviour says (a list is consumed
    one entry per request, its last entry then repeats)."""

    def __init__(self, count: int = 3) -> None:
        self.hosts = [f"gw{i}" for i in range(1, count + 1)]
        self.behaviour: dict[str, str | list[str]] = {h: "ok" for h in self.hosts}
        self.calls: list[str] = []
        self.bodies: list[dict[str, Any]] = []

    @property
    def urls(self) -> list[str]:
        return [f"http://{h}" for h in self.hosts]

    def handler(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        self.calls.append(host)
        if request.content:
            self.bodies.append(json.loads(request.content))
        script = self.behaviour[host]
        if isinstance(script, list):
            what = script.pop(0) if len(script) > 1 else script[0]
        else:
            what = script
        if what == "refuse":
            raise httpx.ConnectError("connection refused", request=request)
        if what == "timeout":
            raise httpx.ReadTimeout("no answer in time", request=request)
        if what == "cut":
            raise httpx.RemoteProtocolError("connection closed mid-answer", request=request)
        if what == "503":
            return httpx.Response(503, json=UNAVAILABLE)
        if what == "429":
            return httpx.Response(429, json=OVERLOADED)
        if what == "404":
            return httpx.Response(404, json=NOT_FOUND)
        item = request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(200, json={"id": item, "token": {"shard": 0, "seq": 1}})


def sync_client(gws: Gateways, tmp_path: Path | None = None, **kwargs: Any) -> DVSClient:
    client = DVSClient(
        gws.urls,
        api_key="k",
        transport=httpx.MockTransport(gws.handler),
        random_source=lambda: 0.0,  # no backoff sleeps
        history_path=str(tmp_path / "history.jsonl") if tmp_path else None,
        **kwargs,
    )
    client._clock = Clock()
    return client


def history(tmp_path: Path) -> list[dict[str, Any]]:
    lines = (tmp_path / "history.jsonl").read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines]


def upsert(client: DVSClient, item: str = "a") -> dict[str, Any]:
    return client.upsert("demo", item, [1.0, 0.0])


# ───────────────────────────── cooldown ─────────────────────────────


def test_cooldown_doubles_up_to_its_cap() -> None:
    policy = FailoverPolicy()
    assert [policy.cooldown(n) for n in range(1, 7)] == [1.0, 2.0, 4.0, 8.0, 10.0, 10.0]
    assert policy.cooldown(10_000) == 10.0  # no overflow on long outages
    with pytest.raises(ValueError):
        policy.cooldown(0)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"base_cooldown_s": -1.0},
        {"max_cooldown_s": float("inf")},
        {"base_cooldown_s": float("nan")},
        {"base_cooldown_s": 5.0, "max_cooldown_s": 1.0},
    ],
)
def test_invalid_failover_policies_are_rejected(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        FailoverPolicy(**kwargs)


def test_a_gateway_that_does_not_answer_is_skipped_during_its_cooldown() -> None:
    gws = Gateways()
    gws.behaviour["gw1"] = "refuse"
    client = sync_client(gws)
    clock = client._clock
    assert isinstance(clock, Clock)

    upsert(client)  # gw1 refuses, the retry goes to gw2
    assert gws.calls == ["gw1", "gw2"]

    for _ in range(6):  # 1 s of cooldown: gw1 is skipped
        upsert(client)
    assert "gw1" not in gws.calls[2:]

    clock.now += 1.0  # the cooldown is over: gw1 gets a real request again, and fails again
    for _ in range(3):
        upsert(client)
    assert gws.calls[8:].count("gw1") == 1

    # second failure in a row: now 2 s
    clock.now += 1.5
    for _ in range(4):
        upsert(client)
    assert "gw1" not in gws.calls[12:]
    clock.now += 0.5
    for _ in range(3):
        upsert(client)
    assert "gw1" in gws.calls[16:]


def test_an_answer_clears_the_suspicion_and_resets_the_cooldown() -> None:
    gws = Gateways()
    gws.behaviour["gw1"] = ["refuse", "refuse", "ok", "refuse"]
    client = sync_client(gws)
    clock = client._clock
    assert isinstance(clock, Clock)

    upsert(client)  # refuse → 1 s
    clock.now += 1.0
    while gws.calls.count("gw1") < 2:  # refuse again → 2 s
        upsert(client)
    clock.now += 2.0
    while gws.calls.count("gw1") < 3:  # answers: no longer suspected
        upsert(client)
    assert client._failures == {} and client._down_until == {}

    while gws.calls.count("gw1") < 4:  # a new failure starts again at 1 s
        upsert(client)
    assert client._down_until["http://gw1"] == clock.now + 1.0


def test_requests_already_in_flight_do_not_lengthen_the_cooldown() -> None:
    client = sync_client(Gateways())
    clock = client._clock
    assert isinstance(clock, Clock)

    client._gateway_failed("http://gw1")
    client._gateway_failed("http://gw1")  # another request sent before the first failure
    assert client._down_until["http://gw1"] == clock.now + 1.0
    clock.now += 1.0
    client._gateway_failed("http://gw1")  # the retry after the cooldown fails: this one counts
    assert client._down_until["http://gw1"] == clock.now + 2.0


def test_when_every_gateway_is_suspected_the_client_still_tries() -> None:
    gws = Gateways()
    client = sync_client(gws)
    clock = client._clock
    assert isinstance(clock, Clock)
    for host in ("gw2", "gw1", "gw3"):  # gw2's cooldown ends first
        client._gateway_failed(f"http://{host}")
        clock.now += 0.1

    upsert(client)
    assert gws.calls == ["gw2"]  # suspicions may be wrong: never stop trying


def test_an_http_error_answer_does_not_mark_the_gateway() -> None:
    gws = Gateways()
    gws.behaviour["gw1"] = ["503", "ok"]
    client = sync_client(gws)

    upsert(client)  # gw1 is alive (503: no leader behind it); the retry goes to gw2
    upsert(client)
    upsert(client)
    assert gws.calls == ["gw1", "gw2", "gw3", "gw1"]
    assert client._down_until == {}


# ───────────────────────────── same request_id ─────────────────────────────


@pytest.mark.parametrize("failure", ["refuse", "timeout", "cut", "503"])
def test_the_retry_goes_to_another_gateway_with_the_same_request_id(failure: str) -> None:
    gws = Gateways()
    gws.behaviour["gw1"] = failure
    client = sync_client(gws)

    upsert(client)
    assert gws.calls == ["gw1", "gw2"]
    first, retry = gws.bodies
    assert first["request_id"] == retry["request_id"]


async def test_the_async_client_fails_over_the_same_way(tmp_path: Path) -> None:
    gws = Gateways()
    gws.behaviour["gw1"] = "cut"
    client = AsyncDVSClient(
        gws.urls,
        api_key="k",
        transport=httpx.MockTransport(gws.handler),
        random_source=lambda: 0.0,
        history_path=str(tmp_path / "history.jsonl"),
    )
    clock = Clock()
    client._clock = clock
    async with client:
        await client.upsert("demo", "a", [1.0, 0.0])
        for _ in range(4):
            await client.upsert("demo", "b", [1.0, 0.0])
    assert gws.calls == ["gw1", "gw2", "gw3", "gw2", "gw3", "gw2"]
    assert gws.bodies[0]["request_id"] == gws.bodies[1]["request_id"]
    first = history(tmp_path)[0]
    assert first["gateway"] == "http://gw2"
    assert first["failed_attempts"] == [{"gateway": "http://gw1", "error": "connection_lost"}]


# ───────────────────────────── history ─────────────────────────────


def test_history_records_who_answered_and_each_failed_attempt(tmp_path: Path) -> None:
    gws = Gateways()
    gws.behaviour["gw1"] = "refuse"
    gws.behaviour["gw2"] = ["503", "ok"]
    client = sync_client(gws, tmp_path)

    upsert(client, "a")
    upsert(client, "b")
    first, second = history(tmp_path)
    assert first["outcome"] == "ok"
    assert first["gateway"] == "http://gw3"
    assert first["failed_attempts"] == [
        {"gateway": "http://gw1", "error": "connect_error"},
        {"gateway": "http://gw2", "error": "unavailable"},
    ]
    assert second["gateway"] == "http://gw2"
    assert second["failed_attempts"] == []


def test_batch_items_carry_the_trail_of_their_request(tmp_path: Path) -> None:
    gws = Gateways(2)
    gws.behaviour["gw1"] = "refuse"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "gw1":
            raise httpx.ConnectError("connection refused", request=request)
        gws.calls.append(request.url.host)
        token = {"shard": 0, "seq": 1}
        results = [{"id": "a", "ok": True, "token": token}, {"id": "b", "ok": True, "token": token}]
        return httpx.Response(200, json={"results": results})

    client = DVSClient(
        gws.urls,
        api_key="k",
        transport=httpx.MockTransport(handler),
        random_source=lambda: 0.0,
        history_path=str(tmp_path / "history.jsonl"),
    )
    client.batch("demo", [{"id": "a", "vector": [1.0]}, {"id": "b", "vector": [2.0]}])
    records = history(tmp_path)
    assert [r["id"] for r in records] == ["a", "b"]
    for record in records:
        assert record["gateway"] == "http://gw2"
        assert record["failed_attempts"] == [{"gateway": "http://gw1", "error": "connect_error"}]


def test_when_no_gateway_answers_the_history_names_none(tmp_path: Path) -> None:
    gws = Gateways(2)
    gws.behaviour = {"gw1": "refuse", "gw2": "refuse"}
    client = sync_client(gws, tmp_path, max_retries=1)

    with pytest.raises(TransportError):
        upsert(client)
    (record,) = history(tmp_path)
    assert record["gateway"] is None
    assert [a["gateway"] for a in record["failed_attempts"]] == ["http://gw1", "http://gw2"]


# ───────────────────────────── unknown outcome over all attempts ─────────────────────────────


def test_a_timeout_then_a_refused_connection_leaves_the_write_unknown(tmp_path: Path) -> None:
    """The first attempt may have been applied: a refused retry elsewhere does not undo that."""
    gws = Gateways(2)
    gws.behaviour = {"gw1": "timeout", "gw2": "refuse"}
    client = sync_client(gws, tmp_path, max_retries=1)

    with pytest.raises(TransportError) as caught:
        upsert(client)
    assert caught.value.maybe_applied is True
    assert history(tmp_path)[0]["outcome"] == "timeout"


def test_only_refused_connections_mean_the_write_was_not_applied(tmp_path: Path) -> None:
    gws = Gateways(2)
    gws.behaviour = {"gw1": "refuse", "gw2": "refuse"}
    client = sync_client(gws, tmp_path, max_retries=1)

    with pytest.raises(TransportError) as caught:
        upsert(client)
    assert caught.value.maybe_applied is False
    assert history(tmp_path)[0]["outcome"] == "error"


def test_a_cut_connection_then_overload_leaves_the_write_unknown(tmp_path: Path) -> None:
    gws = Gateways(2)
    gws.behaviour = {"gw1": "cut", "gw2": "429"}
    client = sync_client(gws, tmp_path, max_retries=1)

    with pytest.raises(APIError) as caught:
        upsert(client)
    assert caught.value.status_code == 429
    assert history(tmp_path)[0]["outcome"] == "timeout"


def test_a_definitive_answer_after_an_unknown_attempt_is_kept(tmp_path: Path) -> None:
    """A retried write that was applied gets its stored result back (deduplication by
    request_id), so a 4xx on the retry means no attempt was applied."""
    gws = Gateways(2)
    gws.behaviour = {"gw1": "timeout", "gw2": "404"}
    client = sync_client(gws, tmp_path, max_retries=1)

    with pytest.raises(APIError) as caught:
        client.update("demo", "a", metadata={"k": "v"})
    assert caught.value.status_code == 404
    assert history(tmp_path)[0]["outcome"] == "error"


def test_reads_never_become_unknown(tmp_path: Path) -> None:
    gws = Gateways(2)
    gws.behaviour = {"gw1": "timeout", "gw2": "refuse"}
    client = sync_client(gws, tmp_path, max_retries=1)

    with pytest.raises(TransportError):
        client.get("demo", "a")
    assert history(tmp_path)[0]["outcome"] == "error"
