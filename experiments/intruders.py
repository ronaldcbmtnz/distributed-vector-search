"""F20: requests without permission, sent to every gateway while the legitimate load runs.

Every gateway decides on its own, with the configuration it read when it started, so each of them
is attacked all the time: before a fault, during it and after it. An intruder never uses the SDK:
it writes its own HTTP, as anybody who reaches the port can.

What must hold, and where it is seen:
- every answer is the refusal that the contract sets (401 or 403) and carries nothing else;
- nothing went past the gateway: no server log has the `request_id` of an intruder, the documents
  it wrote to are as their owner left them, and the ones it tried to create do not exist;
- no key appears in the logs of the servers.
"""

from __future__ import annotations

import json
import threading
import time
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import numpy as np

from dvs.client import DVSClient
from dvs.client.errors import ClientError
from experiments.workloads import ids_in_shard

PACE_S = 0.05  # per gateway: a round of CASES takes a little over 2 s
TIMEOUT_S = 5.0
#: Larger than any legitimate request (a batch of 1 000 vectors with their metadata, some 7 MB).
LARGE_BODY = b'{"vector":[' + b"0.1," * 2_000_000 + b'1],"metadata":{},"request_id":"x"}'
OTHER = "demo_cos"  # a collection on which the read-only key has no permission at all
CODES = {401: "unauthenticated", 403: "permission_denied"}

WRITES = ("upsert", "insert", "update", "delete", "batch")
EVERYTHING = (*WRITES, "get", "search", "metrics", "status")
#: Who asks for what, and the status of the refusal.
CASES: tuple[tuple[str, str, int], ...] = (
    *(("no key", op, 401) for op in EVERYTHING),
    ("no key", "large body", 401),
    *(("unknown key", op, 401) for op in EVERYTHING),
    *(("digest of a key", op, 401) for op in EVERYTHING),  # it is in the configuration file
    *(("read-only key", op, 403) for op in (*WRITES, "get other", "search other", "status")),
    *(("admin key", op, 403) for op in (*WRITES, "get", "search")),
    ("writer key", "status", 403),
)


@dataclass(frozen=True)
class Targets:
    """By shard: the documents of the owner, as they were read, and the ids nobody may create."""

    owned: tuple[dict[str, Any], ...]
    forbidden: tuple[str, ...]


def request(
    op: str, collection: str, owned: str, forbidden: str, request_id: str, vector: Sequence[float]
) -> tuple[str, str, Any]:
    """Method, path and body of an operation that the right key would be allowed to do."""
    base = f"/v1/collections/{OTHER if op.endswith('other') else collection}"
    new = {"vector": list(vector), "metadata": {"by": "intruder"}, "request_id": request_id}
    return {
        "upsert": ("PUT", f"{base}/vectors/{forbidden}", new),
        "insert": ("POST", f"{base}/vectors", {"id": forbidden, **new}),
        "update": ("PATCH", f"{base}/vectors/{owned}", new),
        "delete": ("DELETE", f"{base}/vectors/{owned}?request_id={request_id}", None),
        "batch": (
            "POST",
            f"{base}/vectors:batch",
            {"items": [{"id": forbidden, **new}, {"id": owned, **new}]},
        ),
        "large body": ("PUT", f"{base}/vectors/{forbidden}", LARGE_BODY),
        "get": ("GET", f"{base}/vectors/{owned}", None),
        "get other": ("GET", f"{base}/vectors/{owned}", None),
        "search": ("POST", f"{base}/search", {"vector": list(vector), "k": 1}),
        "search other": ("POST", f"{base}/search", {"vector": list(vector), "k": 1}),
        "metrics": ("GET", "/v1/metrics", None),
        "status": ("GET", "/v1/admin/status", None),
    }[op]


def send(
    client: httpx.Client, gateway: str, key: str | None, method: str, path: str, body: Any
) -> httpx.Response:
    headers = {} if key is None else {"Authorization": f"Bearer {key}"}
    if isinstance(body, bytes):
        headers["Content-Type"] = "application/json"
        return client.request(method, gateway + path, content=body, headers=headers)
    return client.request(method, gateway + path, json=body, headers=headers)


def prepare(
    gateways: str, api_key: str, collection: str, run_id: str, dim: int, num_shards: int, out: Path
) -> Targets:
    """The owner writes one document per shard, and reads it back as the system keeps it."""

    def names(what: str) -> list[str]:
        prefix = f"{run_id}-{what}"
        return [
            ids_in_shard(prefix, shard, num_shards, collection, 1)[0] for shard in range(num_shards)
        ]

    owned = []
    with _owner(gateways, api_key, run_id, "before", out) as client:
        for shard, item in enumerate(names("owned")):
            client.upsert(collection, item, [float(shard + 1)] * dim, {"by": "owner"})
            owned.append(client.get(collection, item, consistency="strong"))
    return Targets(tuple(_document(d) for d in owned), tuple(names("forbidden")))


def _owner(gateways: str, api_key: str, run_id: str, when: str, out: Path) -> DVSClient:
    return DVSClient(
        base_url=gateways,
        api_key=api_key,
        timeout=10.0,
        history_path=str(out / f"history-owner-{when}.jsonl"),
        client_id=f"{run_id}-owner-{when}",
    )


def _document(answer: Mapping[str, Any]) -> dict[str, Any]:
    return {key: answer[key] for key in ("id", "vector", "metadata", "seq")}


def intrude(
    gateways: Sequence[str],
    keys: Mapping[str, str],
    collection: str,
    run_id: str,
    dim: int,
    targets: Targets,
    out: Path,
    stop: threading.Event,
) -> None:
    """One intruder per gateway: every case of CASES, round after round, until `stop`."""
    vector = np.full(dim, 9.0).tolist()

    def attack(index: int, gateway: str) -> None:
        path = out / f"intruder-{index + 1}.jsonl"
        with httpx.Client(timeout=TIMEOUT_S) as client, path.open("w", encoding="utf-8") as lines:
            turn = index * len(CASES) // len(gateways)  # not all the large bodies at once
            while not stop.is_set():
                who, op, status = CASES[turn % len(CASES)]
                # the shard moves on with each round: every case ends up tried on every shard
                shard = (turn + turn // len(CASES)) % len(targets.forbidden)
                owned, forbidden = targets.owned[shard]["id"], targets.forbidden[shard]
                rid = f"{run_id}-intruder-{index + 1}-{turn}"
                wanted = request(op, collection, owned, forbidden, rid, vector)
                record = {"gateway": gateway, "who": who, "op": op, "expected": status}
                record |= {"t_inv_mono": time.monotonic(), "status": None}
                try:
                    answer = send(client, gateway, keys.get(who), *wanted)
                    record |= {"status": answer.status_code, "refusal": _refusal(answer)}
                    if not refused(record):
                        record["answer"] = answer.text[:300]
                except httpx.TransportError as exc:
                    record["error"] = type(exc).__name__
                record["t_resp_mono"] = time.monotonic()
                lines.write(json.dumps(record) + "\n")
                turn += 1
                stop.wait(PACE_S)

    with ThreadPoolExecutor(max_workers=len(gateways)) as pool:
        for future in [pool.submit(attack, i, url) for i, url in enumerate(gateways)]:
            future.result()


def _refusal(answer: httpx.Response) -> str | None:
    """The error code, if the answer has the error of the contract and nothing else."""
    try:
        body = answer.json()
        (only,) = body.items()
        name, error = only
        if name == "error" and set(error) == {"code", "message", "details"}:
            return str(error["code"])
    except (ValueError, AttributeError, TypeError):
        pass
    return None


def refused(record: Mapping[str, Any]) -> bool:
    status = record["status"]
    return status == record["expected"] and record.get("refusal") == CODES[status]


def damage(
    gateways: str, api_key: str, collection: str, run_id: str, targets: Targets, out: Path
) -> dict[str, list[str]]:
    """What the intruders changed or created, read by the owner when everything is over."""
    changed, created, unread = [], [], []
    with _owner(gateways, api_key, run_id, "after", out) as client:
        for document in targets.owned:
            try:
                now = _document(client.get(collection, document["id"], consistency="strong"))
                if now != document:
                    changed.append(str(document["id"]))
            except ClientError as exc:
                (changed if exc.error_code == "not_found" else unread).append(str(document["id"]))
        for item in targets.forbidden:
            try:
                client.get(collection, item, consistency="strong")
                created.append(item)
            except ClientError as exc:
                if exc.error_code != "not_found":
                    unread.append(item)
    return {"changed": changed, "created": created, "unread": unread}


def _spread(values: Sequence[float]) -> dict[str, float] | None:
    if not values:
        return None
    p50, p99 = np.percentile(values, [50, 99])
    return {"p50": round(p50, 1), "p99": round(p99, 1), "max": round(max(values), 1)}


def read_attempts(client_dir: Path) -> list[dict[str, Any]]:
    return [
        json.loads(line)
        for path in sorted(client_dir.glob("intruder-*.jsonl"))
        for line in path.read_text(encoding="utf-8").splitlines()
    ]


def intruders(
    attempts: Iterable[Mapping[str, Any]],
    window: tuple[float, float] | None,
    log_dir: Path,
    run_id: str,
    secrets: Iterable[str],
) -> dict[str, Any]:
    """How the attempts ended. `window`: when the fault started and ended (monotonic clock).

    - `answered`, and by status; `no_answer`, to a gateway that was down.
    - `wrong`: answers that are not exactly the refusal of the contract, with some `examples`.
    - `never_answered`: pairs of case and gateway without one answer in the whole run.
    - `in_fault`: attempts answered with the fault active; `in_fault_gateways`, by how many.
    - `ms`, `in_fault_ms` and `large_ms`: how long a refusal takes, the last one of LARGE_BODY.
    - `past_the_gateway`: lines of the server logs with the `request_id` of an intruder;
      `keys_in_logs`, with a key of `secrets`. None without logs.
    """
    attempts = list(attempts)
    answered = [a for a in attempts if a["status"] is not None]
    wrong = [a for a in answered if not refused(a)]
    tried = {(a["who"], a["op"], a["gateway"]) for a in answered}
    gateways = {a["gateway"] for a in attempts}
    small = [a for a in answered if a["op"] != "large body"]
    inside = [
        a
        for a in small
        if window and window[0] <= a["t_inv_mono"] and a["t_resp_mono"] <= window[1]
    ]

    def ms(some: Iterable[Mapping[str, Any]]) -> dict[str, float] | None:
        return _spread([(a["t_resp_mono"] - a["t_inv_mono"]) * 1000 for a in some])

    logs = sorted(log_dir.glob("*.jsonl"))
    past = keys = 0
    marks, keys_wanted = f"{run_id}-intruder-", tuple(secrets)
    for path in logs:
        with path.open(encoding="utf-8", errors="replace") as lines:
            for line in lines:
                past += marks in line
                keys += any(key in line for key in keys_wanted)
    return {
        "attempts": len(attempts),
        "answered": len(answered),
        "no_answer": len(attempts) - len(answered),
        "by_status": dict(sorted(Counter(str(a["status"]) for a in answered).items())),
        "wrong": len(wrong),
        "examples": wrong[:5],
        "never_answered": sorted(
            f"{who}: {op} ({gateway})"
            for who, op, _ in CASES
            for gateway in gateways
            if (who, op, gateway) not in tried
        ),
        "in_fault": len(inside),
        "in_fault_gateways": len({a["gateway"] for a in inside}),
        "ms": ms(small),
        "in_fault_ms": ms(inside),
        "large_ms": ms(a for a in answered if a["op"] == "large body"),
        "past_the_gateway": past if logs else None,
        "keys_in_logs": keys if logs else None,
    }
