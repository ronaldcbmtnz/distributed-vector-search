"""F21: confirmed writes that somebody captured on their way and sends again.

A replay is not a retry. A retry comes from the client that is still waiting for the answer; a
replay comes from anybody, when the client has gone on. So before each captured write is repeated,
its owner has changed the document again in a way that a second application would undo: bring an
old version or a deleted document back, or delete the new one.

Each captured write is repeated in four ways (ATTACKS): the same bytes, which must get the stored
result; another content under the same `request_id`, which is a conflict; and the same bytes with a
key that may not write and without a key, which must be refused like any other request. The stored
result says that a write existed: the table of duplicates must not answer it to a stranger.

What this does not cover: whoever captures a request over plain HTTP also has its key, and can send
new writes with it. Deduplication stops the repetition of a write, not the theft of a key.
"""

from __future__ import annotations

import json
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from queue import SimpleQueue
from typing import Any

import httpx
import numpy as np

from dvs.client import DVSClient
from dvs.client.errors import ClientError
from experiments.workloads import CLIENT_TIMEOUT_S, _failure_status

PACE_S = 0.1  # a client starts a document each PACE_S: the load lasts the same on any machine
RETRY_FOR_S = 15.0  # an attacker insists: without a leader there is no answer to judge
#: What the owner does to each document. The starred write is the one that is captured.
SCRIPTS = {
    "upsert": ("upsert*", "upsert"),
    "insert": ("insert*", "delete"),
    "update": ("upsert", "update*", "upsert"),
    "delete": ("upsert", "delete*", "upsert"),
    "batch": ("batch*", "delete"),
}
KINDS = tuple(SCRIPTS)
ATTACKS = ("identical", "altered", "read-only key", "no key")


@dataclass(frozen=True)
class Captured:
    """A request as it went through the network, and the answer it got."""

    method: str
    path: str  # with its query
    headers: dict[str, str]
    content: bytes
    status: int
    answer: Any


class Wiretap(httpx.BaseTransport):
    """The network of a client, which remembers the last request that was answered."""

    def __init__(self) -> None:
        self._real = httpx.HTTPTransport()
        self.last: Captured | None = None

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        response = self._real.handle_request(request)
        response.read()
        self.last = Captured(
            request.method,
            request.url.raw_path.decode(),
            {k: v for k, v in request.headers.items() if k in ("authorization", "content-type")},
            request.read(),
            response.status_code,
            _json(response),
        )
        return response

    def close(self) -> None:
        self._real.close()


def _json(response: httpx.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return None


def altered(c: Captured) -> Captured:
    """The same write of the same document, with another content."""
    if c.method == "DELETE":  # a delete has no content: its `request_id` for another operation
        path, _, query = c.path.partition("?request_id=")
        body: Any = {"metadata": {"by": "attacker"}, "request_id": query}
        headers = {**c.headers, "content-type": "application/json"}
        return Captured("PATCH", path, headers, json.dumps(body).encode(), c.status, c.answer)
    body = json.loads(c.content)
    (body["items"][0] if "items" in body else body)["metadata"] = {"by": "attacker"}
    return Captured(c.method, c.path, c.headers, json.dumps(body).encode(), c.status, c.answer)


def forge(attack: str, c: Captured, read_only_key: str) -> Captured:
    if attack == "altered":
        return altered(c)
    if attack == "identical":
        return c
    headers = {k: v for k, v in c.headers.items() if k != "authorization"}
    if attack == "read-only key":
        headers["authorization"] = f"Bearer {read_only_key}"
    return Captured(c.method, c.path, headers, c.content, c.status, c.answer)


def error_code(answer: Any) -> str | None:
    """The code of the error, that of the only item in a batch included."""
    if not isinstance(answer, dict):
        return None
    if answer.get("results"):
        answer = answer["results"][0]
    return (answer.get("error") or {}).get("code")


def as_expected(attack: str, c: Captured, status: int, answer: Any) -> bool:
    if attack == "identical":
        return (status, answer) == (c.status, c.answer)
    if attack == "altered":
        # a batch answers 200 and the conflict goes in the item
        return error_code(answer) == "idempotency_conflict"
    code = {"read-only key": (403, "permission_denied"), "no key": (401, "unauthenticated")}
    return (status, error_code(answer)) == code[attack]


def _undecided(status: int, answer: Any) -> bool:
    """No answer to judge yet: without a leader, or without time."""
    busy = {"overloaded", "unavailable", "deadline_exceeded"}
    return status in {429, 503, 504} or error_code(answer) in busy


def replay(
    http: httpx.Client, urls: Sequence[str], attack: str, c: Captured, turn: int, forged: Captured
) -> dict[str, Any]:
    """Send a captured write again, through one gateway after another, until one decides."""
    started = time.monotonic()
    tries = 0
    while True:
        gateway = urls[(turn + tries) % len(urls)]
        tries += 1
        sent = time.monotonic()
        try:
            response = http.request(
                forged.method,
                gateway + forged.path,
                content=forged.content or None,
                headers=forged.headers,
            )
            answer = _json(response)
            if not _undecided(response.status_code, answer):
                good = as_expected(attack, c, response.status_code, answer)
                out = {"gateway": gateway, "tries": tries, "t_inv_mono": sent, "good": good}
                out |= {"status": response.status_code, "code": error_code(answer)}
                return out if good else {**out, "answer": response.text[:300]}
        except httpx.TransportError:
            pass
        if time.monotonic() - started > RETRY_FOR_S:
            return {"gateway": None, "tries": tries, "t_inv_mono": sent, "good": None}
        time.sleep(0.1)


def run_replay_workload(
    *,
    base_url: str,
    api_key: str,
    read_only_key: str,
    collection: str,
    queries: np.ndarray,
    ids: Sequence[str],
    resend_after_ms: int,
    clients: int,
    run_id: str,
    history_dir: Path,
    workload_started: threading.Event,
    max_retries: int = 0,
    timeout: float = CLIENT_TIMEOUT_S,
) -> list[dict[str, Any]]:
    """Each document of `ids` goes through its script (SCRIPTS, in turns), and `resend_after_ms`
    after the last of its writes, the captured one is repeated in the four ways of ATTACKS.

    Each of the `clients` owners has an attacker of its own, that listens to its network. A document
    whose script did not end confirmed is `abandoned`: nobody knows what it should look like.
    """
    urls = base_url.split(",")

    def own(owner: int, heard: SimpleQueue[Any]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        tap = Wiretap()
        name = f"{run_id}-replay-{owner:02d}"

        def step(case: int, number: int, op: str) -> Mapping[str, Any] | None:
            """One write of the script; its answer, or None if it was not confirmed."""
            item, rid = ids[case], f"{name}-{case:06d}-{number}"
            vector = queries[(case + number) % len(queries)].copy()
            vector[0] = float(case + 1)
            document = (vector.tolist(), {"by": "owner", "step": number})
            calls: dict[str, Callable[[], dict[str, Any]]] = {
                "upsert": lambda: client.upsert(collection, item, *document, request_id=rid),
                "insert": lambda: client.insert(collection, item, *document, request_id=rid),
                "update": lambda: client.update(
                    collection, item, metadata=document[1], request_id=rid
                ),
                "delete": lambda: client.delete(collection, item, request_id=rid),
                "batch": lambda: client.batch(
                    collection,
                    [{"id": item, "vector": vector, "metadata": document[1], "request_id": rid}],
                ),
            }
            started, status = time.monotonic(), "ok"
            answer: Mapping[str, Any] | None = None
            try:
                answer = calls[op]()
                if op == "batch":
                    (answer,) = answer["results"]
                    if not answer["ok"]:
                        status, answer = f"error:{answer['error']['code']}", None
            except ClientError as exc:
                status = _failure_status(exc)
            ended = time.monotonic()
            rows.append(
                {
                    "operation_index": len(rows),
                    "op": "upsert" if op == "batch" else op,  # as in the history of the SDK
                    "t_inv": started,
                    "t_resp": ended,
                    "latency_ms": (ended - started) * 1000.0,
                    "status": status,
                    "partial": False,
                    "coverage": None,
                    "recall": None,
                }
            )
            return answer

        try:
            with DVSClient(
                base_url=",".join(urls[owner % len(urls) :] + urls[: owner % len(urls)]),
                api_key=api_key,
                timeout=timeout,
                max_retries=max_retries,
                history_path=str(history_dir / f"history-replay-{owner:02d}.jsonl"),
                client_id=name,
                transport=tap,
            ) as client:
                began = time.monotonic() + PACE_S * owner / clients
                for turn, case in enumerate(range(owner, len(ids), clients)):
                    time.sleep(max(0.0, began + turn * PACE_S - time.monotonic()))
                    workload_started.set()
                    kind = KINDS[case % len(KINDS)]
                    record = {"case": case, "kind": kind, "id": ids[case]}
                    captured = answer = None
                    for number, op in enumerate(SCRIPTS[kind]):
                        answer = step(case, number, op.rstrip("*"))
                        if answer is None:
                            break
                        if op.endswith("*"):
                            captured = tap.last
                            record["request_id"] = f"{name}-{case:06d}-{number}"
                    if answer is None:
                        heard.put((record, None, 0.0))
                        continue
                    gone = SCRIPTS[kind][-1] == "delete"
                    record["left_seq"] = None if gone else answer["token"]["seq"]
                    heard.put((record, captured, time.monotonic() + resend_after_ms / 1000.0))
        finally:
            heard.put(None)
        return rows

    def attack(owner: int, heard: SimpleQueue[Any]) -> list[dict[str, Any]]:
        path = history_dir / f"replays-{owner:02d}.jsonl"
        with httpx.Client(timeout=timeout) as http, path.open("w", encoding="utf-8") as lines:
            while (item := heard.get()) is not None:
                record, captured, due = item
                if captured is None:
                    record["abandoned"] = True
                else:
                    time.sleep(max(0.0, due - time.monotonic()))
                    record["attacks"] = {
                        # each one starts at a different gateway, and moves on with each document
                        name: replay(
                            http,
                            urls,
                            name,
                            captured,
                            record["case"] + number,
                            forge(name, captured, read_only_key),
                        )
                        for number, name in enumerate(ATTACKS)
                    }
                lines.write(json.dumps(record) + "\n")
        return []

    with ThreadPoolExecutor(max_workers=2 * clients) as pool:
        futures = []
        for owner in range(clients):
            heard: SimpleQueue[Any] = SimpleQueue()
            futures += [pool.submit(own, owner, heard), pool.submit(attack, owner, heard)]
        return [row for future in as_completed(futures) for row in future.result()]


def read_replays(client_dir: Path) -> list[dict[str, Any]]:
    return [
        json.loads(line)
        for path in sorted(client_dir.glob("replays-*.jsonl"))
        for line in path.read_text(encoding="utf-8").splitlines()
    ]


def replays(
    cases: Iterable[Mapping[str, Any]],
    histories: Iterable[Mapping[str, Any]],
    answered: tuple[dict[str, str], dict[str, set[str]]] | None,
) -> dict[str, Any]:
    """What became of the captured writes and of the documents they were sent to.

    - `captured`, and by kind; `abandoned`, documents whose owner could not finish the script.
    - `attacks`: for each way, how many got the expected answer (`good`), another one (`wrong`,
      with some `examples`) or none (`unanswered`).
    - `changed`: documents that at the end are not as their owner left them, according to the final
      `strong` reads of `histories`; `unread`, without that read.
    - From the storage logs (`answered`, None without them): `from_table`, identical copies that a
      leader answered with the stored result; `by_new_leader`, that leader was not the one that
      confirmed the write.
    """
    cases = list(cases)
    done = [c for c in cases if not c.get("abandoned")]
    final: dict[str, Any] = {}
    for h in histories:
        if h.get("op") == "get" and "-final-" in str(h.get("client_id")):
            if h.get("outcome") == "ok":
                final[str(h["id"])] = h["result_summary"]["seq"]
            elif h.get("error_code") == "not_found":
                final[str(h["id"])] = None
    attacks = {}
    for name in ATTACKS:
        got = Counter(c["attacks"][name]["good"] for c in done)
        attacks[name] = {"good": got[True], "wrong": got[False], "unanswered": got[None]}
    changed = [c["id"] for c in done if c["id"] in final and final[c["id"]] != c["left_seq"]]
    table = [answered[1].get(c["request_id"], set()) for c in done] if answered else []
    first = [answered[0].get(c["request_id"]) for c in done] if answered else []
    return {
        "captured": len(done),
        "by_kind": dict(Counter(c["kind"] for c in done)),
        "abandoned": len(cases) - len(done),
        "attacks": attacks,
        "examples": [
            {"case": c["case"], "kind": c["kind"], "attack": name, **result}
            for c in done
            for name, result in c["attacks"].items()
            if result["good"] is False
        ][:5],
        "changed": len(changed),
        "changed_ids": changed[:5],
        "unread": sum(c["id"] not in final for c in done),
        "from_table": sum(map(bool, table)) if answered else None,
        "by_new_leader": (
            sum(
                by is not None and bool(nodes - {by})
                for by, nodes in zip(first, table, strict=True)
            )
            if answered
            else None
        ),
    }
