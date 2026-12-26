"""F10: what it costs that a gateway still believes in the old leader of a shard.

Nobody announces a new leader. Each gateway keeps its own idea of who leads each shard and corrects
it in two ways: a replica that gets a write and no longer leads refuses it and names the leader (the
gateway sends the write there, in the same request), and every gateway asks every node for its
Status each `gateway.status_poll_ms`. Until one of the two happens, the gateway is wrong.

Everything comes from the logs of the servers and the histories of the clients; the system is not
changed to measure it. Both carry the wall clock: exact with the clients and the containers on one
Linux host, within some milliseconds under Docker Desktop.
"""

from __future__ import annotations

import contextlib
import json
import statistics
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

REDIRECTED_WRITE = "write.not_leader_retry"
REDIRECTED_READ = "search.leader_retry"  # a `strong` read, by id or a search
LEARNED = "leader.changed"
ELECTED = "raft.leader_elected"

#: The timestamps of the logs have milliseconds: two events of one instant may differ by one.
CLOCK_S = 0.001
#: The gateway learns from a refusal and sends the write again without waiting for anything.
SAME_MOMENT_S = 0.005


def _seconds(text: Any) -> float:
    return datetime.fromisoformat(str(text).replace("Z", "+00:00")).timestamp()


def _events(paths: Iterable[Path], names: Sequence[str], low: float, high: float) -> list[Any]:
    """The events called `names` between `low` and `high`, in order, with their time in `at`."""
    found = []
    for path in paths:
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if not any(f'"{name}"' in line for name in names):
                continue
            with contextlib.suppress(ValueError, KeyError):  # the last line may be cut
                event = json.loads(line)
                event["at"] = _seconds(event["ts"])
                if event.get("event") in names and low <= event["at"] <= high:
                    found.append(event)
    return sorted(found, key=lambda e: float(e["at"]))


def _spread(values: Sequence[float]) -> dict[str, float] | None:
    if not values:
        return None
    return {"p50": round(statistics.median(values), 1), "max": round(max(values), 1)}


def stale_leader(
    log_dir: Path,
    start: str,
    end: str,
    histories: Iterable[Mapping[str, Any]],
    gateways: Sequence[str],
) -> dict[str, Any] | None:
    """The writes sent to an old leader between `start` and `end` (UTC ISO), and for how long each
    gateway was wrong. None without the logs of the gateways. `gateways`: the URLs the clients
    used, in the order of the nodes n1, n2...

    - `redirected_writes`, and by gateway; `redirected_reads`, the `strong` ones.
    - `confirmed`: redirected writes that a client saw confirmed by that gateway; `elsewhere`, by
      another one, because the second try of the first one failed too (after a partition it may not
      have reached the new leader yet). The line of a redirection does not say which write it was:
      each one takes a write to that shard that was in flight through that gateway at that moment,
      a different one each, and first of all one that left before the gateway learned.
    - `answer_ms`: from the redirection to the answer that the client got, for the `confirmed`.
    - `sent_after_learning`: redirections that only a write that left the client when its gateway
      already knew the new leader explains. The first refusal teaches the gateway, so there should
      be none.
    - `wrong_ms`: from the election of a leader to the moment a gateway that believed in another
      one learned it; `corrections`, how many times that happened, and `by_refusal`, how many of
      them came from a refused write or read. The rest came from the poll.
    """
    paths = sorted(log_dir.glob("gateway-*.jsonl"))
    if not paths:
        return None
    low, high = _seconds(start), _seconds(end)
    names = (REDIRECTED_WRITE, REDIRECTED_READ, LEARNED)
    seen = _events(paths, names, float("-inf"), high)
    elected = _events(log_dir.glob("storage-*.jsonl"), (ELECTED,), float("-inf"), high)
    refusals = [e for e in seen if e["event"] in (REDIRECTED_WRITE, REDIRECTED_READ)]
    redirected = [e for e in refusals if e["event"] == REDIRECTED_WRITE and e["at"] >= low]

    learned: dict[tuple[str, int], list[float]] = {}  # (gateway, shard) -> when it learned
    version: dict[str, int] = {}
    wrong_ms: list[float] = []
    by_refusal = 0
    for event in (e for e in seen if e["event"] == LEARNED):
        gateway = str(event["component"])
        if event["map_version"] <= version.get(gateway, 0):
            # it counts from the beginning: a gateway that started again, with no old idea
            for shard in [s for g, s in learned if g == gateway]:
                del learned[gateway, shard]
        version[gateway] = event["map_version"]
        if not event.get("new"):
            continue
        shard, now = int(event["shard"]), event["at"]
        before = learned.setdefault((gateway, shard), [])
        elections = [
            e["at"]
            for e in elected
            if (e.get("shard"), e.get("node_id")) == (shard, event["new"])
            and e["at"] <= now + CLOCK_S
        ]
        if before and elections and now >= low:
            wrong_ms.append(max(0.0, now - elections[-1]) * 1000)
            by_refusal += any(
                (e["component"], e["shard"]) == (gateway, shard)
                and 0 <= e["at"] - now <= SAME_MOMENT_S
                for e in refusals
            )
        before.append(now)

    nodes = {url.rstrip("/"): f"gateway-n{i}" for i, url in enumerate(gateways, start=1)}
    writes: list[dict[str, Any]] = []
    for h in histories:
        if h.get("outcome") == "ok" and all(
            h.get(k) for k in ("request_id", "token", "t_inv_wall")
        ):
            sent = _seconds(h["t_inv_wall"])
            answered = sent + float(h["t_resp_mono"]) - float(h["t_inv_mono"])
            failed = {str(a.get("gateway")) for a in h.get("failed_attempts") or []}
            writes.append(
                {
                    "shard": int(h["token"]["shard"]),
                    "sent": sent,
                    "answered": answered,
                    "by": nodes.get(str(h.get("gateway")).rstrip("/")),
                    "failed_by": {nodes.get(url.rstrip("/")) for url in failed},
                }
            )
    writes.sort(key=lambda w: float(w["answered"]))
    answer_ms: list[float] = []
    elsewhere = after_learning = 0
    for e in redirected:
        in_flight = [
            w
            for w in writes
            if w["shard"] == e["shard"]
            and w["sent"] <= e["at"] + CLOCK_S
            and w["answered"] >= e["at"] - CLOCK_S
        ]
        known = [t for t in learned.get((e["component"], e["shard"]), []) if t <= e["at"]]
        since = known[-1] + CLOCK_S if known else float("inf")
        here = [w for w in in_flight if w["by"] == e["component"]]
        moved = [w for w in in_flight if e["component"] in w["failed_by"]]
        # the innocent explanation first; among equals, the write answered first
        choices = sorted(here + moved, key=lambda w: (w["sent"] > since, w["by"] != e["component"]))
        if not choices:
            continue
        write = choices[0]
        writes.remove(write)
        after_learning += write["sent"] > since
        if write["by"] == e["component"]:
            answer_ms.append(max(0.0, write["answered"] - e["at"]) * 1000)
        else:
            elsewhere += 1
    by_gateway = Counter(str(e["component"]).removeprefix("gateway-") for e in redirected)
    return {
        "redirected_writes": len(redirected),
        "by_gateway": dict(sorted(by_gateway.items())),
        "confirmed": len(answer_ms),
        "elsewhere": elsewhere,
        "answer_ms": _spread(answer_ms),
        "sent_after_learning": after_learning,
        "redirected_reads": sum(e["event"] == REDIRECTED_READ and e["at"] >= low for e in refusals),
        "corrections": len(wrong_ms),
        "by_refusal": by_refusal,
        "wrong_ms": _spread(wrong_ms),
    }
