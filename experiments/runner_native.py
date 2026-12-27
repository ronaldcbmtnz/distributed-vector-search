"""Phase 2 experiment runner: the 5 native nodes of the Compose project `dvs-f2`.

    python -m experiments.runner_native --scenario e1 --run-id f2-e1-leader \\
        --fault proc-kill:leader:s0/storage --fault-after 2 --fault-duration 10

Same scenarios (e1 mixed, e2 search, e3 consistency), dataset and report as the phase 1 runner
(experiments/runner.py), plus the workloads of phase 3: `mix` (any share of writes), a hot shard,
filtered searches, `read-back` (write an id and read it a while later), `duplicate` (every write is
delivered twice, through two gateways) and `load` (the bulk load is the workload, so that a fault
can fall in the middle of it). And what the evidence needs:
- the SDK spreads requests over the 5 gateways with failover (retries on);
- faults come from the phase 2 injector (experiments/faults_native.py), one or two at once
  (more only with --beyond-tolerance, to show the limit of the guarantee);
- admin status of the 5 nodes before, at the fault and after; the server logs are collected;
- a final strong read of every written id, and the history checker over every history (G1-G7);
- with --probe-reads, reads at the three consistency levels DURING the fault (RJ-14), counted in
  `reads_in_fault`: "0 violations" only means something for the reads the checker received;
- every search judged against the exact answer of the shards that answered it
  (experiments/coverage.py), and what each shard went on serving during the fault;
- failover time per shard: fault -> first write STARTED after it that was confirmed;
- time until every replica of the nodes hit by the fault is ready again, polled from this host
  every 0.2 s (the same clock as the fault and the histories);
- elections, step-downs and truncations, from the storage logs and from Status.
"""

from __future__ import annotations

import argparse
import bisect
import contextlib
import hashlib
import itertools
import json
import math
import os
import re
import secrets
import shutil
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np

from dvs.client import DVSClient
from dvs.client.errors import APIError, ClientError, TransportError
from dvs.core.hashing import shard_for
from dvs.core.model import Limits
from experiments.analysis import (
    analyze_run,
    build_report,
    deadline_check,
    durability_check,
    load_histories,
    write_latencies,
)
from experiments.coverage import (
    DEPTH,
    Truth,
    answers,
    service_per_shard,
    wait_settled,
    write_answers,
)
from experiments.data_gen import DatasetParams, compute_exact_topk, generate_and_write
from experiments.e3_checker import check_observations
from experiments.faults_native import (
    GATEWAYS,
    TOLERANCE,
    Fault,
    FaultError,
    NativeFaultController,
    failed_components,
    parse_fault,
)
from experiments.history_checker import check_histories
from experiments.intruders import damage, intrude, intruders, prepare, read_attempts
from experiments.replay import read_replays, replays, run_replay_workload
from experiments.runner import (
    _RUN_ID,
    FAULT_RECOVERY_TIMEOUT_S,
    _admin_snapshot,
    _git_commit,
    _utc_now,
    _write_json,
)
from experiments.stale_leader import stale_leader
from experiments.workloads import (
    CLIENT_TIMEOUT_S,
    READ_LEVELS,
    ids_in_shard,
    read_back_ids,
    run_duplicate_workload,
    run_e3_workload,
    run_mixed_workload,
    run_ratio_workload,
    run_read_back_workload,
    run_search_workload,
    writes_for,
)

ROOT = Path(__file__).resolve().parents[1]
POLL_S = 0.2
WRITE_OPS = {"upsert", "insert", "update", "delete"}
COUNTED_EVENTS = (
    "raft.election_started",
    "raft.leader_elected",
    "raft.stepped_down",
    "raft.truncated",
    "raft.append_rejected",
    "replica.ready",
    "replica.not_ready",
)
NODE_FAULTS = ("node-kill", "node-pause", "proc-kill", "proc-pause", "partition")


# ───────────────────────────── cluster facts ─────────────────────────────


def admin_status(gateways: Sequence[str], admin_key: str) -> dict[str, Any] | None:
    """`/v1/admin/status` from the first gateway that answers it (None if none does)."""
    for url in gateways:
        snapshot = _admin_snapshot(url, admin_key, "admin/status")
        if snapshot.get("http_status") == 200 and isinstance(snapshot.get("body"), dict):
            return {"gateway": url, **snapshot}
    return None


def leaders(status: dict[str, Any] | None) -> dict[int, str]:
    """Shard → node of its leader, from an admin status body."""
    body = (status or {}).get("body", status) or {}
    return {
        int(r["shard"]): str(r["node_id"])
        for r in body.get("replicas", [])
        if r.get("role") == "leader" and "shard" in r and "node_id" in r
    }


def hit_nodes(tokens: Iterable[dict[str, Any]]) -> list[str]:
    """Nodes whose storage a fault stopped, froze or cut off (they must come back ready)."""
    nodes: set[str] = set()
    for token in tokens:
        kind, target = token["kind"], str(token["target"])
        if kind in ("node-kill", "node-pause"):
            nodes.add(target)
        elif kind in ("proc-kill", "proc-pause") and target.endswith("/storage"):
            nodes.add(target.partition("/")[0])
        elif kind == "partition":
            nodes.update(n for group in target.split("|") for n in group.split(","))
    return sorted(nodes)


def wait_replicas_ready(
    gateways: Sequence[str], admin_key: str, nodes: Sequence[str], timeout_s: float
) -> float | None:
    """Seconds until every replica hosted by `nodes` reports ready (None on timeout)."""
    started = time.monotonic()
    while time.monotonic() - started < timeout_s:
        status = admin_status(gateways, admin_key)
        body = (status or {}).get("body") or {}
        mine = [r for r in body.get("replicas", []) if r.get("node_id") in nodes]
        if mine and all(r.get("ready") is True for r in mine):
            return time.monotonic() - started
        time.sleep(POLL_S)
    return None


# ───────────────────────────── analysis ─────────────────────────────


def failover_per_shard(
    histories: Sequence[dict[str, Any]], fault_mono: float, shards: Iterable[int]
) -> dict[str, Any]:
    """Per shard: from the fault to the first write that STARTED after it and was confirmed.

    Writes already in flight at the fault do not count: they do not show when the shard
    accepts writes again. With few writes per shard the value is an upper bound (the gap to the
    next write is included); `writes_after` says how many writes the shard saw.
    """
    per_shard: dict[str, Any] = {}
    for shard in sorted(shards):
        after = [
            h
            for h in histories
            if h.get("op") in WRITE_OPS
            and isinstance(h.get("t_inv_mono"), (int, float))
            and h["t_inv_mono"] >= fault_mono
            and (h.get("token") or {}).get("shard") == shard
        ]
        failed = sum(
            1
            for h in histories
            if h.get("op") in WRITE_OPS
            and h.get("outcome") != "ok"
            and isinstance(h.get("t_inv_mono"), (int, float))
            and h["t_inv_mono"] >= fault_mono
        )
        first = min(
            (h for h in after if h.get("outcome") == "ok"),
            key=lambda h: h["t_resp_mono"],
            default=None,
        )
        per_shard[f"s{shard}"] = {
            "failover_s": None if first is None else round(first["t_resp_mono"] - fault_mono, 3),
            "writes_after": len(after),
            "failed_writes_after_fault_all_shards": failed,
        }
    values = [v["failover_s"] for v in per_shard.values() if v["failover_s"] is not None]
    return {"per_shard": per_shard, "max_failover_s": max(values) if values else None}


def nodes_without_leadership(tokens: Iterable[dict[str, Any]]) -> list[str]:
    """Nodes whose replicas cannot lead while the faults last: their storage is stopped or frozen,
    or a partition cut them off from the largest group (`hit_nodes` returns every node of a
    partition, the majority too, because all of them must be ready after the heal)."""
    failed = failed_components(Fault(t["kind"], str(t["target"])) for t in tokens)
    return sorted({c.partition("/")[0] for c in failed if not c.endswith("/gateway")})


def reads_in_fault(
    histories: Sequence[dict[str, Any]],
    tokens: Sequence[dict[str, Any]],
    leaders_at_fault: dict[int, str],
    start_mono: float,
    end_mono: float,
    num_shards: int,
) -> dict[str, Any]:
    """What the reads by id saw while the fault was active, per consistency level (RJ-14).

    A read counts if it started after every fault was in place (`start_mono`) and was answered
    before the recovery began (`end_mono`). The heal of a partition goes container by container:
    a correct `strong` answer in that second would look as if the minority had served it.

    Per level: `answered` (a value or not_found: the only reads the checker can judge), `http_503`
    (no replica could serve it, which is allowed), `other` (504, or a gateway that did not answer)
    and `unmatched`: answers whose version is not that of a confirmed write of the id. The
    checker cannot call those a `phantom` once a write of the id has an unknown outcome, so with
    `unmatched` = 0 every version seen is explained by a confirmed write.

    Counted over every shard, over the shards whose leader the fault took (`leaderless`) and, in a
    partition, by the side of the gateway. `checked` is False if some level got no answer where it
    matters: then "0 violations" says nothing about that level during the fault. Without a
    `majority` only `eventual` has to be answered: `strong` cannot be, and `read_your_writes` only
    where a replica that is left had already applied the token.
    """
    lost = nodes_without_leadership(tokens)
    majority = len(lost) <= TOLERANCE
    cut_off = nodes_without_leadership(t for t in tokens if t["kind"] == "partition")
    leaderless = sorted(s for s, node in leaders_at_fault.items() if node in lost)
    cut_off_urls = {GATEWAYS[node] for node in cut_off}
    confirmed = {
        (h.get("collection"), h.get("id"), h["token"]["seq"])
        for h in histories
        if h.get("op") in WRITE_OPS and h.get("outcome") == "ok" and h.get("token")
    }

    def empty() -> dict[str, dict[str, int]]:
        kinds = ("answered", "http_503", "other", "unmatched")
        return {level: dict.fromkeys(kinds, 0) for level in READ_LEVELS}

    groups = {"all": empty(), "leaderless": empty()}
    if cut_off:
        groups |= {"via_cut_off_gateways": empty(), "via_other_gateways": empty()}
    for h in histories:
        if h.get("op") != "get" or h.get("consistency") not in READ_LEVELS:
            continue
        if not (start_mono <= h["t_inv_mono"] and h["t_resp_mono"] <= end_mono):
            continue
        found = h.get("outcome") == "ok"
        if found or h.get("error_code") == "not_found":
            kind = "answered"
        else:
            kind = "http_503" if h.get("http_status") == 503 else "other"
        seq = (h.get("result_summary") or {}).get("seq")
        unmatched = found and (h.get("collection"), h.get("id"), seq) not in confirmed
        mine = ["all"]
        if shard_for(str(h["collection"]), str(h["id"]), num_shards) in leaderless:
            mine.append("leaderless")
        if cut_off:
            attempts = h.get("failed_attempts") or [{}]
            gateway = h.get("gateway") or attempts[-1].get("gateway")
            mine.append("via_cut_off_gateways" if gateway in cut_off_urls else "via_other_gateways")
        for name in mine:
            groups[name][h["consistency"]][kind] += 1
            groups[name][h["consistency"]]["unmatched"] += unmatched
    where = groups["leaderless"] if leaderless else groups["all"]
    return {
        "window_s": round(end_mono - start_mono, 3),
        "num_shards": num_shards,
        "leaderless_shards": leaderless,
        "cut_off_nodes": cut_off,
        "majority": majority,
        "checked": all(
            where[level]["answered"] > 0 for level in (READ_LEVELS if majority else ("eventual",))
        ),
        **groups,
    }


def write_conflicts(histories: Iterable[dict[str, Any]]) -> int:
    """Confirmed writes that started while another confirmed write of the same id was in flight.

    Only for them does the leader decide the order (F12): with none, a run says nothing about it.
    """
    in_flight: dict[tuple[Any, Any], list[tuple[float, float]]] = {}
    for h in histories:
        if h.get("op") in WRITE_OPS and h.get("outcome") == "ok":
            key = (h.get("collection"), h.get("id"))
            in_flight.setdefault(key, []).append((h["t_inv_mono"], h["t_resp_mono"]))
    conflicts = 0
    for spans in in_flight.values():
        busy_until = -math.inf
        for start, end in sorted(spans):
            conflicts += start < busy_until
            busy_until = max(busy_until, end)
    return conflicts


def read_back(
    histories: Iterable[dict[str, Any]],
    ids: Mapping[int, Mapping[int, str]],
    redirects: Mapping[int, Sequence[int]] | None,
) -> dict[str, Any]:
    """What the clients of the `read-back` load saw of their own writes, per level and delay (F11).

    `ids`: shard -> delay -> id. A read belongs to the last confirmed write of its id, and it is
    `missed` if it shows an older version, or none. `waited_ms` is the median time that really went
    by between the confirmation, as the client saw it, and the read.

    `redirects`: shard -> the position of the replica in every "I am behind" that a gateway logged,
    after which it asked the leader; None without gateway logs. The log does not name the read: it
    is the first one whose token that replica did not reach. With one client per shard there is no
    other candidate; if that read already has its redirect, the new one counts as `unexplained`.
    """
    delay_of = {(s, item): d for s, mine in ids.items() for d, item in mine.items()}
    shard_of = {item: s for s, item in delay_of}
    written: dict[str, dict[str, Any]] = {}
    reads: dict[tuple[str, int], list[dict[str, Any]]] = {
        (level, delay): []
        for level in READ_LEVELS
        for delay in sorted({d for mine in ids.values() for d in mine})
    }
    tokens: dict[int, list[dict[str, Any]]] = {s: [] for s in ids}
    for h in sorted(histories, key=lambda h: float(h["t_inv_mono"])):
        shard = shard_of.get(str(h.get("id")))
        if shard is None or "-back-" not in str(h.get("client_id")):
            continue  # the final reads also ask for these ids
        if h["op"] in WRITE_OPS:
            written.pop(h["id"], None)
            if h["outcome"] == "ok":
                written[h["id"]] = h
        elif h["op"] == "get" and h["id"] in written:
            write = written[h["id"]]
            found = h["outcome"] == "ok"
            answered = found or h.get("error_code") == "not_found"
            seen = (h.get("result_summary") or {}).get("seq") if found else -1
            read = {
                "answered": answered,
                "missed": answered and seen < write["token"]["seq"],
                "waited_ms": 1000.0 * (h["t_inv_mono"] - write["t_resp_mono"]),
                "token": write["token"]["seq"],
                "redirected": False,
            }
            reads[(h["consistency"], delay_of[(shard, h["id"])])].append(read)
            if h["consistency"] == "read_your_writes":
                tokens[shard].append(read)
    unexplained = 0
    for shard, positions in (redirects or {}).items():
        for position in positions:
            read = next((r for r in tokens.get(shard, []) if r["token"] > position), None)
            if read is None or read["redirected"]:
                unexplained += 1
            else:
                read["redirected"] = True
    return {
        "cells": [
            {
                "level": level,
                "delay_ms": delay,
                "reads": sum(r["answered"] for r in found),
                "missed": sum(r["missed"] for r in found),
                "redirected": None if redirects is None else sum(r["redirected"] for r in found),
                "failed": sum(not r["answered"] for r in found),
                "waited_ms": round(float(np.median([r["waited_ms"] for r in found])), 1)
                if found
                else None,
            }
            for (level, delay), found in reads.items()
        ],
        "unexplained_redirects": None if redirects is None else unexplained,
    }


def stale_redirects(log_dir: Path, start: str, end: str) -> dict[int, list[int]] | None:
    """Shard -> `applied_seq` of the replica in each redirect of a read by id, in the gateway logs
    between `start` and `end` (UTC ISO: a cluster may keep the logs of earlier runs). None without
    logs."""
    paths = sorted(log_dir.glob("gateway-*.jsonl"))
    low, high = _parse_ts(start), _parse_ts(end)
    found: dict[int, list[int]] = {}
    for path in paths:
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if '"search.stale_redirect"' not in line:
                continue
            with contextlib.suppress(json.JSONDecodeError):  # the last line may be cut
                event = json.loads(line)
                ts = _parse_ts(str(event.get("ts", "")))
                if low and high and ts and not low <= ts <= high:
                    continue
                if "query_id" not in event:  # a search has one, a read by id does not
                    found.setdefault(int(event["shard"]), []).append(int(event["applied_seq"]))
    return found if paths else None


def _parse_ts(text: str) -> datetime | None:
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


def who_answered(log_dir: Path) -> tuple[dict[str, str], dict[str, set[str]]] | None:
    """From the storage logs, by `request_id`: the node that confirmed each write, and the nodes
    that answered a duplicate of it from their table (`write.dedup_hit`). None without logs.

    A duplicate that arrives with the write still in flight waits for its result with it, and
    leaves no line."""
    paths = sorted(log_dir.glob("storage-*.jsonl"))
    confirmed: dict[str, str] = {}
    from_table: dict[str, set[str]] = {}
    for path in paths:
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if '"write.committed"' not in line and '"write.dedup_hit"' not in line:
                continue
            with contextlib.suppress(json.JSONDecodeError):  # the last line may be cut
                event = json.loads(line)
                request, node = str(event.get("request_id")), str(event.get("node_id"))
                if event.get("event") == "write.committed":
                    confirmed[request] = node
                elif event.get("event") == "write.dedup_hit":
                    from_table.setdefault(request, set()).add(node)
    return (confirmed, from_table) if paths else None


def extra_positions(
    histories: Iterable[dict[str, Any]], before: dict[str, Any] | None, after: dict[str, Any] | None
) -> int | None:
    """Positions of the shards' logs used since `before` that no confirmed write explains: a
    duplicate with an entry of its own, a write whose client got no answer, or the no-op of a new
    leader. Without new leaders and with every write answered, only the first is left."""

    def applied(status: dict[str, Any] | None) -> dict[int, int]:
        top: dict[int, int] = {}
        for r in ((status or {}).get("body") or {}).get("replicas") or []:
            if "applied_seq" in r:
                top[int(r["shard"])] = max(top.get(int(r["shard"]), 0), int(r["applied_seq"]))
        return top

    old, new = applied(before), applied(after)
    if not old or old.keys() != new.keys():
        return None
    confirmed = {
        (h["token"]["shard"], h["token"]["seq"])
        for h in histories
        if h.get("op") in WRITE_OPS and h.get("outcome") == "ok" and h.get("token")
    }
    return sum(new.values()) - sum(old.values()) - len(confirmed)


def unanswered(histories: Iterable[dict[str, Any]]) -> int:
    """Writes of any client that nobody saw confirmed: they may have been applied, or not."""
    outcomes: dict[tuple[Any, Any], bool] = {}
    for h in histories:
        if h.get("op") in WRITE_OPS and h.get("request_id"):
            key = (h.get("id"), h["request_id"])
            outcomes[key] = outcomes.get(key, False) or h.get("outcome") == "ok"
    return sum(not ok for ok in outcomes.values())


_COPY = re.compile(r"-copy-\d+-([ab])")


def duplicates(
    histories: Iterable[dict[str, Any]],
    answered: tuple[dict[str, str], dict[str, set[str]]] | None,
) -> dict[str, Any]:
    """What became of the two copies of each write of the `duplicate` load (F9).

    `same_answer`: both were confirmed with the same token and the same `created`. The rest say
    whether the run tried the hard cases. As the clients saw it: `overlapped`, both copies in
    flight at once through different gateways; `after_newer`, the second one left when a newer
    version of the id was already confirmed, which a second application would undo. From the
    storage logs (`answered`, None without them): `from_table`, a leader answered the duplicate
    with the stored result; `by_new_leader`, that leader was not the one that confirmed the write.
    """
    copies: dict[str, dict[str, dict[str, Any]]] = {}
    versions: dict[Any, list[tuple[float, int]]] = {}
    for h in histories:
        copy = _COPY.search(str(h.get("client_id")))
        if copy is None or h.get("op") not in WRITE_OPS:
            continue
        copies.setdefault(str(h["request_id"]), {})[copy[1]] = h
        if h["outcome"] == "ok":
            versions.setdefault(h["id"], []).append((h["t_resp_mono"], h["token"]["seq"]))
    newest: dict[Any, tuple[list[float], list[int]]] = {}  # id -> when, highest version until then
    for item, seen in versions.items():
        seen.sort()
        highest = itertools.accumulate((seq for _, seq in seen), max)
        newest[item] = ([t for t, _ in seen], list(highest))
    counts = Counter[str]()
    for request, pair in copies.items():
        sent = sorted(pair.values(), key=lambda h: float(h["t_inv_mono"]))
        confirmed = [h for h in sent if h["outcome"] == "ok"]
        counts["one_confirmed"] += len(confirmed) == 1
        if len(confirmed) < 2:
            continue
        first, second = confirmed
        counts["both_confirmed"] += 1
        counts["same_answer"] += first["result_summary"] == second["result_summary"]
        counts["overlapped"] += (
            second["t_inv_mono"] < first["t_resp_mono"] and first["gateway"] != second["gateway"]
        )
        when, highest_seq = newest[first["id"]]
        before = bisect.bisect_left(when, second["t_inv_mono"])
        counts["after_newer"] += before > 0 and highest_seq[before - 1] > first["token"]["seq"]
        if answered is not None:
            by, table = answered[0].get(request), answered[1].get(request, set())
            counts["from_table"] += bool(table)
            counts["by_new_leader"] += by is not None and bool(table - {by})
    names = ("both_confirmed", "one_confirmed", "same_answer", "overlapped", "after_newer")
    logged = ("from_table", "by_new_leader")
    return {
        "writes": len(copies),
        **{name: counts[name] for name in names},
        **{name: None if answered is None else counts[name] for name in logged},
    }


def count_events(log_dir: Path, start: str, end: str) -> dict[str, Any]:
    """Raft and replica events in the storage logs between `start` and `end` (UTC ISO).

    The window uses wall-clock `ts`: the containers' and this host's clocks may differ by a few
    milliseconds (or more under Docker Desktop), so events at the edges of a run may be missed.
    A fresh cluster per run (campaign_f2.sh) avoids the question.
    """
    low, high = _parse_ts(start), _parse_ts(end)
    counts: Counter[str] = Counter()
    step_downs: Counter[str] = Counter()
    for path in sorted(log_dir.glob("storage-*.jsonl")):
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            event = record.get("event")
            if event not in COUNTED_EVENTS:
                continue
            ts = _parse_ts(str(record.get("ts", "")))
            if low and high and ts and not low <= ts <= high:
                continue
            counts[event] += 1
            if event == "raft.stepped_down":
                step_downs[str(record.get("reason", "unknown"))] += 1
    return {
        "events": {name: counts[name] for name in COUNTED_EVENTS},
        "stepped_down_by_reason": dict(step_downs),
    }


def elections_from_status(before: dict[str, Any] | None, after: dict[str, Any] | None) -> int:
    """Elections counted by the replicas' Status (A7) during the run.

    A restarted replica starts counting again from 0, so its count after the run is used as is.
    """

    def by_replica(status: dict[str, Any] | None) -> dict[str, int]:
        body = (status or {}).get("body", status) or {}
        return {
            str(r["replica_id"]): int(r.get("elections") or 0)
            for r in body.get("replicas", [])
            if "replica_id" in r and "error" not in r
        }

    old, new = by_replica(before), by_replica(after)
    return sum(n - old.get(r, 0) if old.get(r, 0) <= n else n for r, n in new.items())


def load_with_retries(
    client: DVSClient,
    collection: str,
    dataset_dir: Path,
    run_id: str,
    batch_size: int,
    attempts: int = 6,
    seen: Callable[[float, float, list[dict[str, Any]]], None] | None = None,
) -> dict[str, Any]:
    """Load the dataset like the phase 1 loader, but retry the items a batch could not confirm.

    With Raft a leader change during the load is normal (an election, or one forced by a slow
    machine): the items in flight end as unknown (deadline_exceeded) or unavailable. They are
    sent again with the SAME request_id, so an item that was in fact applied is deduplicated by
    its shard instead of being applied twice. So is a whole batch that got no answer, or a 429 or a
    5xx, after the retries of the SDK: its gateway may have died with it.

    `seen` receives every batch sent: when it started, when it ended and the result of each item.
    """
    vectors = np.load(dataset_dir / "vectors.npy", mmap_mode="r", allow_pickle=False)
    ids = (dataset_dir / "ids.txt").read_text(encoding="utf-8").splitlines()
    metadata = (dataset_dir / "metadata.jsonl").read_text(encoding="utf-8").splitlines()
    loaded = retried = 0
    for start in range(0, len(ids), batch_size):
        pending = []
        for offset in range(start, min(start + batch_size, len(ids))):
            item_metadata = json.loads(metadata[offset])
            item_metadata["experiment_run_id"] = run_id
            pending.append(
                {
                    "id": f"{run_id}-{ids[offset]}",
                    "vector": vectors[offset].tolist(),
                    "metadata": item_metadata,
                    "request_id": f"{run_id}-load-{offset}",
                }
            )
        for attempt in range(attempts):
            t_inv = time.monotonic()
            try:
                results = client.batch(collection, pending)["results"]
            except (APIError, TransportError) as exc:
                status = exc.status_code or 0
                if isinstance(exc, APIError) and status != 429 and status < 500:
                    raise  # a bad request or key: sending it again changes nothing
                code = exc.error_code or type(exc).__name__
                results = [{"ok": False, "error": {"code": code}} for _ in pending]
            if seen is not None:
                seen(t_inv, time.monotonic(), results)
            failed = [item for item, r in zip(pending, results, strict=True) if not r.get("ok")]
            loaded += len(pending) - len(failed)
            if not failed:
                break
            if attempt == attempts - 1:
                raise RuntimeError(f"{len(failed)} dataset item(s) not confirmed after retries")
            retried += len(failed)
            pending = failed
            time.sleep(0.5 * (attempt + 1))
    return {"loaded": loaded, "retried_items": retried}


def bulk_load(
    client: DVSClient,
    collection: str,
    dataset_dir: Path,
    run_id: str,
    batch_size: int,
    started: threading.Event,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """The load of the dataset as the workload (W6, P6): one row per batch sent, and its summary.

    `split_batches`: some of their items were confirmed and others not, because a batch is not
    atomic: each shard decides on its own items. `item_errors`: why the others were not.
    """
    rows: list[dict[str, Any]] = []
    errors: Counter[str] = Counter()
    split = 0

    def seen(t_inv: float, t_resp: float, results: list[dict[str, Any]]) -> None:
        nonlocal split
        codes = [str((r.get("error") or {}).get("code")) for r in results if not r.get("ok")]
        errors.update(codes)
        split += 0 < len(codes) < len(results)
        rows.append(
            {
                "operation_index": len(rows),
                "op": "batch",
                "t_inv": t_inv,
                "t_resp": t_resp,
                "latency_ms": (t_resp - t_inv) * 1000.0,
                "status": f"error:unconfirmed_items:{len(codes)}" if codes else "ok",
                "partial": False,
                "coverage": None,
                "recall": None,
            }
        )

    started.set()
    load = load_with_retries(client, collection, dataset_dir, run_id, batch_size, seen=seen)
    seconds = rows[-1]["t_resp"] - rows[0]["t_inv"]
    return rows, {
        **load,
        "batches": len(rows),
        "split_batches": split,
        "item_errors": dict(errors),
        "seconds": round(seconds, 3),
        "vectors_per_second": round(load["loaded"] / seconds, 1) if seconds > 0 else None,
    }


def filtered_truth(
    data_dir: Path, percent: int, k: int, depth: int = 1
) -> tuple[dict[str, Any], np.ndarray, np.ndarray]:
    """A filter that about `percent` % of the vectors pass (their price is uniform in 0..1000), the
    exact answers of the queries under it, `depth` times deeper than k, and the vectors that pass.

    The answers come from the generated data and not from the filter code of the system, so a wrong
    filter lowers the recall.
    """
    lines = (data_dir / "metadata.jsonl").read_text(encoding="utf-8").splitlines()
    below = 10.0 * percent
    passing = np.flatnonzero(np.asarray([json.loads(line)["price"] for line in lines]) < below)
    if len(passing) < k:
        raise ValueError(f"only {len(passing)} vectors pass the filter: fewer than k = {k}")
    vectors = np.load(data_dir / "vectors.npy", mmap_mode="r", allow_pickle=False)
    queries = np.load(data_dir / "queries.npy", mmap_mode="r", allow_pickle=False)
    deep = min(k * depth, len(passing))
    truth, _ = compute_exact_topk(vectors[passing], queries, passing, "L2", deep)
    return {"price": {"$lt": below}}, truth, passing


def probe_ids(run_id: str, num_shards: int, collection: str) -> list[str]:
    """One id per shard for the write probe (found by hashing, as the gateway does)."""
    ids: list[str] = []
    for shard in range(num_shards):
        k = 0
        while shard_for(collection, f"{run_id}-probe-{shard}-{k}", num_shards) != shard:
            k += 1
        ids.append(f"{run_id}-probe-{shard}-{k}")
    return ids


PROBE_TIMEOUT_S = 2.5  # above the gateway's write deadline (2 s): a live gateway answers first


class ConfirmedSeqs:
    """The last confirmed position of each probe id: the write probe sets it, the read probe
    presents it as its token (the contract lets a client use a token another one received)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._seqs: dict[str, int] = {}

    def confirm(self, item: str, seq: int) -> None:
        with self._lock:
            self._seqs[item] = max(seq, self._seqs.get(item, 0))

    def last(self, item: str) -> int | None:
        with self._lock:
            return self._seqs.get(item)


def write_probe(
    gateways: str,
    api_key: str,
    collection: str,
    run_id: str,
    dim: int,
    *,
    num_shards: int,
    history_path: Path,
    stop: threading.Event,
    interval_s: float = 0.2,
    confirmed: ConfirmedSeqs | None = None,
) -> None:
    """One independent writer per shard, each writing every `interval_s` until `stop`, so every
    shard has writes just before, during and after a fault, whatever the scenario.

    Independent, so a write stuck on a frozen gateway (the client only learns it by timeout)
    does not hold back the other shards' measurement. The failover is the one a client sees:
    it includes the time to give up on a gateway that does not answer.
    """

    def one_shard(shard: int, item: str) -> None:
        with DVSClient(
            base_url=gateways,
            api_key=api_key,
            timeout=PROBE_TIMEOUT_S,
            history_path=str(history_path.with_name(f"{history_path.stem}-s{shard}.jsonl")),
            client_id=f"{run_id}-probe-s{shard}",
        ) as client:
            count = 0
            while not stop.is_set():
                count += 1
                with contextlib.suppress(ClientError):  # in the history; keep probing
                    answer = client.upsert(
                        collection, item, [float(count)] + [0.0] * (dim - 1), {"ver": count}
                    )
                    if confirmed is not None:
                        confirmed.confirm(item, int(answer["token"]["seq"]))
                stop.wait(interval_s)

    ids = probe_ids(run_id, num_shards, collection)
    with ThreadPoolExecutor(max_workers=len(ids)) as pool:
        for future in [pool.submit(one_shard, s, item) for s, item in enumerate(ids)]:
            future.result()


def read_probe(
    gateways: str,
    api_key: str,
    collection: str,
    run_id: str,
    *,
    num_shards: int,
    history_path: Path,
    confirmed: ConfirmedSeqs,
    stop: threading.Event,
    interval_s: float = 0.2,
) -> None:
    """One reader per shard: a `get` of the write probe's id at each consistency level every
    `interval_s` until `stop` (RJ-14), for the history checker to judge G5-G7 during a fault.

    - Threads of its own: a slow read must not delay the next write, which measures the failover.
    - No retries: each history line is the answer of ONE gateway. With retries the SDK would hide
      the 503 of a gateway cut off with the minority.
    - One client per level, each with its own turn over the gateways. A single client would send
      its three levels in lockstep: with two nodes down, three gateways are left and each level
      would keep reaching the same one.
    - `read_your_writes` presents the writer's last confirmed position. This client never writes,
      so the SDK would send 0 by itself, a token that every replica satisfies.
    - Nothing is read before the first confirmed write: there is nothing to compare it with.
    """

    def one_shard(shard: int, item: str) -> None:
        with contextlib.ExitStack() as stack:
            clients = {
                level: stack.enter_context(
                    DVSClient(
                        base_url=gateways,
                        api_key=api_key,
                        timeout=PROBE_TIMEOUT_S,
                        max_retries=0,
                        history_path=str(
                            history_path.with_name(f"{history_path.stem}-s{shard}-{level}.jsonl")
                        ),
                        client_id=f"{run_id}-reads-s{shard}-{level}",
                    )
                )
                for level in READ_LEVELS
            }
            while not stop.is_set():
                for level, client in clients.items():
                    seq = confirmed.last(item)
                    if seq is None:
                        break
                    token = seq if level == "read_your_writes" else None
                    with contextlib.suppress(ClientError):  # in the history; keep probing
                        client.get(collection, item, consistency=level, min_seq=token)
                stop.wait(interval_s)

    ids = probe_ids(run_id, num_shards, collection)
    with ThreadPoolExecutor(max_workers=len(ids)) as pool:
        for future in [pool.submit(one_shard, s, item) for s, item in enumerate(ids)]:
            future.result()


def written_ids(histories: Iterable[dict[str, Any]], collection: str) -> list[str]:
    """Every id a write was attempted on, whatever its outcome (the final reads check them)."""
    return sorted(
        {
            str(h["id"])
            for h in histories
            if h.get("op") in WRITE_OPS and h.get("collection") == collection and h.get("id")
        }
    )


def final_reads(
    gateways: str,
    api_key: str,
    collection: str,
    ids: Sequence[str],
    history_path: Path,
    run_id: str,
    threads: int = 8,
) -> dict[str, int]:
    """A strong read of every id (one history), after the workload and the recovery."""
    found = missing = failed = 0
    lock = threading.Lock()

    def read(chunk: Sequence[str], index: int) -> None:
        nonlocal found, missing, failed
        with DVSClient(
            base_url=gateways,
            api_key=api_key,
            timeout=10.0,
            history_path=str(history_path.with_name(f"{history_path.stem}-{index:02d}.jsonl")),
            client_id=f"{run_id}-final-{index:02d}",
        ) as client:
            for item in chunk:
                try:
                    client.get(collection, item, consistency="strong")
                    outcome = "found"
                except ClientError as exc:
                    outcome = "missing" if exc.error_code == "not_found" else "failed"
                with lock:
                    if outcome == "found":
                        found += 1
                    elif outcome == "missing":
                        missing += 1
                    else:
                        failed += 1

    chunks = [list(ids[i::threads]) for i in range(threads)]
    with ThreadPoolExecutor(max_workers=threads) as pool:
        for future in [pool.submit(read, chunk, i) for i, chunk in enumerate(chunks) if chunk]:
            future.result()
    return {"ids": len(ids), "found": found, "not_found": missing, "failed": failed}


def _answers_report(judged: Mapping[str, Any], settled_s: float | None) -> list[str]:
    lines = [
        "",
        "### Every search against the exact answer (G8, G9, P2, P3)",
        "",
        "The right answer of a search is the exact top-k over the shards that answered it.",
        "",
        f"- Judged: {judged['judged']} of {judged['searches']}; wrong: **{judged['wrong']}** "
        f"{judged['why'] or ''}. Every replica had the loaded data {settled_s} s after the load.",
        f"- Refusals that do not name the missing shards: {judged['unnamed']}.",
        "",
        "| Coverage | Searches | Vectors in reach | Recall, mean | Recall, worst | Lost nothing |",
        "|---:|---:|---:|---:|---:|---:|",
        *(
            f"| {c['coverage']:g} | {c['searches']} | {c['vectors']:.3f} | {c['recall']:.4f} | "
            f"{c['min']:.2f} | {100 * c['intact']:.1f} % |"
            for c in judged["by_coverage"]
        ),
    ]
    if judged["examples"]:
        lines += ["", f"Examples: {judged['examples']}"]
    if judged["in_fault"]:
        lines += [
            "",
            f"Searches that started and ended with the fault active (before it was requested, the "
            f"median was {judged['before_ms']} ms):",
            "",
            "| Asked for | Searches | Complete | Partial | Refused (503) | Other | Missing shards "
            "| ms |",
            "|---|---:|---:|---:|---:|---:|---|---|",
        ]
        lines += [
            f"| {name} | {n['searches']} | {n['complete']} | {n['partial']} | {n['refused']} | "
            f"{n['other']} | {n['missing'] or 'none'} | {n['ms']} |"
            for name, n in judged["in_fault"].items()
        ]
    return lines


def _service_report(served: Mapping[str, Any]) -> list[str]:
    return [
        "",
        "### What each shard served during the fault",
        "",
        "Operations by id that started with the fault active; served: answered before it ended.",
        "",
        "| Shard | Writes confirmed | Not confirmed | Longest gap (s) | "
        + " | ".join(f"`{level}` reads" for level in READ_LEVELS)
        + " | Reads not served |",
        "|---|---:|---:|---:|" + "---:|" * (len(READ_LEVELS) + 1),
        *(
            f"| {name} | {n['writes']} | {n['writes_failed']} | {n['gap_s']} | "
            + " | ".join(str(n["reads"][level]) for level in READ_LEVELS)
            + f" | {sum(n['reads_failed'].values())} |"
            for name, n in served.items()
        ),
    ]


def native_report(run: dict[str, Any]) -> str:
    """The phase 2 part of report.md."""
    lines = ["", "## Phase 2 (native cluster)", ""]
    lines.append(
        f"- Gateways: {', '.join(run.get('gateways', []))} (SDK failover, "
        f"{run.get('max_retries')} retries)."
    )
    if run.get("client_timeout_s") is not None:
        lines.append(f"- Timeout of the load clients: {run['client_timeout_s']:g} s per attempt.")
    if run.get("hot_shard") is not None:
        lines.append(
            f"- Hot shard: every write of the load goes to a few ids of s{run['hot_shard']}."
        )
    if run.get("filter"):
        lines.append(
            f"- Filter of the searches: `{json.dumps(run['filter'])}`, which "
            f"{run.get('filter_passes')} of the {run.get('vectors')} vectors pass."
        )
    load = run.get("load") or {}
    if load.get("batches"):
        lines.append(
            f"- Bulk load: {load['loaded']} vectors in {load['seconds']} s "
            f"({load['vectors_per_second']} per second), in {load['batches']} batches sent. "
            f"Confirmed only in part: {load['split_batches']} batches; items sent again: "
            f"{load['retried_items']}; why: {load['item_errors'] or 'none'}."
        )
    faults = run.get("faults") or []
    lines.append(
        f"- Faults: {', '.join(faults) if faults else 'none'}; status `{run.get('fault_status')}`."
    )
    applied = run.get("faults_applied")
    if applied:
        lines.append(f"- Applied as: {', '.join(applied)}.")
    failover = run.get("failover")
    if failover:
        lines += [
            "",
            "### Failover per shard",
            "",
            "From the moment every fault was in place to the first write that started after it "
            "and was confirmed, as a client sees it (a write probe per shard; a stuck gateway "
            "costs its timeout). With few writes per shard the value is an upper bound.",
            "",
            "| Shard | Leader at the fault | Failover (s) | Writes after the fault |",
            "|---|---|---:|---:|",
        ]
        at_fault = run.get("leaders_at_fault") or {}
        for shard, data in failover["per_shard"].items():
            lines.append(
                f"| {shard} | {at_fault.get(shard[1:], '?')} | {data['failover_s']} | "
                f"{data['writes_after']} |"
            )
        lines.append(f"\nMaximum: {failover['max_failover_s']} s.")
    ready = run.get("ready_after_recovery")
    if ready:
        lines += [
            "",
            "### Recovery",
            "",
            f"- Nodes hit: {', '.join(ready['nodes']) or 'none'}; every replica ready "
            f"{ready['seconds']} s after the recovery started (polled every {POLL_S} s).",
        ]
    raft = run.get("raft_events")
    if raft:
        lines += ["", "### Raft and replica events", "", "| Event | Count |", "|---|---:|"]
        lines += [f"| `{name}` | {count} |" for name, count in raft["events"].items()]
        lines.append(
            f"\nStep-downs by reason: {raft['stepped_down_by_reason'] or 'none'}. "
            f"Elections counted by Status: {run.get('elections_from_status')}."
        )
    check = run.get("history_check")
    if check:
        lines += [
            "",
            "### History check (G1-G7)",
            "",
            f"- ok: **{check['ok']}**, violations: {check['total_violations']}, invalid: "
            f"{check['invalid']}.",
            f"- Writes: {check['writes']}; reads: {check['reads']}.",
        ]
        bad = {k: v for k, v in check["violations"].items() if v}
        if bad:
            lines.append(f"- Violations by kind: {bad}.")
    if run.get("write_conflicts") is not None:
        lines.append(
            "- Conflicting writes (confirmed, and started while another confirmed write of the "
            f"same id was in flight): {run['write_conflicts']}."
        )
    reads = run.get("final_reads")
    if reads:
        lines.append(f"- Final strong reads: {reads}.")
    stale = run.get("stale_leader")
    if stale and (stale["corrections"] or stale["redirected_writes"]):
        lines += [
            "",
            "### Gateways that believed in the old leader (F10)",
            "",
            f"- Writes that a replica refused and the gateway sent to the leader it named: "
            f"{stale['redirected_writes']} {stale['by_gateway']}; confirmed: {stale['confirmed']}, "
            f"and {stale['elsewhere']} more through another gateway. `strong` reads: "
            f"{stale['redirected_reads']}.",
            f"- From the redirection to the answer (ms): {stale['answer_ms']}. Sent when the "
            f"gateway already knew the new leader: {stale['sent_after_learning']}.",
            f"- From an election to each gateway that learned it (ms): {stale['wrong_ms']}, "
            f"{stale['corrections']} times, {stale['by_refusal']} of them from a refusal and the "
            "rest from the poll.",
        ]
    judged = run.get("answers")
    if judged:
        lines += _answers_report(judged, run.get("settled_s"))
    served = run.get("service_in_fault")
    if served:
        lines += _service_report(served)
    f20 = run.get("intruders")
    if f20:
        lines += [
            "",
            "### Requests without permission (F20)",
            "",
            f"- Sent: {f20['attempts']}; answered: {f20['answered']} {f20['by_status']}. Answers "
            "that are not the refusal of the contract: "
            f"**{f20['wrong']}** {f20['examples'] or ''}",
            f"- Case and gateway without an answer: {f20['never_answered'] or 'none'}.",
            f"- Answered during the fault: {f20['in_fault']}, by {f20['in_fault_gateways']} "
            f"gateways. Time to refuse (ms): {f20['ms']}; during the fault: {f20['in_fault_ms']}; "
            f"8 MB without a key: {f20['large_ms']}.",
            f"- Documents changed: {f20['changed']}; created: {f20['created']}; not read again: "
            f"{f20['unread']}. Log lines with one of these requests: {f20['past_the_gateway']}; "
            f"with a key: {f20['keys_in_logs']}.",
            f"- Log positions that no confirmed write explains: {f20['extra_positions']}, with "
            f"{f20['new_leaders']} new leaders and {f20['unanswered']} writes that nobody saw "
            "confirmed.",
        ]
    f21 = run.get("replays")
    if f21:
        lines += [
            "",
            "### Captured writes that somebody repeats (F21)",
            "",
            f"- Captured: {f21['captured']} {f21['by_kind']}; abandoned: {f21['abandoned']}. Each "
            f"one repeated {run['resend_after_ms']} ms after the last write of its document.",
            f"- Documents that are not as their owner left them: **{f21['changed']}** "
            f"{f21['changed_ids'] or ''}; not read again: {f21['unread']}.",
            f"- Identical copies answered from the table: {f21['from_table']}; by another leader "
            f"than the one that confirmed: {f21['by_new_leader']}.",
            f"- Log positions that no confirmed write explains: {f21['extra_positions']}, with "
            f"{f21['new_leaders']} new leaders and {f21['unanswered']} writes that nobody saw "
            "confirmed.",
            "",
            "| Repetition | Expected answer | Another one | None |",
            "|---|---:|---:|---:|",
            *(
                f"| {name} | {n['good']} | {n['wrong']} | {n['unanswered']} |"
                for name, n in f21["attacks"].items()
            ),
        ]
        if f21["examples"]:
            lines += ["", f"Examples: {f21['examples']}"]
    twice = run.get("duplicates")
    if twice:
        lines += [
            "",
            "### Writes delivered twice (F9)",
            "",
            "Each write was sent through two gateways with one `request_id`, the second copy "
            f"{run['resend_after_ms']} ms after the first. Log positions that no confirmed write "
            f"explains: {twice['extra_positions']}, with {twice['new_leaders']} new leaders (one "
            f"no-op each) and {twice['unanswered']} writes that nobody saw confirmed.",
            "",
            "| Writes | Both copies confirmed | Same answer | Only one confirmed "
            "| In flight at once "
            "| Second one after a newer version | Answered from the table | By another leader |",
            "|---:|---:|---:|---:|---:|---:|---:|---:|",
            f"| {twice['writes']} | {twice['both_confirmed']} | {twice['same_answer']} | "
            f"{twice['one_confirmed']} | {twice['overlapped']} | {twice['after_newer']} | "
            f"{twice['from_table']} | {twice['by_new_leader']} |",
        ]
    back = run.get("read_back")
    if back:
        lines += [
            "",
            "### Reading back an own write (F11)",
            "",
            "Each read starts `delay` ms after the client got the confirmation of its write. "
            "Missed: it showed an older version. Redirected: the replica was behind the token and "
            "the gateway asked the leader. Redirects that no read explains: "
            f"{back['unexplained_redirects']}.",
            "",
            "| Level | Delay (ms) | Waited, median (ms) | Reads | Missed | Redirected | Failed |",
            "|---|---:|---:|---:|---:|---:|---:|",
        ]
        lines += [
            f"| `{c['level']}` | {c['delay_ms']} | {c['waited_ms']} | {c['reads']} | "
            f"{c['missed']} | {c['redirected']} | {c['failed']} |"
            for c in back["cells"]
        ]
    probed = run.get("reads_in_fault")
    if probed:
        lines += [
            "",
            "### Reads during the fault (G5-G7)",
            "",
            "Reads by id that started and were answered with the fault active "
            f"({probed['window_s']} s). Only the answered ones can be judged by the checker; every "
            f"level answered where it matters: **{probed['checked']}**. Shards that lost their "
            "leader: "
            f"{probed['leaderless_shards'] or 'none'}. Unmatched: answers whose version no "
            "confirmed write explains.",
            "",
            "| Reads | Level | Answered | 503 | Other | Unmatched |",
            "|---|---|---:|---:|---:|---:|",
        ]
        lines += [
            f"| {name} | `{level}` | {n['answered']} | {n['http_503']} | {n['other']} | "
            f"{n['unmatched']} |"
            for name in ("all", "leaderless", "via_cut_off_gateways", "via_other_gateways")
            for level, n in (probed.get(name) or {}).items()
        ]
    lines.append("")
    return "\n".join(lines)


# ───────────────────────────── the run ─────────────────────────────


def _validate(args: argparse.Namespace) -> list[Any]:
    if not _RUN_ID.fullmatch(args.run_id):
        raise ValueError("run id must contain 1..80 safe ASCII letters, digits, '.', '_' or '-'")
    if args.clients < 1 or args.queries < 1 or args.vectors < args.k or args.k < 1:
        raise ValueError("clients/queries/k must be positive and vectors must be at least k")
    if args.scenario in {"e1", "e3"} and (args.clients < 2 or args.clients % 2):
        raise ValueError(f"{args.scenario.upper()} requires an even client count of at least 2")
    if args.k > Limits().k_max:
        raise ValueError(f"the system answers at most k = {Limits().k_max}")
    if (args.scenario == "mix") != (args.write_percent is not None):
        raise ValueError("--write-percent goes with --scenario mix, which needs it")
    if args.write_percent is not None and not 1 <= args.write_percent <= 99:
        raise ValueError("--write-percent must be 1..99 (e2 is the workload without writes)")
    if args.hot_shard is not None and (
        args.scenario not in {"mix", "e3", "duplicate", "replay"} or args.hot_shard < 0
    ):
        raise ValueError(
            "--hot-shard is a shard number, for --scenario mix, e3, duplicate or replay"
        )
    if (args.scenario in {"duplicate", "replay"}) != (args.resend_after is not None):
        raise ValueError("--resend-after goes with --scenario duplicate or replay, which need it")
    if args.resend_after is not None and not 0 <= args.resend_after <= 10_000:
        raise ValueError("--resend-after must be 0..10000 ms")
    if args.scenario == "load" and args.clients != 1:
        raise ValueError("load is one client, the loader: --clients 1")
    searches = args.scenario in {"e1", "e2", "mix"}
    if args.filter_percent is not None and not (searches and 1 <= args.filter_percent <= 100):
        raise ValueError("--filter-percent must be 1..100, for a workload with searches")
    if args.strict_half and not searches:
        raise ValueError("--strict-half is about searches: --scenario e1, e2 or mix")
    if (args.scenario == "read-back") != (args.read_after is not None):
        raise ValueError("--read-after goes with --scenario read-back, which needs it")
    if args.scenario == "read-back":
        if args.clients % len(READ_LEVELS):
            raise ValueError("read-back needs a multiple of 3 clients: each level has its own")
        if args.fault:
            raise ValueError(
                "read-back measures shards without other writes, and with a fault there is a "
                "write probe in every shard; --probe-reads reads during a fault"
            )
    if not (math.isfinite(args.client_timeout) and 0 < args.client_timeout <= 600):
        raise ValueError("--client-timeout must be 0..600 s")
    if not 1 <= args.batch_size <= 1000:
        raise ValueError("batch size must be between 1 and 1000")
    faults = [parse_fault(text) for text in args.fault or []]
    if args.probe_reads and not faults:
        raise ValueError("--probe-reads measures the reads during a fault: give a --fault")
    if faults:
        if not (
            math.isfinite(args.fault_duration)
            and 0 < args.fault_duration <= 3600
            and math.isfinite(args.fault_after)
            and args.fault_after >= 0
        ):
            raise ValueError("fault duration must be 0..3600 s and fault delay non-negative")
        if not Path(args.output_dir).resolve().is_relative_to((ROOT / "runs").resolve()):
            raise ValueError("fault experiment artifacts must be stored under runs/")
    return faults


def run_native(args: argparse.Namespace) -> Path:
    faults = _validate(args)
    gateway_urls = [u.strip().rstrip("/") for u in args.gateways.split(",") if u.strip()]
    gateways = ",".join(gateway_urls)
    server_run_id = os.getenv("DVS_RUN_ID", "compose").strip() or "compose"
    run_dir = Path(args.output_dir).resolve() / args.run_id
    # the containers may already write their logs to runs/<DVS_RUN_ID>/logs: that is expected
    if run_dir.exists() and any(e.name != "logs" or not e.is_dir() for e in run_dir.iterdir()):
        raise FileExistsError(f"run directory already contains experiment data: {run_dir}")
    client_dir, dataset_root, logs_dir = run_dir / "client", run_dir / "dataset", run_dir / "logs"
    for directory in (client_dir, dataset_root, logs_dir):
        directory.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    run: dict[str, Any] = {
        "run_id": args.run_id,
        "scenario": args.scenario,
        "target_kind": "native",
        "base_url": gateway_urls[0],
        "gateways": gateway_urls,
        "max_retries": args.max_retries,
        "collection": args.collection,
        "seed": args.seed,
        "vectors": args.vectors,
        "dim": args.dim,
        "n_clusters": args.n_clusters,
        "queries": args.queries,
        "k": args.k,
        "clients": args.clients,
        "batch_size": args.batch_size,
        "client_timeout_s": args.client_timeout,
        "write_percent": args.write_percent,
        "hot_shard": args.hot_shard,
        "filter_percent": args.filter_percent,
        "strict_half": args.strict_half,
        "read_after_ms": args.read_after,
        "resend_after_ms": args.resend_after,
        "git_commit": _git_commit(),
        "started_at": _utc_now(),
        "started_mono": started,
        "status": "running",
        "faults": [str(f) for f in faults],
        "fault_status": "pending" if faults else "not requested",
        "probe_reads": args.probe_reads,
        "server_run_id": server_run_id,
    }
    if args.scenario == "mix":
        run["writes"] = writes_for(args.queries, args.write_percent)
    if args.scenario == "duplicate":
        run["writes"] = args.queries
    _write_json(run_dir / "run.json", run)
    rows: list[dict[str, Any]] = []
    recall: float | None = None
    e3_check: dict[str, Any] | None = None
    back_ids: dict[int, dict[int, str]] = {}  # read-back: shard -> delay -> id
    keys = {  # what each intruder presents; the ones who are not here present nothing
        "unknown key": secrets.token_urlsafe(24),
        "digest of a key": hashlib.sha256(args.api_key.encode()).hexdigest(),
        "read-only key": args.read_only_api_key,
        "admin key": args.admin_api_key,
        "writer key": args.api_key,
    }
    left: dict[str, list[str]] = {}  # what the intruders left behind
    fault_window: tuple[float, float] | None = None
    fault_asked: float | None = None
    try:
        controller = NativeFaultController(run_dir) if faults else None
        if controller is not None:  # refuse overlaps or too many failures before loading
            controller.plan(faults, beyond_tolerance=args.beyond_tolerance)
        data_dir = generate_and_write(
            DatasetParams(
                name="demo",
                seed=args.seed,
                n=args.vectors,
                dim=args.dim,
                n_clusters=args.n_clusters,
                metric="L2",
                n_queries=args.queries,
                k_gt=min(args.vectors, args.k * DEPTH),
                output_dir=dataset_root,
            )
        )
        with DVSClient(
            base_url=gateways,
            api_key=args.api_key,
            timeout=10.0,
            max_retries=args.max_retries,
            history_path=str(client_dir / "history-loader.jsonl"),
            client_id=f"{args.run_id}-loader",
        ) as loader:
            health = loader.health()
            _write_json(run_dir / "health_before.json", health)
            num_shards = int(health.get("shards") or 1)
            hot_ids = (
                None
                if args.hot_shard is None
                else ids_in_shard(f"{args.run_id}-hot", args.hot_shard, num_shards, args.collection)
            )
            if args.scenario == "read-back":
                if args.clients > num_shards:
                    raise ValueError(f"read-back needs a shard per client: there are {num_shards}")
                back_ids = {
                    s: read_back_ids(args.run_id, s, num_shards, args.collection, args.read_after)
                    for s in range(args.clients)
                }
            status_before = admin_status(gateway_urls, args.admin_api_key)
            _write_json(run_dir / "status_before.json", status_before or {})
            if args.scenario != "load":
                load = load_with_retries(
                    loader, args.collection, data_dir, args.run_id, args.batch_size
                )
                run["load"] = load
                if load["loaded"] != args.vectors:
                    raise RuntimeError(f"loaded {load['loaded']} vectors; expected {args.vectors}")
                run["settled_s"] = wait_settled(
                    lambda: admin_status(gateway_urls, args.admin_api_key)
                )
        if args.intruders:
            targets = prepare(
                gateways,
                args.api_key,
                args.collection,
                args.run_id,
                args.dim,
                num_shards,
                client_dir,
            )

        queries = np.load(data_dir / "queries.npy", mmap_mode="r", allow_pickle=False)
        deep = np.load(data_dir / "gt_ids.npy", mmap_mode="r", allow_pickle=False)
        search_filter: dict[str, Any] | None = None
        passing: np.ndarray | None = None
        if args.filter_percent is not None:
            search_filter, deep, passing = filtered_truth(
                data_dir, args.filter_percent, args.k, DEPTH
            )
            run["filter"], run["filter_passes"] = search_filter, len(passing)
        workload_started, workload_done = threading.Event(), threading.Event()
        fault_errors: list[Exception] = []
        fault_info: dict[str, Any] = {}

        def inject_during_load() -> None:
            assert controller is not None
            if not workload_started.wait(timeout=30):
                return
            if args.fault_after and workload_done.wait(timeout=args.fault_after):
                return
            try:
                at_fault = admin_status(gateway_urls, args.admin_api_key)
                _write_json(run_dir / "status_at_fault.json", at_fault or {})
                fault_info["leaders_at_fault"] = {str(s): n for s, n in leaders(at_fault).items()}
                tokens = controller.apply_all(faults, beyond_tolerance=args.beyond_tolerance)
                fault_info["tokens"] = tokens
                workload_done.wait(timeout=args.fault_duration)
                nodes = hit_nodes(tokens)
                recovery_started = time.monotonic()
                fault_info["recovery_started_mono"] = recovery_started

                def measure_ready() -> None:  # right after the recovery actions
                    ready = wait_replicas_ready(gateway_urls, args.admin_api_key, nodes, 300.0)
                    fault_info["ready"] = {
                        "nodes": nodes,
                        "seconds": None
                        if ready is None
                        else round(time.monotonic() - recovery_started, 3),
                    }

                controller.recover_all(tokens, before_waiting=measure_ready if nodes else None)
            except Exception as exc:
                fault_errors.append(exc)

        fault_thread = probe_thread = reads_thread = intruders_thread = None
        if args.intruders:
            intruders_thread = threading.Thread(
                target=intrude,
                args=(gateway_urls, keys, args.collection, args.run_id, args.dim, targets),
                kwargs={"out": client_dir, "stop": workload_done},
                name="dvs-intruders",
            )
            intruders_thread.start()
        if controller is not None:
            fault_thread = threading.Thread(target=inject_during_load, name="dvs-native-faults")
            fault_thread.start()
            confirmed = ConfirmedSeqs()
            probe_thread = threading.Thread(
                target=write_probe,
                args=(gateways, args.api_key, args.collection, args.run_id, args.dim),
                kwargs={
                    "num_shards": num_shards,
                    "history_path": client_dir / "history-probe.jsonl",
                    "stop": workload_done,
                    "confirmed": confirmed,
                },
                name="dvs-write-probe",
            )
            probe_thread.start()
            if args.probe_reads:
                reads_thread = threading.Thread(
                    target=read_probe,
                    args=(gateways, args.api_key, args.collection, args.run_id),
                    kwargs={
                        "num_shards": num_shards,
                        "history_path": client_dir / "history-reads.jsonl",
                        "confirmed": confirmed,
                        "stop": workload_done,
                    },
                    name="dvs-read-probe",
                )
                reads_thread.start()
        common = {
            "base_url": gateways,
            "api_key": args.api_key,
            "collection": args.collection,
            "run_id": args.run_id,
            "clients": args.clients,
            "history_dir": client_dir,
            "workload_started": workload_started,
            "max_retries": args.max_retries,
            "timeout": args.client_timeout,
        }
        searching = {
            "queries": queries,
            "gt_ids": deep[:, : args.k],
            "k": args.k,
            "extra_filter": search_filter,
            "strict_half": args.strict_half,
        }
        try:
            if args.scenario == "e2":
                rows = run_search_workload(**searching, **common)
            elif args.scenario == "e1":
                rows = run_mixed_workload(operations=args.queries, **searching, **common)
            elif args.scenario == "mix":
                rows = run_ratio_workload(
                    write_percent=args.write_percent, hot_ids=hot_ids, **searching, **common
                )
            elif args.scenario == "load":
                with DVSClient(
                    base_url=gateways,
                    api_key=args.api_key,
                    timeout=args.client_timeout,
                    max_retries=args.max_retries,
                    history_path=str(client_dir / "history-bulk.jsonl"),
                    client_id=f"{args.run_id}-bulk",
                ) as bulk:
                    rows, run["load"] = bulk_load(
                        bulk,
                        args.collection,
                        data_dir,
                        args.run_id,
                        args.batch_size,
                        workload_started,
                    )
            elif args.scenario == "read-back":
                rows = run_read_back_workload(
                    queries=queries,
                    reads=args.queries,
                    delays_ms=args.read_after,
                    num_shards=num_shards,
                    **common,
                )
            elif args.scenario == "replay":
                name = f"{args.run_id}-taped"
                rows = run_replay_workload(
                    queries=queries,
                    ids=[f"{name}-{n:06d}" for n in range(args.queries)]
                    if args.hot_shard is None
                    else ids_in_shard(
                        name, args.hot_shard, num_shards, args.collection, args.queries
                    ),
                    resend_after_ms=args.resend_after,
                    read_only_key=args.read_only_api_key,
                    **common,
                )
            elif args.scenario == "duplicate":
                rows = run_duplicate_workload(
                    queries=queries,
                    writes=args.queries,
                    resend_after_ms=args.resend_after,
                    hot_ids=hot_ids,
                    **common,
                )
            else:
                metadata = [
                    json.loads(line)
                    for line in (data_dir / "metadata.jsonl")
                    .read_text(encoding="utf-8")
                    .splitlines()
                ]
                rows, _ = run_e3_workload(
                    vectors=np.load(data_dir / "vectors.npy", mmap_mode="r", allow_pickle=False),
                    metadata=metadata,
                    operations=args.queries,
                    observations_path=client_dir / "e3_observations.jsonl",
                    item_ids=hot_ids,
                    **common,
                )
                e3_check = check_observations(
                    client_dir / "e3_observations.jsonl", skip_failed_reads=True
                )
                run["e3_check"] = e3_check
        finally:
            workload_done.set()
            for thread in (probe_thread, reads_thread, intruders_thread):
                if thread is not None:
                    thread.join(timeout=30)
            if fault_thread is not None:
                fault_thread.join(timeout=FAULT_RECOVERY_TIMEOUT_S)
                if fault_thread.is_alive():
                    fault_errors.append(RuntimeError("the fault thread did not finish in time"))

        searches = [row for row in rows if row.get("recall") is not None]
        recall = float(np.mean([row["recall"] for row in searches])) if searches else None
        write_latencies(client_dir / "latencies.csv", rows)
        run["fault_windows"] = analyze_run(run_dir)
        searched = any(row["op"] == "search" for row in rows)
        if searched:
            run["deadline_check"] = deadline_check(rows)
            write_answers(client_dir / "answers.jsonl", rows)
        if fault_errors:
            run["fault_status"] = "failed"
            run["fault_error"] = f"{type(fault_errors[0]).__name__}: {fault_errors[0]}"
            raise RuntimeError(run["fault_error"])
        if faults and "tokens" not in fault_info:
            run["fault_status"] = "missed"
            raise RuntimeError("the workload ended before the fault could be injected")
        if faults:
            run["fault_status"] = "recovered"
            run["faults_applied"] = [t["fault"] for t in fault_info["tokens"]]
            run["leaders_at_fault"] = fault_info.get("leaders_at_fault")
            run["ready_after_recovery"] = fault_info.get("ready")

        if args.intruders:
            left = damage(gateways, args.api_key, args.collection, args.run_id, targets, client_dir)
        if args.final_reads:
            ids = written_ids(load_histories(client_dir), args.collection)
            run["final_reads"] = final_reads(
                gateways,
                args.api_key,
                args.collection,
                ids,
                client_dir / "history-final.jsonl",
                args.run_id,
            )
        observations = client_dir / "e3_observations.jsonl"
        run["history_check"] = check_histories(
            [client_dir], observations=[observations] if observations.exists() else []
        )
        histories = load_histories(client_dir)
        # the loads whose writers meet on the same ids; the two copies of a write are not a conflict
        if args.scenario == "e3" or (hot_ids and args.scenario == "mix"):
            run["write_conflicts"] = write_conflicts(histories)
        status_after = admin_status(gateway_urls, args.admin_api_key)
        _write_json(run_dir / "status_after.json", status_after or {})
        if status_after:
            run["durability_check"] = durability_check(histories, status_after["body"])
            run["elections_from_status"] = elections_from_status(status_before, status_after)
        unexplained = extra_positions(histories, status_before, status_after)
        if faults:
            journal = [
                json.loads(line)
                for line in (run_dir / "faults.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            applied = [e for e in journal if e["event"] == "fault_applied"]
            # the reference is the moment EVERY fault is in place: a fault applied later (a
            # docker exec takes a while) leaves the old leader serving until then
            fault_mono = max(e["mono"] for e in applied)
            fault_window = (fault_mono, fault_info["recovery_started_mono"])
            asking = {"fault_requested", "fault_applied"}
            fault_asked = min(e["mono"] for e in journal if e["event"] in asking)
            run["fault_applied_offsets_s"] = {
                e["fault"]: round(e["mono"] - fault_mono, 3) for e in applied
            }
            shards = {int(s) for s in (run.get("leaders_at_fault") or {})} or set(
                leaders(status_after)
            )
            run["failover"] = failover_per_shard(histories, fault_mono, shards)
            run["service_in_fault"] = service_per_shard(
                histories, fault_window, num_shards, READ_LEVELS, WRITE_OPS
            )
            if args.probe_reads:
                run["reads_in_fault"] = reads_in_fault(
                    histories,
                    fault_info["tokens"],
                    {int(s): n for s, n in (run.get("leaders_at_fault") or {}).items()},
                    fault_mono,
                    fault_info["recovery_started_mono"],
                    num_shards,
                )
        if searched:
            truth = Truth(
                data_dir,
                deep,
                k=args.k,
                run_id=args.run_id,
                collection=args.collection,
                num_shards=num_shards,
                passing=passing,
            )
            run["answers"] = answers(rows, truth, fault_window, fault_asked)
        run["status"] = "completed"
        run["loaded_vectors"] = run["load"]["loaded"]
        run["completed_operations"] = len(rows)
        run["completed_searches"] = sum(row["op"] == "search" for row in rows)
        run["completed_writes"] = sum(row["op"] in WRITE_OPS for row in rows)
        run["recall_at_k"] = recall
        return run_dir
    except Exception as exc:
        run["status"] = "failed"
        run["error"] = {"type": type(exc).__name__, "message": str(exc)}
        raise
    finally:
        run["finished_at"] = _utc_now()
        run["duration_seconds"] = time.monotonic() - started
        source = ROOT / "runs" / server_run_id / "logs"
        copied = 0
        if source.is_dir() and source.resolve() != logs_dir.resolve():
            for log_file in sorted(source.glob("*.jsonl")):
                shutil.copy2(log_file, logs_dir / log_file.name)
                copied += 1
        run["server_logs"] = {"source": str(source), "copied": copied}
        run["raft_events"] = count_events(logs_dir, run["started_at"], run["finished_at"])
        if back_ids and run["status"] == "completed":
            redirects = stale_redirects(logs_dir, run["started_at"], run["finished_at"])
            run["read_back"] = read_back(load_histories(client_dir), back_ids, redirects)
        if run["status"] == "completed" and (
            args.intruders or args.scenario in {"duplicate", "replay"}
        ):
            histories, answered = load_histories(client_dir), who_answered(logs_dir)
            elected = run["raft_events"]["events"]["raft.leader_elected"]
            positions = {
                "extra_positions": unexplained,
                "new_leaders": None if answered is None else elected,
                "unanswered": unanswered(histories),
            }
            if args.scenario == "duplicate":
                run["duplicates"] = {**duplicates(histories, answered), **positions}
            if args.scenario == "replay":
                cases = read_replays(client_dir)
                run["replays"] = {**replays(cases, histories, answered), **positions}
            if args.intruders:
                # not the admin key: in the development configuration it is also a client's name
                private = [keys["unknown key"], args.api_key, args.read_only_api_key]
                attempts = read_attempts(client_dir)
                run["intruders"] = {
                    **intruders(attempts, fault_window, logs_dir, args.run_id, private),
                    **left,
                    **positions,
                }
        if run["status"] == "completed":
            run["stale_leader"] = stale_leader(
                logs_dir,
                run["started_at"],
                run["finished_at"],
                load_histories(client_dir),
                gateway_urls,
            )
        _write_json(run_dir / "run.json", run)
        report = build_report(run, rows, recall, e3_check) + native_report(run)
        (run_dir / "report.md").write_text(report, encoding="utf-8")


def _delays(text: str) -> list[int]:
    delays = [int(part) for part in text.split(",")]
    if len(set(delays)) != len(delays) or not all(0 <= d <= 10_000 for d in delays):
        raise argparse.ArgumentTypeError("different delays of 0..10000 ms, separated by commas")
    return delays


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Phase 2 experiment runner (dvs-f2).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Faults use the syntax of experiments/faults_native.py (KIND:TARGET[;k=v]).",
    )
    parser.add_argument(
        "--scenario",
        choices=("e1", "e2", "e3", "mix", "read-back", "duplicate", "replay", "load"),
        default="e2",
        help="e1: searches and as many upserts, by separate clients; e2: searches; e3: writes and "
        "reads of the same 16 ids; mix: searches and --write-percent of upserts; read-back: write "
        "an id and read it --read-after ms later, --queries times per consistency level and delay; "
        "duplicate: --queries writes, each delivered twice through two gateways; "
        "replay: --queries documents, each with a captured write that somebody repeats; "
        "load: the bulk load of --vectors is the workload, so the fault falls during it",
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--gateways", default=",".join(GATEWAYS.values()))
    parser.add_argument("--api-key", default=os.getenv("EXP_API_KEY", "dev-key-rw"))
    parser.add_argument("--admin-api-key", default=os.getenv("EXP_ADMIN_API_KEY", "dev-admin"))
    parser.add_argument(
        "--read-only-api-key", default=os.getenv("EXP_READ_ONLY_API_KEY", "dev-key-ro")
    )
    parser.add_argument("--collection", default="demo")
    parser.add_argument("--seed", type=int, default=int(os.getenv("DATA_SEED", "20261125")))
    parser.add_argument("--vectors", type=int, default=int(os.getenv("DATA_N", "5000")))
    parser.add_argument("--dim", type=int, default=int(os.getenv("DATA_DIM", "128")))
    parser.add_argument("--n-clusters", type=int, default=int(os.getenv("DATA_CLUSTERS", "32")))
    parser.add_argument("--queries", type=int, default=int(os.getenv("DATA_QUERIES", "200")))
    parser.add_argument("--k", type=int, default=int(os.getenv("DATA_K", "10")))
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument(
        "--write-percent",
        type=int,
        help="mix: percentage of the operations that write, besides one search per query",
    )
    parser.add_argument(
        "--hot-shard",
        type=int,
        help="mix, e3 and duplicate: every write goes to 16 ids that live in this shard; replay: "
        "every document lives in it",
    )
    parser.add_argument(
        "--filter-percent",
        type=int,
        help="the searches carry a filter that about this percentage of the vectors pass",
    )
    parser.add_argument(
        "--strict-half",
        action="store_true",
        help="one search in two asks for all or nothing (allow_partial=false)",
    )
    parser.add_argument(
        "--read-after",
        type=_delays,
        metavar="MS,MS...",
        help="read-back: ms from the confirmation of a write to the read of its id",
    )
    parser.add_argument(
        "--resend-after",
        type=int,
        metavar="MS",
        help="duplicate: ms from the first copy of a write to the second one (0: both at once); "
        "replay: ms from the last write of a document to the repetition of the captured one",
    )
    parser.add_argument(
        "--client-timeout",
        type=float,
        default=CLIENT_TIMEOUT_S,
        help="s that a client of the load waits for each attempt (not the loader, nor the probes)",
    )
    parser.add_argument("--max-retries", type=int, default=3, help="SDK retries (failover)")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "runs")
    parser.add_argument("--fault", action="append", help="KIND:TARGET[;k=v]; repeat for two")
    parser.add_argument("--fault-after", type=float, default=1.0, help="s after the load starts")
    parser.add_argument("--fault-duration", type=float, default=5.0, help="s the fault is held")
    parser.add_argument("--beyond-tolerance", action="store_true")
    parser.add_argument(
        "--probe-reads",
        action="store_true",
        help="read the write-probe ids at the three consistency levels during the fault (G5-G7)",
    )
    parser.add_argument(
        "--intruders",
        action="store_true",
        help="during the load, requests without permission to every gateway (F20)",
    )
    parser.add_argument(
        "--final-reads",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="strong read of every written id at the end (G1)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        run_dir = run_native(args)
    except (FaultError, ValueError, FileExistsError, RuntimeError, ClientError) as exc:
        print(f"native run failed: {exc}", file=sys.stderr)
        return 1
    print(run_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
