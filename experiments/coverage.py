"""P2 and P3: what the searches answered while a part of the data was out of reach.

The index is exact, so the right answer of a search is known even when shards are missing: the k
nearest vectors among those that live in the shards that answered. `Truth` computes it from the
generated data and `answers` compares, one by one, every search of a load:

- the results: none missing, none extra, in order (G9 for a complete answer, P3 for a partial one);
- the label: `partial`, `coverage` and `missing_shards` say the same thing (G8);
- a search with `allow_partial=false` never gets a partial answer (P2).

`coverage` is the share of the shards that answered. It is not a promise about one search: its k
nearest vectors are not spread evenly over the shards. `by_coverage` shows both numbers.

All of it runs after the load, so it takes no time from the clients that it measures.
"""

from __future__ import annotations

import itertools
import json
import time
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

from dvs.core.hashing import shard_for
from experiments.analysis import percentile
from experiments.data_gen import compute_exact_topk

#: The true answers are generated this many times deeper than k: what a partial answer should hold
#: is then almost always in them, without another pass over the vectors.
DEPTH = 10
ANSWER_FIELDS = ("t_inv", "t_resp", "query", "strict", "status", "coverage", "missing", "returned")
REFUSED = "error:http_503:unavailable"
#: Close to the 120 ms that the gateway gives one attempt. With a median like this before any fault,
#: healthy shards go missing because the host is slow.
SLOW_HOST_MS = 100.0


class Truth:
    """The exact answer of each query over the shards that are left."""

    def __init__(
        self,
        data_dir: Path,
        deep: np.ndarray,
        *,
        k: int,
        run_id: str,
        collection: str,
        num_shards: int,
        passing: np.ndarray | None = None,
    ) -> None:
        """`deep`: for each query, its nearest vectors, at least k of them if there are that many.
        `passing`: the vectors that the filter of the searches lets through (None: all)."""
        self.vectors = np.load(data_dir / "vectors.npy", mmap_mode="r", allow_pickle=False)
        self.queries = np.load(data_dir / "queries.npy", mmap_mode="r", allow_pickle=False)
        self.deep, self.k, self.num_shards = deep, k, num_shards
        self.shard_of = np.asarray(
            [shard_for(collection, f"{run_id}-{i}", num_shards) for i in range(len(self.vectors))]
        )
        self.passing = np.arange(len(self.vectors)) if passing is None else passing

    def expected(self, query: int, missing: Iterable[int]) -> list[int]:
        """The k nearest vectors of the shards that are not `missing`, nearest first."""
        gone = list(missing)
        near = np.asarray(self.deep[query])
        near = near[~np.isin(self.shard_of[near], gone)]
        if len(near) < self.k and self.deep.shape[1] < len(self.passing):
            left = self.passing[~np.isin(self.shard_of[self.passing], gone)]
            if not len(left):
                return []
            found, _ = compute_exact_topk(
                self.vectors[left], self.queries[[query]], left, "L2", min(self.k, len(left))
            )
            near = found[0]
        return [int(i) for i in near[: self.k]]

    def share(self, missing: Iterable[int]) -> float:
        """The share of the searchable vectors that live in the shards that are left."""
        return float(1.0 - np.isin(self.shard_of[self.passing], list(missing)).mean())


def write_answers(path: Path, rows: Iterable[Mapping[str, Any]]) -> None:
    """What every search returned, to judge it again without repeating the run."""
    with path.open("w", encoding="utf-8") as lines:
        for row in rows:
            if row["op"] == "search":
                lines.write(json.dumps({key: row.get(key) for key in ANSWER_FIELDS}) + "\n")


def _fault(row: Mapping[str, Any], truth: Truth) -> str | None:
    """What is wrong with one answer, if anything."""
    missing, partial = row["missing"], row["status"] == "partial"
    share = (truth.num_shards - len(missing)) / truth.num_shards
    if partial != bool(missing) or row["coverage"] != share:
        return "label"
    if partial and row["strict"]:
        return "partial answer to a search that did not allow it"
    return None if row["returned"] == truth.expected(row["query"], missing) else "results"


def _times(rows: Sequence[Mapping[str, Any]]) -> dict[str, float | None]:
    took = [1000 * (row["t_resp"] - row["t_inv"]) for row in rows]
    return {
        "p50": percentile(took, 50),
        "p99": percentile(took, 99),
        "max": max(took, default=None),
    }


def _kind(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """How the searches of one kind ended."""
    ended = {
        "complete": [r for r in rows if r["status"] == "ok"],
        "partial": [r for r in rows if r["status"] == "partial"],
        "refused": [r for r in rows if r["status"] == REFUSED],
    }
    other = len(rows) - sum(map(len, ended.values()))
    return {
        "searches": len(rows),
        **{name: len(some) for name, some in ended.items()},
        "other": other,
        "ms": {name: _times(some) for name, some in ended.items() if some},
        "missing": sorted({s for r in rows for s in r["missing"]}),
    }


def answers(
    rows: Iterable[Mapping[str, Any]],
    truth: Truth,
    window: tuple[float, float] | None,
    asked: float | None = None,
) -> dict[str, Any]:
    """Every search of the load against `truth`. `window`: when the fault started and ended;
    `asked`: when it was requested, which for a delay on the five nodes is some seconds earlier.

    - `judged`: searches that returned something; `wrong`, those with an error, by kind in `why`
      and with some `examples`.
    - `by_coverage`: recall@k of the answers with each coverage. `intact`: the share of them that
      lost nothing; `vectors`: the share of the vectors that lived in the shards that answered.
    - `in_fault`: the searches that started and ended with the fault active, apart for those that
      accept a partial answer (`tolerant`) and those that do not (`strict`).
    - `before_ms`: the median time of the searches that ended before the fault was requested.
    - `unnamed`: refusals that do not say which shards are missing.
    """
    searches = [row for row in rows if row["op"] == "search"]
    judged = [row for row in searches if row["status"] in {"ok", "partial"}]
    why: dict[str, int] = {}
    examples = []
    for row in judged:
        fault = _fault(row, truth)
        if fault:
            why[fault] = why.get(fault, 0) + 1
            if len(examples) < 5:
                expected = truth.expected(row["query"], row["missing"])
                shown = {key: row[key] for key in ANSWER_FIELDS if not key.startswith("t_")}
                examples.append({"why": fault, **shown, "expected": expected})
    by_coverage = []
    for coverage in sorted({row["coverage"] for row in judged}, reverse=True):
        some = [row for row in judged if row["coverage"] == coverage]
        recalls = [row["recall"] for row in some]
        by_coverage.append(
            {
                "coverage": coverage,
                "searches": len(some),
                "recall": float(np.mean(recalls)),
                "min": float(min(recalls)),
                "intact": sum(r == 1.0 for r in recalls) / len(some),
                "vectors": float(np.mean([truth.share(row["missing"]) for row in some])),
            }
        )
    inside = [
        row
        for row in searches
        if window and window[0] <= row["t_inv"] <= row["t_resp"] <= window[1]
    ]
    refused = [row for row in searches if row["status"] == REFUSED]
    return {
        "searches": len(searches),
        "judged": len(judged),
        "wrong": sum(why.values()),
        "why": why,
        "examples": examples,
        "by_coverage": by_coverage,
        "unnamed": sum(not row["missing"] for row in refused),
        "before_ms": None
        if asked is None
        else _times([row for row in searches if row["t_resp"] < asked])["p50"],
        "in_fault": {
            "tolerant": _kind([row for row in inside if not row["strict"]]),
            "strict": _kind([row for row in inside if row["strict"]]),
        }
        if window
        else None,
    }


def settled(status: Mapping[str, Any] | None) -> bool:
    """Every replica of every shard has applied all that any of them knows to be committed."""
    replicas = ((status or {}).get("body") or {}).get("replicas") or []
    shards: dict[int, list[Mapping[str, Any]]] = {}
    for replica in replicas:
        shards.setdefault(int(replica["shard"]), []).append(replica)
    return bool(shards) and all(
        all(r.get("ready") and "applied_seq" in r for r in group)
        and min(r["applied_seq"] for r in group) >= max(r["commit_seq"] for r in group)
        for group in shards.values()
    )


def service_per_shard(
    histories: Iterable[Mapping[str, Any]],
    window: tuple[float, float],
    num_shards: int,
    levels: Sequence[str],
    writes: Iterable[str],
) -> dict[str, dict[str, Any]]:
    """Which shards went on writing and reading by id while the fault was active.

    An operation counts if it started in `window`, and as served only if it was also answered in
    it: what is confirmed once the fault is over says nothing about it. `gap_s` is the longest time
    of the window without a confirmed write.
    """
    start, end = window
    kinds = frozenset(writes)
    out: dict[str, dict[str, Any]] = {
        f"s{shard}": {
            "writes": 0,
            "writes_failed": 0,
            "gap_s": None,
            "reads": dict.fromkeys(levels, 0),
            "reads_failed": dict.fromkeys(levels, 0),
        }
        for shard in range(num_shards)
    }
    confirmed: dict[str, list[float]] = {name: [start, end] for name in out}
    for h in histories:
        op, level = h.get("op"), h.get("consistency")
        if not start <= h["t_inv_mono"] <= end or not (op in kinds or op == "get"):
            continue
        name = f"s{shard_for(str(h['collection']), str(h['id']), num_shards)}"
        found = h.get("outcome") == "ok" or (op == "get" and h.get("error_code") == "not_found")
        served = found and h["t_resp_mono"] <= end
        if op in kinds:
            out[name]["writes" if served else "writes_failed"] += 1
            if served:
                confirmed[name].append(h["t_resp_mono"])
        elif level in out[name]["reads"]:
            out[name]["reads" if served else "reads_failed"][level] += 1
    for name, times in confirmed.items():
        times.sort()
        gaps = [after - before for before, after in itertools.pairwise(times)]
        out[name]["gap_s"] = round(max(gaps), 3)
    return out


def wait_settled(fetch: Any, timeout_s: float = 10.0, poll_s: float = 0.2) -> float | None:
    """Seconds until `fetch()` (an admin status) shows every replica up to date; None if it never
    does. An `eventual` search may read a replica that is behind: only after this is "a result of
    the loaded data is missing" always an error."""
    started = time.monotonic()
    while True:
        if settled(fetch()):
            return round(time.monotonic() - started, 3)
        if time.monotonic() - started >= timeout_s:
            return None
        time.sleep(poll_s)
