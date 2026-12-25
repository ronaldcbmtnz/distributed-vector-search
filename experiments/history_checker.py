"""Checker of SDK operation histories against the contract's guarantees.

It reads the JSONL histories written by the SDK (one line per operation) and, optionally, E3
observation files, and reports every violation found:

- ``lost_write`` (G1): a final strong read does not reflect the last confirmed write of an id;
- ``stale_strong_read`` (G7): a strong read misses a write confirmed before the read started;
- ``read_your_writes`` (G6): a read with a token misses the write of that token;
- ``resurrection``: a read that had to include a confirmed delete shows an older version;
- ``phantom``: a read shows a version no write of that id can have left;
- ``duplicate_applied`` (G2): one request_id confirmed at two positions of its shard;
- ``token_collision`` (G4): two different writes confirmed at the same position of a shard;
- ``mixed`` (G3): an E3 snapshot whose vector and metadata come from different writes.

How a read is matched to a write: a stored vector's version is the position (``seq``) of the write
that left it, the same number as that write's token. A write with an unknown outcome
(``timeout``) may or may not have been applied: it can explain a read, but no read has to show it.
A write recorded as ``error`` was never applied.

Real time: a strong read must include every write confirmed before it started. Comparing the times
of different clients is only meaningful if they all read the same monotonic clock, so every client
must run on the same host (reported among the assumptions).

Usage: ``python -m experiments.history_checker runs/<run>/client [--observations FILE]``.
Exit code: 0 no violation, 1 violations or invalid records, 2 unreadable input.
"""

from __future__ import annotations

import argparse
import bisect
import itertools
import json
import math
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from experiments.e3_checker import check_observations

WRITE_OPS = frozenset({"upsert", "insert", "update", "delete"})
CONSISTENCIES = frozenset({"eventual", "read_your_writes", "strong"})
VIOLATIONS = (
    "lost_write",
    "stale_strong_read",
    "read_your_writes",
    "resurrection",
    "phantom",
    "duplicate_applied",
    "token_collision",
    "mixed",
)
MAX_EXAMPLES = 10
ASSUMPTIONS = (
    "every client reads the same monotonic clock (all run on one host), so the start and end "
    "times of different clients can be compared",
    "a stored vector's version is the seq of the write that left it",
    "the histories hold every write since the store was empty (a fresh cluster per run)",
)

Key = tuple[str, str]  # (collection, id)


@dataclass(frozen=True, slots=True)
class Write:
    key: Key
    deletes: bool
    outcome: str  # ok | timeout | error
    shard: int  # -1 unless confirmed
    seq: int  # -1 unless confirmed
    request_id: str
    t_inv: float
    t_resp: float
    where: str


@dataclass(frozen=True, slots=True)
class Read:
    key: Key
    consistency: str
    min_seq: int
    seq: int | None  # None: the id was not found
    t_inv: float
    t_resp: float
    client_id: Any
    where: str


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) else None


def _position(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


class _Histories:
    """The checked records of every history, parsed."""

    def __init__(self) -> None:
        self.records = 0
        self.writes: list[Write] = []
        self.reads: list[Read] = []
        self.failed_reads = 0
        self.unchecked_reads = 0
        self.invalid: list[dict[str, Any]] = []

    def _bad(self, where: str, reason: str) -> None:
        self.invalid.append({"where": where, "reason": reason})

    def add(self, record: Any, where: str) -> None:
        self.records += 1
        if not isinstance(record, dict):
            self._bad(where, "not a JSON object")
            return
        op = record.get("op")
        if op not in WRITE_OPS and op != "get":
            return  # searches, health, metrics...: not checked here
        collection, item = record.get("collection"), record.get("id")
        t_inv, t_resp = _number(record.get("t_inv_mono")), _number(record.get("t_resp_mono"))
        outcome = record.get("outcome")
        if (
            not isinstance(collection, str)
            or not isinstance(item, str)
            or t_inv is None
            or t_resp is None
            or outcome not in {"ok", "timeout", "error"}
        ):
            self._bad(where, "missing collection, id, times or outcome")
            return
        if op == "get":
            self._add_read(record, (collection, item), outcome, t_inv, t_resp, where)
        else:
            self._add_write(
                record, op == "delete", (collection, item), outcome, t_inv, t_resp, where
            )

    def _add_write(
        self,
        record: dict[str, Any],
        deletes: bool,
        key: Key,
        outcome: str,
        t_inv: float,
        t_resp: float,
        where: str,
    ) -> None:
        request_id = record.get("request_id")
        if not isinstance(request_id, str) or not request_id:
            self._bad(where, "write without a request_id")
            return
        shard = seq = -1
        if outcome == "ok":
            token = record.get("token")
            parsed = (
                (_position(token.get("shard")), _position(token.get("seq")))
                if isinstance(token, dict)
                else (None, None)
            )
            if parsed[0] is None or parsed[1] is None:
                self._bad(where, "confirmed write without a valid token")
                return
            shard, seq = parsed[0], parsed[1]
        self.writes.append(
            Write(key, deletes, outcome, shard, seq, request_id, t_inv, t_resp, where)
        )

    def _add_read(
        self,
        record: dict[str, Any],
        key: Key,
        outcome: str,
        t_inv: float,
        t_resp: float,
        where: str,
    ) -> None:
        if "consistency" not in record:
            self.unchecked_reads += 1  # an older history: reads did not record what they asked
            return
        consistency = record.get("consistency")
        raw_min_seq = record.get("min_seq")
        min_seq = 0 if raw_min_seq is None else _position(raw_min_seq)
        if consistency not in CONSISTENCIES or min_seq is None:
            self._bad(where, "read with an invalid consistency or min_seq")
            return
        if outcome == "ok":
            summary = record.get("result_summary")
            seq = _position(summary.get("seq")) if isinstance(summary, dict) else None
            if seq is None:
                self._bad(where, "found read without the seq it returned")
                return
        elif outcome == "error" and record.get("error_code") == "not_found":
            seq = None
        else:
            self.failed_reads += 1  # it saw nothing
            return
        self.reads.append(
            Read(key, str(consistency), min_seq, seq, t_inv, t_resp, record.get("client_id"), where)
        )


class _IdWrites:
    """The writes of one id, indexed for the read checks."""

    def __init__(self, writes: list[Write]) -> None:
        confirmed = [w for w in writes if w.outcome == "ok"]
        self.at: dict[int, Write] = {w.seq: w for w in confirmed}
        self.deletes = [w for w in confirmed if w.deletes]
        unknown = [w for w in writes if w.outcome == "timeout"]
        self.first_unknown_put = min((w.t_inv for w in unknown if not w.deletes), default=math.inf)
        self.first_unknown_delete = min((w.t_inv for w in unknown if w.deletes), default=math.inf)
        # strong reads: confirmed writes in order of confirmation, the latest by seq so far, and
        # the latest delete so far
        by_time = sorted(confirmed, key=lambda w: w.t_resp)
        self.confirmed_at = [w.t_resp for w in by_time]
        self.latest_by_time = list(
            itertools.accumulate(by_time, lambda a, b: b if b.seq > a.seq else a)
        )
        self.delete_by_time = list(
            itertools.accumulate((w.seq if w.deletes else -1 for w in by_time), max)
        )
        # read-your-writes: confirmed writes in seq order
        self.by_seq = sorted(confirmed, key=lambda w: w.seq)
        self.seqs = [w.seq for w in self.by_seq]
        self.delete_by_seq = list(
            itertools.accumulate((w.seq if w.deletes else -1 for w in self.by_seq), max)
        )

    def required(self, read: Read) -> tuple[Write, int] | None:
        """The latest confirmed write the read must reflect, with the latest confirmed delete it
        must reflect (-1 if none); None if it must reflect nothing."""
        if read.consistency == "strong":
            n = bisect.bisect_left(self.confirmed_at, read.t_inv)  # confirmed before it started
            return (self.latest_by_time[n - 1], self.delete_by_time[n - 1]) if n else None
        if read.consistency == "read_your_writes":
            n = bisect.bisect_right(self.seqs, read.min_seq)  # up to its token
            return (self.by_seq[n - 1], self.delete_by_seq[n - 1]) if n else None
        return None  # eventual: any prefix of the history is allowed

    def deleted_after(self, seq: int, before: float) -> bool:
        """A delete that started before `before` may be ordered after position `seq`."""
        if self.first_unknown_delete < before:
            return True
        return any(d.seq > seq and d.t_inv < before for d in self.deletes)


class _Report:
    def __init__(self) -> None:
        self.counts = dict.fromkeys(VIOLATIONS, 0)
        self.examples: dict[str, list[dict[str, Any]]] = {kind: [] for kind in VIOLATIONS}

    def add(self, kind: str, example: dict[str, Any], count: int = 1) -> None:
        self.counts[kind] += count
        if len(self.examples[kind]) < MAX_EXAMPLES:
            self.examples[kind].append(example)


def _describe(w: Write) -> dict[str, Any]:
    return {"where": w.where, "collection": w.key[0], "id": w.key[1], "request_id": w.request_id}


def _check_positions(writes: list[Write], report: _Report) -> None:
    """G4: one write per position of a shard. G2: one position per request."""
    by_position: dict[tuple[int, int], dict[tuple[str, str, str], Write]] = defaultdict(dict)
    by_request: dict[tuple[str, str, str], dict[tuple[int, int], Write]] = defaultdict(dict)
    for w in writes:
        if w.outcome == "ok":
            identity = (w.key[0], w.key[1], w.request_id)
            by_position[(w.shard, w.seq)].setdefault(identity, w)
            by_request[identity].setdefault((w.shard, w.seq), w)
    for (shard, seq), owners in sorted(by_position.items()):
        if len(owners) > 1:
            report.add(
                "token_collision",
                {"shard": shard, "seq": seq, "writes": [_describe(w) for w in owners.values()]},
            )
    for (collection, item, request_id), positions in sorted(by_request.items()):
        if len(positions) > 1:
            report.add(
                "duplicate_applied",
                {
                    "collection": collection,
                    "id": item,
                    "request_id": request_id,
                    "tokens": [
                        {"shard": s, "seq": q, "where": w.where}
                        for (s, q), w in sorted(positions.items())
                    ],
                },
            )


def _read_example(read: Read, detail: str, required: Write | None = None) -> dict[str, Any]:
    example = {
        "where": read.where,
        "client_id": read.client_id,
        "collection": read.key[0],
        "id": read.key[1],
        "consistency": read.consistency,
        "min_seq": read.min_seq,
        "read_seq": read.seq,  # None: not found
        "detail": detail,
    }
    if required is not None:
        example["required_seq"] = required.seq
        example["required_where"] = required.where
    return example


def _check_reads(writes: list[Write], reads: list[Read], report: _Report) -> int:
    """G1, G6, G7, resurrections and phantoms. Returns the number of final strong reads."""
    grouped: dict[Key, list[Write]] = defaultdict(list)
    for w in writes:
        grouped[w.key].append(w)
    index = {key: _IdWrites(ws) for key, ws in grouped.items()}
    none = _IdWrites([])
    workload_end = max((w.t_resp for w in writes), default=-math.inf)
    finals = 0

    for read in reads:
        ids = index.get(read.key, none)
        final = read.consistency == "strong" and read.t_inv > workload_end
        finals += final
        missed = (
            "read_your_writes"
            if read.consistency == "read_your_writes"
            else "lost_write"
            if final
            else "stale_strong_read"
        )

        # 1. which write left the version it saw?
        if read.seq is not None:
            source = ids.at.get(read.seq)
            if source is not None and source.deletes:
                report.add("phantom", _read_example(read, "shows a delete's position as a value"))
            # the same instant proves no order: some clocks advance in steps of 15 ms (Windows)
            elif source is not None and source.t_inv > read.t_resp:
                report.add("phantom", _read_example(read, "shows a write that started after it"))
            elif source is None and ids.first_unknown_put > read.t_resp:
                report.add("phantom", _read_example(read, "no write of this id left this version"))

        # 2. does it reflect every write it had to?
        needed = ids.required(read)
        if needed is None:
            continue
        latest, last_delete = needed
        if read.seq is not None:
            if read.seq < latest.seq:
                if last_delete > read.seq:
                    report.add("resurrection", _read_example(read, "shows a deleted value", latest))
                else:
                    report.add(missed, _read_example(read, "misses a confirmed write", latest))
        elif not latest.deletes and not ids.deleted_after(latest.seq, read.t_resp):
            report.add(missed, _read_example(read, "id not found after a confirmed write", latest))
    return finals


def _history_files(paths: Iterable[str | Path]) -> list[Path]:
    files: list[Path] = []
    for raw in paths:
        path = Path(raw)
        files.extend(sorted(path.glob("history-*.jsonl")) if path.is_dir() else [path])
    if not files:
        raise ValueError("no history files to check")
    return files


def check_histories(
    paths: Iterable[str | Path], *, observations: Iterable[str | Path] = ()
) -> dict[str, Any]:
    """Check the histories in `paths` (files, or directories of ``history-*.jsonl``) and the E3
    observation files in `observations`."""
    histories = _Histories()
    files = _history_files(paths)
    for path in files:
        with path.open(encoding="utf-8") as stream:
            for number, line in enumerate(stream, start=1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"{path}: invalid JSON on line {number}") from exc
                histories.add(record, f"{path.name}:{number}")

    report = _Report()
    _check_positions(histories.writes, report)
    finals = _check_reads(histories.writes, histories.reads, report)

    observation_files = [str(p) for p in observations]
    invalid_snapshots = 0
    for path in observation_files:
        e3 = check_observations(path, skip_failed_reads=True)
        invalid_snapshots += e3["invalid"]
        if e3["mixed"]:
            report.add("mixed", {"file": path, "examples": e3["examples"]}, count=e3["mixed"])

    violations = sum(report.counts.values())
    invalid = len(histories.invalid) + invalid_snapshots
    reads = Counter(r.consistency for r in histories.reads)
    return {
        "histories": [str(p) for p in files],
        "observations": observation_files,
        "records": histories.records,
        "writes": dict(Counter(w.outcome for w in histories.writes)),
        "reads": {
            "eventual": reads["eventual"],
            "read_your_writes": reads["read_your_writes"],
            "strong": reads["strong"],
            "final": finals,
            "failed": histories.failed_reads,
            "unchecked": histories.unchecked_reads,
        },
        "ids": len({w.key for w in histories.writes} | {r.key for r in histories.reads}),
        "violations": report.counts,
        "total_violations": violations,
        "examples": {kind: ex for kind, ex in report.examples.items() if ex},
        "invalid": invalid,
        "invalid_examples": histories.invalid[:MAX_EXAMPLES],
        "assumptions": list(ASSUMPTIONS),
        "ok": violations == 0 and invalid == 0,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument(
        "histories", nargs="+", type=Path, help="history files or run client/ directories"
    )
    parser.add_argument(
        "--observations", nargs="*", type=Path, default=[], help="E3 observation files (G3)"
    )
    args = parser.parse_args(argv)
    try:
        result = check_histories(args.histories, observations=args.observations)
    except (OSError, ValueError) as exc:
        print(f"history checker failed: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
