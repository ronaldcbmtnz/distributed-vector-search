"""J-06: cost of the durable calls of one Raft `Ready` on a given disk (agreement A5).

    python -m experiments.fsync_cost --dir <directory on the disk to measure> [--json-out F]

Inside a node container, on its `/data` volume (where the Raft logs live):

    docker run --rm -v dvs-fsync:/data \
        -v "$PWD/experiments:/workspace/experiments:ro" dvs-native:py312 \
        python -m experiments.fsync_cost --dir /data/fsync-bench

It uses the real `FileLogStore` (J-05) and real commands (a dimension-128 `WriteOp` serialized
with the codec, J-03), and times each kind of call a replica makes while persisting a `Ready`:
- `append_1`: one entry (a follower acknowledging one write; a leader with one proposal);
- `append_batch`: `--batch` entries in one call (a leader's group commit: the proposals that
  arrived while the previous Ready was being persisted go together, one fsync);
- `hard_state`: term and vote (tmp file + fsync + rename + fsync of the directory);
- `ready_new_term`: hard state then one entry, as a follower that hears a new leader;
- `truncate_append`: reconciliation (truncate the last entry, then append one).

Each is measured with fsync on and off (`--no-baseline` skips the latter), so the difference is
the cost of durability on that disk. Output: one JSON object with p50/p95/p99/max in ms.
"""

from __future__ import annotations

import argparse
import json
import shutil
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np

from dvs.core.model import CollectionSpec, Limits
from dvs.core.validation import make_write_op
from dvs.native import codec
from dvs.native.persistence.api import HardState, RaftEntry
from dvs.native.persistence.file_store import FileLogStore

SPEC = CollectionSpec("demo", 128, "l2")


def command(i: int) -> bytes:
    """A realistic log command: a dimension-128 upsert with small metadata."""
    vector = [float(np.float32(np.sin(i + j))) for j in range(128)]
    op = make_write_op("upsert", SPEC, f"v{i}", f"r{i}", Limits(), vector, {"cat": f"c{i % 10}"})
    return codec.encode_command(op)


def summary(samples_ms: list[float]) -> dict[str, float]:
    arr = np.asarray(samples_ms, dtype=np.float64)
    p50, p95, p99 = np.percentile(arr, [50, 95, 99])
    return {
        "n": len(samples_ms),
        "p50_ms": round(float(p50), 3),
        "p95_ms": round(float(p95), 3),
        "p99_ms": round(float(p99), 3),
        "max_ms": round(float(arr.max()), 3),
    }


def measure(directory: Path, *, fsync: bool, iterations: int, batch: int) -> dict[str, Any]:
    if directory.exists():
        shutil.rmtree(directory)
    store = FileLogStore(directory, fsync=fsync)
    store.load()
    commands = [command(i) for i in range(64)]
    state = {"index": 0, "term": 1}
    samples: dict[str, list[float]] = {
        "append_1": [],
        "append_batch": [],
        "hard_state": [],
        "ready_new_term": [],
        "truncate_append": [],
    }

    def entries(n: int) -> list[RaftEntry]:
        out = []
        for _ in range(n):
            state["index"] += 1
            out.append(RaftEntry(state["index"], state["term"], commands[state["index"] % 64]))
        return out

    def timed(kind: str, call: Callable[[], None]) -> None:
        start = time.perf_counter()
        call()
        samples[kind].append((time.perf_counter() - start) * 1000)

    for _ in range(iterations):
        one = entries(1)
        timed("append_1", lambda one=one: store.append(one))  # type: ignore[misc]
        many = entries(batch)
        timed("append_batch", lambda many=many: store.append(many))  # type: ignore[misc]
        timed("hard_state", lambda: store.save_hard_state(HardState(state["term"], "n1")))
        state["term"] += 1
        new = HardState(state["term"], None)
        first = entries(1)

        def new_term(new: HardState = new, first: list[RaftEntry] = first) -> None:
            store.save_hard_state(new)  # same order as ShardReplica._persist
            store.append(first)

        timed("ready_new_term", new_term)
        last = state["index"]
        state["index"] -= 1

        def truncate_append(last: int = last) -> None:
            store.truncate_from(last)
            store.append(entries(1))

        timed("truncate_append", truncate_append)
    entry_bytes = len(commands[0])
    store.close()
    shutil.rmtree(directory)
    return {
        "fsync": fsync,
        "entry_command_bytes": entry_bytes,
        "batch": batch,
        **{kind: summary(values) for kind, values in samples.items()},
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--dir", type=Path, required=True, help="directory on the disk to measure")
    parser.add_argument("--iterations", type=int, default=300)
    parser.add_argument("--batch", type=int, default=64, help="entries of a group-commit append")
    parser.add_argument("--no-baseline", action="store_true", help="skip the run without fsync")
    parser.add_argument("--json-out", type=Path, help="also write the result here")
    args = parser.parse_args(argv)
    result: dict[str, Any] = {"directory": str(args.dir), "iterations": args.iterations}
    result["with_fsync"] = measure(
        args.dir, fsync=True, iterations=args.iterations, batch=args.batch
    )
    if not args.no_baseline:
        result["without_fsync"] = measure(
            args.dir, fsync=False, iterations=args.iterations, batch=args.batch
        )
    text = json.dumps(result, indent=2)
    if args.json_out:
        args.json_out.write_text(text, encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
