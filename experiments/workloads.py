"""Deterministic client workloads used by the experiment runners of phases 1 to 3."""

from __future__ import annotations

import itertools
import json
import threading
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from queue import SimpleQueue
from typing import Any

import numpy as np

from dvs.client import DVSClient
from dvs.client.errors import APIError, ClientError
from dvs.core.hashing import shard_for

CLIENT_TIMEOUT_S = 10.0  # per attempt; `--client-timeout` of runner_native changes it
SHARED_IDS = 16  # the ids that E3 and a hot shard write again and again
SHARED_IDS_SEED = 16
READ_LEVELS = ("eventual", "read_your_writes", "strong")
PAUSE_S = 0.1  # the longest pause before a write that is read back: one heartbeat of the leader
SETTLE_S = 1.0  # for every replica to apply the first write of each of those ids


def draw_shared_ids(count: int, operations: int) -> list[int]:
    """Which shared id each operation uses, the same in every run.

    Drawn, not in turns: with 16 ids in turns and 1, 2, 4, 8 or 16 writers, every id always gets
    the same writer, and no write ever meets another one on its id.
    """
    draw = np.random.default_rng(SHARED_IDS_SEED).integers(count, size=operations)
    return [int(index) for index in draw]


def ids_in_shard(
    prefix: str, shard: int, num_shards: int, collection: str, count: int = SHARED_IDS
) -> list[str]:
    """The first `count` ids `prefix-0000`, `prefix-0001`... that live in `shard`."""
    if not 0 <= shard < num_shards:
        raise ValueError(f"shard {shard} does not exist: the cluster has {num_shards}")
    names = (f"{prefix}-{index:04d}" for index in itertools.count())
    mine = (name for name in names if shard_for(collection, name, num_shards) == shard)
    return list(itertools.islice(mine, count))


def load_vectors(
    client: DVSClient,
    collection: str,
    dataset_dir: Path,
    run_id: str,
    batch_size: int,
) -> int:
    """Load a namespaced dataset and fail the run if any batch item fails."""
    vectors = np.load(dataset_dir / "vectors.npy", mmap_mode="r", allow_pickle=False)
    with (
        (dataset_dir / "ids.txt").open(encoding="utf-8") as ids_file,
        (dataset_dir / "metadata.jsonl").open(encoding="utf-8") as metadata_file,
    ):
        batch: list[dict[str, Any]] = []
        loaded = 0
        for vector, raw_id, raw_metadata in zip(vectors, ids_file, metadata_file, strict=True):
            metadata = json.loads(raw_metadata)
            metadata["experiment_run_id"] = run_id
            batch.append(
                {
                    "id": f"{run_id}-{raw_id.rstrip('\r\n')}",
                    "vector": vector.tolist(),
                    "metadata": metadata,
                }
            )
            if len(batch) == batch_size:
                loaded += _check_batch(client.batch(collection, batch), len(batch))
                batch.clear()
        if batch:
            loaded += _check_batch(client.batch(collection, batch), len(batch))
    return loaded


def _check_batch(response: dict[str, Any], expected: int) -> int:
    results = response.get("results")
    if not isinstance(results, list) or len(results) != expected:
        raise RuntimeError("batch response does not match the submitted item count")
    failures = [
        item for item in results if not isinstance(item, dict) or item.get("ok") is not True
    ]
    if failures:
        raise RuntimeError(f"dataset load failed for {len(failures)} vector(s)")
    return len(results)


def _failure_status(exc: Exception) -> str:
    if isinstance(exc, APIError):
        return f"error:http_{exc.status_code}:{exc.error_code or 'api_error'}"
    return f"error:{type(exc).__name__}"


def _search(
    client: DVSClient,
    operation_index: int,
    query_index: int,
    *,
    collection: str,
    queries: np.ndarray,
    gt_ids: np.ndarray,
    k: int,
    run_id: str,
    extra_filter: Mapping[str, Any] | None = None,
    strict: bool = False,
) -> dict[str, Any]:
    """One search of the loaded dataset, and its recall. `gt_ids` must match `extra_filter`.

    `strict`: all or nothing (`allow_partial=false`). The row keeps what came back and which shards
    were missing, for `experiments.coverage` to judge it after the load."""
    t_inv = time.monotonic()
    partial = None
    coverage = None
    recall: float | None = 0.0
    returned: list[int | str] = []
    missing: list[int] = []
    try:
        result = client.search(
            collection,
            queries[query_index].tolist(),
            k=k,
            consistency="eventual",
            allow_partial=not strict,
            filter={"experiment_run_id": run_id, **(extra_filter or {})},
        )
        partial_value = result.get("partial")
        partial = partial_value if isinstance(partial_value, bool) else None
        coverage_value = result.get("coverage")
        if isinstance(coverage_value, (int, float)) and not isinstance(coverage_value, bool):
            coverage = float(coverage_value)
        hits = result.get("results", [])
        if not isinstance(hits, list):
            raise RuntimeError("search response results is not a list")
        returned = [_dataset_index(str(item["id"]), run_id) for item in hits]
        missing = _missing_shards(result)
        expected = {int(item) for item in gt_ids[query_index]}
        recall = len(expected.intersection(returned)) / min(k, len(expected))
        status = "partial" if partial else "ok"
    except (ClientError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        status = _failure_status(exc)
        if isinstance(exc, ClientError):
            missing = _missing_shards(exc.details)
        if strict and missing:
            recall = None  # it asked for nothing rather than a part, and that is what it got
    t_resp = time.monotonic()
    return {
        "operation_index": operation_index,
        "op": "search",
        "t_inv": t_inv,
        "t_resp": t_resp,
        "latency_ms": (t_resp - t_inv) * 1000.0,
        "status": status,
        "partial": partial,
        "coverage": coverage,
        "recall": recall,
        "query": query_index,
        "strict": strict,
        "missing": missing,
        "returned": returned,
    }


def _dataset_index(item_id: str, run_id: str) -> int | str:
    """The position in the dataset of a loaded vector; any other id, as it came."""
    number = item_id.removeprefix(f"{run_id}-")
    return int(number) if number != item_id and number.isdecimal() else item_id


def _missing_shards(answer: Mapping[str, Any]) -> list[int]:
    """The shards that a partial answer, or a refusal, says that are missing."""
    return sorted(int(m["shard"]) for m in answer.get("missing_shards") or [])


def _upsert(
    client: DVSClient,
    operation_index: int,
    item_id: str,
    version: int,
    *,
    collection: str,
    queries: np.ndarray,
    run_id: str,
    request_id: str | None = None,  # None: the SDK makes one up
) -> dict[str, Any]:
    """One upsert that the searches never return: its metadata name another run."""
    t_inv = time.monotonic()
    status = "ok"
    try:
        vector = queries[(version - 1) % len(queries)].copy()
        vector[0] = float(version)
        client.upsert(
            collection,
            item_id,
            vector.tolist(),
            {
                "cat": "c0",
                "price": 0.0,
                "tags": ["t0"],
                "ver": version,
                "experiment_run_id": f"{run_id}-writes",
            },
            request_id=request_id,
        )
    except (ClientError, ValueError, TypeError) as exc:
        status = _failure_status(exc)
    t_resp = time.monotonic()
    return {
        "operation_index": operation_index,
        "op": "upsert",
        "t_inv": t_inv,
        "t_resp": t_resp,
        "latency_ms": (t_resp - t_inv) * 1000.0,
        "status": status,
        "partial": False,
        "coverage": None,
        "recall": None,
    }


def _search_rows(
    client_index: int,
    query_indices: list[int],
    *,
    base_url: str,
    api_key: str,
    collection: str,
    queries: np.ndarray,
    gt_ids: np.ndarray,
    k: int,
    run_id: str,
    history_path: Path,
    workload_started: threading.Event,
    max_retries: int = 0,
    timeout: float = CLIENT_TIMEOUT_S,
    extra_filter: Mapping[str, Any] | None = None,
    strict_half: bool = False,
) -> list[dict[str, Any]]:
    rows = []
    with DVSClient(
        base_url=base_url,
        api_key=api_key,
        timeout=timeout,
        max_retries=max_retries,
        history_path=str(history_path),
        client_id=f"{run_id}-search-{client_index:02d}",
    ) as client:
        for operation_index, query_index in enumerate(query_indices):
            workload_started.set()
            rows.append(
                _search(
                    client,
                    operation_index,
                    query_index,
                    collection=collection,
                    queries=queries,
                    gt_ids=gt_ids,
                    k=k,
                    run_id=run_id,
                    extra_filter=extra_filter,
                    strict=strict_half and operation_index % 2 == 1,
                )
            )
    return rows


def run_search_workload(
    *,
    base_url: str,
    api_key: str,
    collection: str,
    queries: np.ndarray,
    gt_ids: np.ndarray,
    k: int,
    run_id: str,
    clients: int,
    history_dir: Path,
    workload_started: threading.Event,
    max_retries: int = 0,
    timeout: float = CLIENT_TIMEOUT_S,
    extra_filter: Mapping[str, Any] | None = None,
    strict_half: bool = False,
) -> list[dict[str, Any]]:
    query_count = len(queries)
    rows: list[dict[str, Any]] = []
    futures = []
    with ThreadPoolExecutor(max_workers=clients) as pool:
        for client_index in range(clients):
            indices = list(range(client_index, query_count, clients))
            if indices:
                futures.append(
                    pool.submit(
                        _search_rows,
                        client_index,
                        indices,
                        base_url=base_url,
                        api_key=api_key,
                        collection=collection,
                        queries=queries,
                        gt_ids=gt_ids,
                        k=k,
                        run_id=run_id,
                        history_path=history_dir / f"history-c{client_index:02d}.jsonl",
                        workload_started=workload_started,
                        max_retries=max_retries,
                        timeout=timeout,
                        extra_filter=extra_filter,
                        strict_half=strict_half,
                    )
                )
        for future in as_completed(futures):
            rows.extend(future.result())
    return rows


def run_e3_workload(
    *,
    base_url: str,
    api_key: str,
    collection: str,
    vectors: np.ndarray,
    metadata: list[dict[str, Any]],
    operations: int,
    clients: int,
    run_id: str,
    history_dir: Path,
    observations_path: Path,
    workload_started: threading.Event,
    max_retries: int = 0,
    timeout: float = CLIENT_TIMEOUT_S,
    item_ids: Sequence[str] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Concurrent GET and upsert operations over the same few ids (`item_ids`, or 16 of any shard).

    The writers must meet on the same id: F12 is about conflicting writes. Until phase 3 the ids
    went in turns and, with 8 clients, each one always had the same writer.
    """
    if clients < 2 or clients % 2:
        raise ValueError(
            "E3 requires an even client count of at least 2 (half readers, half writers)"
        )
    shared_count = min(SHARED_IDS, len(vectors))
    if shared_count < 1 or operations < 1:
        raise ValueError("E3 requires at least one vector and one operation")
    if item_ids is None:
        item_ids = [f"{run_id}-e3-{index:04d}" for index in range(shared_count)]
    if len(item_ids) != shared_count:
        raise ValueError(f"E3 needs {shared_count} shared ids")
    draw = draw_shared_ids(shared_count, operations)
    versions = [0] * shared_count
    locks = [threading.Lock() for _ in range(shared_count)]
    writer_count = clients // 2
    observations: list[dict[str, Any]] = []
    observation_lock = threading.Lock()
    rows: list[dict[str, Any]] = []

    with DVSClient(
        base_url=base_url,
        api_key=api_key,
        timeout=CLIENT_TIMEOUT_S,
        max_retries=max_retries,
        history_path=str(history_dir / "history-e3-setup.jsonl"),
        client_id=f"{run_id}-e3-setup",
    ) as setup:
        initial = []
        for index, item_id in enumerate(item_ids):
            vector = vectors[index].copy()
            vector[0] = 0.0
            item_metadata = dict(metadata[index])
            item_metadata.update({"ver": 0, "experiment_run_id": run_id})
            initial.append({"id": item_id, "vector": vector.tolist(), "metadata": item_metadata})
        _check_batch(setup.batch(collection, initial), len(initial))

    def worker(role: str, worker_index: int) -> list[dict[str, Any]]:
        local_rows: list[dict[str, Any]] = []
        history_path = history_dir / f"history-e3-{role}{worker_index:02d}.jsonl"
        with DVSClient(
            base_url=base_url,
            api_key=api_key,
            timeout=timeout,
            max_retries=max_retries,
            history_path=str(history_path),
            client_id=f"{run_id}-e3-{role}{worker_index:02d}",
        ) as client:
            for operation_index in range(worker_index, operations, writer_count):
                item_index = draw[operation_index]
                item_id = item_ids[item_index]
                workload_started.set()
                t_inv = time.monotonic()
                status = "ok"
                if role == "writer":
                    # The lock only hands out unique version numbers. The upsert itself runs
                    # outside it so writers race on the same id: E3 must exercise concurrent
                    # conflicting writes (F12), not writes serialized by the client.
                    with locks[item_index]:
                        versions[item_index] += 1
                        version = versions[item_index]
                    vector = vectors[item_index].copy()
                    vector[0] = float(version)
                    item_metadata = dict(metadata[item_index])
                    item_metadata.update({"ver": version, "experiment_run_id": run_id})
                    try:
                        client.upsert(
                            collection,
                            item_id,
                            vector.tolist(),
                            item_metadata,
                        )
                    except (ClientError, ValueError, TypeError) as exc:
                        status = _failure_status(exc)
                else:
                    try:
                        snapshot = client.get(collection, item_id, consistency="eventual")
                        record = {"id": item_id, "response": snapshot}
                        with observation_lock:
                            observations.append(record)
                    except (ClientError, ValueError, TypeError) as exc:
                        status = _failure_status(exc)
                        with observation_lock:
                            observations.append({"id": item_id, "status": status})
                t_resp = time.monotonic()
                local_rows.append(
                    {
                        "operation_index": operation_index,
                        "op": "upsert" if role == "writer" else "get",
                        "t_inv": t_inv,
                        "t_resp": t_resp,
                        "latency_ms": (t_resp - t_inv) * 1000.0,
                        "status": status,
                        "partial": False,
                        "coverage": None,
                        "recall": None,
                    }
                )
        return local_rows

    with ThreadPoolExecutor(max_workers=clients) as pool:
        futures = [
            pool.submit(worker, role, index)
            for role in ("writer", "reader")
            for index in range(writer_count)
        ]
        for future in as_completed(futures):
            rows.extend(future.result())

    observations_path.write_text(
        "".join(
            json.dumps(item, ensure_ascii=False, allow_nan=False) + "\n" for item in observations
        ),
        encoding="utf-8",
    )
    checker = {
        "observations": len(observations),
        "checked": 0,
        "mixed": 0,
        "invalid": 0,
        "tolerance": 1e-6,
        "ok": False,
        "examples": [],
    }
    return rows, checker


def run_mixed_workload(
    *,
    base_url: str,
    api_key: str,
    collection: str,
    queries: np.ndarray,
    gt_ids: np.ndarray,
    operations: int,
    clients: int,
    k: int,
    run_id: str,
    history_dir: Path,
    workload_started: threading.Event,
    max_retries: int = 0,
    timeout: float = CLIENT_TIMEOUT_S,
    extra_filter: Mapping[str, Any] | None = None,
    strict_half: bool = False,
) -> list[dict[str, Any]]:
    """Run concurrent dataset searches and independent upserts for E1 crash experiments."""
    if clients < 2 or clients % 2:
        raise ValueError("E1 requires an even client count of at least 2")
    writer_count = reader_count = clients // 2
    rows: list[dict[str, Any]] = []

    def write_rows(worker_index: int) -> list[dict[str, Any]]:
        local_rows: list[dict[str, Any]] = []
        with DVSClient(
            base_url=base_url,
            api_key=api_key,
            timeout=timeout,
            max_retries=max_retries,
            history_path=str(history_dir / f"history-e1-writer{worker_index:02d}.jsonl"),
            client_id=f"{run_id}-e1-writer{worker_index:02d}",
        ) as client:
            for operation_index in range(worker_index, operations, writer_count):
                workload_started.set()
                local_rows.append(
                    _upsert(
                        client,
                        operation_index,
                        f"{run_id}-write-{operation_index:08d}",
                        operation_index + 1,
                        collection=collection,
                        queries=queries,
                        run_id=run_id,
                    )
                )
        return local_rows

    futures = []
    with ThreadPoolExecutor(max_workers=clients) as pool:
        for worker_index in range(reader_count):
            indices = list(range(worker_index, len(queries), reader_count))
            if indices:
                futures.append(
                    pool.submit(
                        _search_rows,
                        worker_index,
                        indices,
                        base_url=base_url,
                        api_key=api_key,
                        collection=collection,
                        queries=queries,
                        gt_ids=gt_ids,
                        k=k,
                        run_id=run_id,
                        history_path=history_dir / f"history-e1-search{worker_index:02d}.jsonl",
                        workload_started=workload_started,
                        max_retries=max_retries,
                        timeout=timeout,
                        extra_filter=extra_filter,
                        strict_half=strict_half,
                    )
                )
        for worker_index in range(writer_count):
            futures.append(pool.submit(write_rows, worker_index))
        for future in as_completed(futures):
            rows.extend(future.result())
    return rows


def writes_for(searches: int, write_percent: int) -> int:
    """How many writes go with `searches` so that they are `write_percent` % of the operations."""
    return max(1, round(searches * write_percent / (100 - write_percent)))


def run_ratio_workload(
    *,
    base_url: str,
    api_key: str,
    collection: str,
    queries: np.ndarray,
    gt_ids: np.ndarray,
    clients: int,
    k: int,
    run_id: str,
    history_dir: Path,
    workload_started: threading.Event,
    write_percent: int,
    hot_ids: Sequence[str] | None = None,
    max_retries: int = 0,
    timeout: float = CLIENT_TIMEOUT_S,
    extra_filter: Mapping[str, Any] | None = None,
    strict_half: bool = False,
) -> list[dict[str, Any]]:
    """One search per query and `write_percent` % of upserts, at every moment of the run (W2-W4).

    There is one sequence of operations, with the writes evenly spread, and each client takes the
    next one when it is free. So the ratio does not drift as with separate readers and writers,
    where one group ends first, and a client stuck on a frozen gateway holds back one operation and
    not its whole share.

    Each write has its own id, or one of `hot_ids`, drawn: those meet on the same id.
    """
    searches, writes = len(queries), writes_for(len(queries), write_percent)
    total = searches + writes
    draw = draw_shared_ids(len(hot_ids), writes) if hot_ids else []
    turns = itertools.count()  # next() is atomic: no two clients get the same operation

    def worker(client_index: int) -> list[dict[str, Any]]:
        local_rows: list[dict[str, Any]] = []
        with DVSClient(
            base_url=base_url,
            api_key=api_key,
            timeout=timeout,
            max_retries=max_retries,
            history_path=str(history_dir / f"history-mix-{client_index:02d}.jsonl"),
            client_id=f"{run_id}-mix-{client_index:02d}",
        ) as client:
            while (index := next(turns)) < total:
                workload_started.set()
                write = index * writes // total  # the writes before this operation
                if (index + 1) * writes // total > write:
                    item_id = hot_ids[draw[write]] if hot_ids else f"{run_id}-write-{write:08d}"
                    row = _upsert(
                        client,
                        index,
                        item_id,
                        write + 1,
                        collection=collection,
                        queries=queries,
                        run_id=run_id,
                    )
                else:
                    row = _search(
                        client,
                        index,
                        index - write,
                        collection=collection,
                        queries=queries,
                        gt_ids=gt_ids,
                        k=k,
                        run_id=run_id,
                        extra_filter=extra_filter,
                        strict=strict_half and (index - write) % 2 == 1,
                    )
                local_rows.append(row)
        return local_rows

    with ThreadPoolExecutor(max_workers=clients) as pool:
        futures = [pool.submit(worker, index) for index in range(clients)]
        return [row for future in as_completed(futures) for row in future.result()]


def read_back_ids(
    run_id: str, shard: int, num_shards: int, collection: str, delays_ms: Sequence[int]
) -> dict[int, str]:
    """Delay (ms) -> the id of `shard` that is always read back after that delay."""
    ids = ids_in_shard(f"{run_id}-back", shard, num_shards, collection, len(delays_ms))
    return dict(zip(delays_ms, ids, strict=True))


def _get(
    client: DVSClient, operation_index: int, item_id: str, *, collection: str, consistency: str
) -> dict[str, Any]:
    t_inv = time.monotonic()
    status = "ok"
    try:
        client.get(collection, item_id, consistency=consistency)
    except ClientError as exc:
        status = _failure_status(exc)
    t_resp = time.monotonic()
    return {
        "operation_index": operation_index,
        "op": "get",
        "t_inv": t_inv,
        "t_resp": t_resp,
        "latency_ms": (t_resp - t_inv) * 1000.0,
        "status": status,
        "partial": False,
        "coverage": None,
        "recall": None,
    }


def run_read_back_workload(
    *,
    base_url: str,
    api_key: str,
    collection: str,
    queries: np.ndarray,
    reads: int,
    delays_ms: Sequence[int],
    clients: int,
    num_shards: int,
    run_id: str,
    history_dir: Path,
    workload_started: threading.Event,
    max_retries: int = 0,
    timeout: float = CLIENT_TIMEOUT_S,
) -> list[dict[str, Any]]:
    """Write an id and read it back `d` ms after the confirmation, `reads` times per consistency
    level and delay (F11): how long can a client not see its own write?

    What would change the measured window is kept out of it:
    - Client i has shard i for itself and one level. A follower learns that a write is confirmed
      with the next message of its leader, so another write in the shard, or a `strong` read (it
      asks the followers too), would close the window early.
    - A random pause before each write. Without it, rounds of the same length would keep step with
      the heartbeats and always meet them at the same moment.
    - The delays come shuffled, so that whatever changes during the run touches all of them.
    - Each client starts at a different gateway.
    """
    per_level, uneven = divmod(clients, len(READ_LEVELS))
    if uneven or not per_level or clients > num_shards:
        raise ValueError(
            f"reading back needs one client per level and shard: {len(READ_LEVELS)}, or a "
            f"multiple of it, up to the {num_shards} shards"
        )
    urls = base_url.split(",")

    def worker(shard: int) -> list[dict[str, Any]]:
        level = READ_LEVELS[shard % len(READ_LEVELS)]
        ids = read_back_ids(run_id, shard, num_shards, collection, delays_ms)
        mine = len(range(shard // len(READ_LEVELS), reads, per_level))
        random = np.random.default_rng([SHARED_IDS_SEED, shard])
        order = random.permutation(np.repeat(np.asarray(delays_ms), mine))
        first = shard % len(urls)
        rows: list[dict[str, Any]] = []
        with DVSClient(
            base_url=",".join(urls[first:] + urls[:first]),
            api_key=api_key,
            timeout=timeout,
            max_retries=max_retries,
            history_path=str(history_dir / f"history-back-{shard:02d}.jsonl"),
            client_id=f"{run_id}-back-{shard:02d}-{level}",
        ) as client:

            def write(item_id: str) -> bool:
                rows.append(
                    _upsert(
                        client,
                        len(rows),
                        item_id,
                        len(rows) + 1,
                        collection=collection,
                        queries=queries,
                        run_id=run_id,
                    )
                )
                return bool(rows[-1]["status"] == "ok")

            workload_started.set()
            for item_id in ids.values():  # so that a late replica has an older version to show
                write(item_id)
            time.sleep(SETTLE_S)
            for delay in order:
                item_id = ids[int(delay)]
                time.sleep(random.uniform(0.0, PAUSE_S))
                if not write(item_id):
                    continue  # nothing was confirmed: there is nothing to see
                time.sleep(int(delay) / 1000.0)
                rows.append(
                    _get(client, len(rows), item_id, collection=collection, consistency=level)
                )
        return rows

    with ThreadPoolExecutor(max_workers=clients) as pool:
        futures = [pool.submit(worker, shard) for shard in range(clients)]
        return [row for future in as_completed(futures) for row in future.result()]


def run_duplicate_workload(
    *,
    base_url: str,
    api_key: str,
    collection: str,
    queries: np.ndarray,
    writes: int,
    resend_after_ms: int,
    clients: int,
    run_id: str,
    history_dir: Path,
    workload_started: threading.Event,
    hot_ids: Sequence[str] | None = None,
    max_retries: int = 0,
    timeout: float = CLIENT_TIMEOUT_S,
) -> list[dict[str, Any]]:
    """Deliver every write twice, with the same `request_id`, through two gateways (F9).

    With `resend_after_ms` = 0 both copies leave at the same time, and a writer does not start the
    next write until both are answered: the second copy meets the first one still in flight. With
    more, the second copy leaves that long after the first one, whatever became of it, while the
    writer goes on: by then another leader may be in charge, or the id may hold a newer version.

    Each of the `clients` writers is two SDK clients, `-a` and `-b`. Both take the gateways in turn
    and `-b` starts one further, so that the copies of a write go through different gateways while
    no gateway fails.

    Each write has its own id, or one of `hot_ids`, drawn.
    """
    urls = base_url.split(",")
    if len(urls) < 2:
        raise ValueError("sending a write through two gateways needs at least two")
    draw = draw_shared_ids(len(hot_ids), writes) if hot_ids else []
    turns = itertools.count()  # next() is atomic: no two writers get the same write
    together = resend_after_ms == 0

    def deliver(
        writer: int, copy: int, sent: SimpleQueue[tuple[int, float] | None], both: threading.Barrier
    ) -> list[dict[str, Any]]:
        first = (writer + copy) % len(urls)
        name = f"{writer:02d}-{'ab'[copy]}"
        rows: list[dict[str, Any]] = []

        def upsert(write: int) -> None:
            if together:
                both.wait()
            rows.append(
                _upsert(
                    client,
                    2 * write + copy,
                    hot_ids[draw[write]] if hot_ids else f"{run_id}-write-{write:08d}",
                    write + 1,
                    collection=collection,
                    queries=queries,
                    run_id=run_id,
                    request_id=f"{run_id}-twice-{write:08d}",
                )
            )

        with DVSClient(
            base_url=",".join(urls[first:] + urls[:first]),
            api_key=api_key,
            timeout=timeout,
            max_retries=max_retries,
            history_path=str(history_dir / f"history-copy-{name}.jsonl"),
            client_id=f"{run_id}-copy-{name}",
        ) as client:
            try:
                if copy == 0:
                    while (write := next(turns)) < writes:
                        workload_started.set()
                        sent.put((write, time.monotonic()))
                        upsert(write)
                else:
                    while (item := sent.get()) is not None:
                        write, sent_at = item
                        wait = sent_at + resend_after_ms / 1000.0 - time.monotonic()
                        time.sleep(max(0.0, wait))
                        upsert(write)
            except BaseException:  # the other copy must not wait for this one
                both.abort()
                raise
            finally:
                sent.put(None)
        return rows

    with ThreadPoolExecutor(max_workers=2 * clients) as pool:
        futures = []
        for writer in range(clients):
            sent: SimpleQueue[tuple[int, float] | None] = SimpleQueue()
            both = threading.Barrier(2)
            futures += [pool.submit(deliver, writer, copy, sent, both) for copy in (0, 1)]
        return [row for future in as_completed(futures) for row in future.result()]
