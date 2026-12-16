"""RJ-08: a real end-to-end trace of one upsert and one read-your-writes search with a filter.

Run against the native Compose started with ``DVS_LOG_LEVEL=DEBUG`` (so every replica logs the
reads it serves, agreement A8 ``read.served``); ``experiments/rj08_trace.sh`` does both.

1. Seeds a few vectors (``--seed-n``), so the filtered search has matches in several shards.
2. Repeats ``--pairs`` times: ``upsert`` of ``trace-<i>`` (metadata ``lang=es``, ``price``), then at
   once a ``read_your_writes`` search with the returned token and the filter
   ``{"lang": "es", "price": {"$lte": 100}}``. Right after a commit the followers have not learnt
   it yet (they hear the new commit index with the next AppendEntries), so a follower picked for
   the token's shard answers ``stale`` and the gateway redirects to the leader: the trace shows
   that decision when it happens.
3. Picks the first pair whose search was redirected (else the first pair) and extracts from every
   JSONL log of the run the lines with its ``request_id`` or ``query_id``, ordered by ``mono``
   (one monotonic clock: every container shares the host kernel). Writes ``trace.jsonl``,
   ``trace.md`` and ``responses.json`` in ``--out``.

Usage: ``python -m experiments.rj08_trace --run runs/<run> --out experiments/results/f2/<run>``.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from pathlib import Path
from typing import Any

from dvs.client import DVSClient
from dvs.core.hashing import shard_for

FILTER: dict[str, Any] = {"lang": "es", "price": {"$lte": 100}}
# fields shown in trace.md, in this order, when present
SHOWN = (
    "shard",
    "replica_id",
    "replica",
    "role",
    "term",
    "seq",
    "consistency",
    "min_seq",
    "applied_seq",
    "status",
    "hits",
    "filtered",
    "kind",
    "primary",
    "partial",
    "coverage",
    "hedges",
    "redirects",
    "shards",
    "latency_ms",
)


def vector(rng: random.Random, dim: int) -> list[float]:
    return [round(rng.uniform(-1, 1), 4) for _ in range(dim)]


def run_operations(args: argparse.Namespace) -> list[dict[str, Any]]:
    rng = random.Random(args.seed)
    pairs: list[dict[str, Any]] = []
    with DVSClient(
        args.base_url,
        args.api_key,
        timeout=5.0,
        history_path=str(args.run / "client" / "history-trace.jsonl"),
        client_id=f"{args.run.name}-trace",
    ) as client:
        for i in range(args.seed_n):  # background data in every shard
            meta = {"lang": rng.choice(["es", "en"]), "price": rng.randint(1, 200)}
            client.upsert(args.collection, f"seed-{i:03d}", vector(rng, args.dim), meta)
        time.sleep(0.5)
        for i in range(args.pairs):
            vid = f"trace-{i}"
            vec = vector(rng, args.dim)
            write = client.upsert(args.collection, vid, vec, {"lang": "es", "price": 40 + i})
            search = client.search(
                args.collection,
                vec,
                k=5,
                filter=FILTER,
                consistency="read_your_writes",
                tokens=[write["token"]],
            )
            history = (args.run / "client" / "history-trace.jsonl").read_text().splitlines()
            rid = json.loads(history[-2])["request_id"]  # the upsert's record
            pairs.append({"id": vid, "request_id": rid, "write": write, "search": search})
            time.sleep(0.3)
    return pairs


def load_logs(run: Path) -> list[dict[str, Any]]:
    lines: list[dict[str, Any]] = []
    for path in sorted((run / "logs").glob("*.jsonl")):
        for raw in path.read_text(encoding="utf-8").splitlines():
            if raw.strip():
                lines.append(json.loads(raw))
    return lines


def pick(pairs: list[dict[str, Any]], logs: list[dict[str, Any]]) -> dict[str, Any]:
    redirected = {
        d["query_id"]
        for d in logs
        if d.get("event") == "search.done" and (d.get("redirects") or 0) > 0
    }
    for p in pairs:
        if p["search"]["query_id"] in redirected:
            return p
    return pairs[0]


def select(pair: dict[str, Any], logs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rid, qid = pair["request_id"], pair["search"]["query_id"]
    chosen = [d for d in logs if d.get("request_id") == rid or d.get("query_id") == qid]
    return sorted(chosen, key=lambda d: d["mono"])


def short(value: Any) -> str:
    if isinstance(value, dict):
        return "{" + ", ".join(f"{k}: {short(v)}" for k, v in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ", ".join(short(v) for v in value) + "]"
    if isinstance(value, float):
        return f"{value:.3g}"
    return str(value)


def to_markdown(pair: dict[str, Any], trace: list[dict[str, Any]], num_shards: int) -> str:
    rid, qid = pair["request_id"], pair["search"]["query_id"]
    token = pair["write"]["token"]
    computed = shard_for("demo", pair["id"], num_shards)
    s = pair["search"]
    quality = f"`partial = {s['partial']}`, `coverage = {s['coverage']}`"
    quality += f", `missing_shards = {s['missing_shards']}`"
    t0 = trace[0]["mono"] if trace else 0.0
    rows = []
    for d in trace:
        fields = "; ".join(f"{k}={short(d[k])}" for k in SHOWN if d.get(k) is not None)
        dt = 1000 * (d["mono"] - t0)
        rows.append(f"| {dt:8.1f} | {d.get('component')} | `{d.get('event')}` | {fields} |")
    shards = pair["search"].get("shards", {})
    per_shard = "\n".join(
        f"| {s} | {v.get('replica')} | {v.get('status')} | {v.get('applied_seq')} |"
        for s, v in sorted(shards.items(), key=lambda kv: int(kv[0]))
    )
    results = "\n".join(
        f"| {r['id']} | {r['distance']:.4f} | {short(r.get('metadata'))} |"
        for r in pair["search"]["results"]
    )
    return f"""# Traza real de RJ-08: upsert + búsqueda `read_your_writes` con filtro

- Escritura: `upsert` de `{pair["id"]}` con `request_id = {rid}` → token
  `{{shard: {token["shard"]}, seq: {token["seq"]}}}` (shard calculado: {computed}).
- Búsqueda: `query_id = {qid}`, `consistency = read_your_writes`, `tokens = [{short(token)}]`,
  filtro `{short(FILTER)}`, k = 5.
- Líneas: todas las de los logs JSON de la ejecución con ese `request_id` o ese `query_id`,
  ordenadas por `mono` (Δt en ms desde la primera).

| Δt (ms) | Proceso | Evento | Campos |
|---:|---|---|---|
{chr(10).join(rows)}

## Respuesta HTTP de la búsqueda

{quality}.

| Shard | Réplica | Estado | `applied_seq` |
|---|---|---|---|
{per_shard}

| id | distancia | metadatos |
|---|---|---|
{results}
"""


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--run", type=Path, required=True, help="runs/<run> (its logs/ are read)")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--base-url", default="http://127.0.0.1:8081")
    p.add_argument("--api-key", default="dev-key-rw")
    p.add_argument("--collection", default="demo")
    p.add_argument("--dim", type=int, default=128)
    p.add_argument("--num-shards", type=int, default=8)
    p.add_argument("--seed-n", type=int, default=40)
    p.add_argument("--pairs", type=int, default=5)
    p.add_argument("--seed", type=int, default=8)
    args = p.parse_args(argv)

    pairs = run_operations(args)
    time.sleep(1.0)  # every process has written its lines
    logs = load_logs(args.run)
    pair = pick(pairs, logs)
    trace = select(pair, logs)
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "trace.jsonl").write_text("".join(json.dumps(d) + "\n" for d in trace))
    (args.out / "trace.md").write_text(to_markdown(pair, trace, args.num_shards))
    (args.out / "responses.json").write_text(json.dumps(pairs, indent=2) + "\n")
    events = [d.get("event") for d in trace]
    print(json.dumps({"pair": pair["id"], "lines": len(trace), "events": events}))
    return 0 if trace else 1


if __name__ == "__main__":
    sys.exit(main())
