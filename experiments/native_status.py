"""Read the native cluster's `/v1/admin/status` (agreement A7) for the RJ fault scripts.

Subcommands (all print JSON or a single value; exit 0 on success, 1 on a failed check):

- ``fetch OUT``: save the status of the first gateway that answers;
- ``summary FILE``: replicas ready, leader per shard, leaders per node; ``--require-ready`` fails
  unless every replica is ready and every shard has one leader;
- ``leader-node FILE``: the node that leads the most shards (ties: the lowest node id);
- ``wait-restart NODE --old FILE``: until NODE answers with a new incarnation and all its replicas
  are ready (a restarted storage process, REQ-7.4); prints how long it took;
- ``caught-up NODE``: until, in every shard, NODE's replica applied the leader's commit
  (``applied_seq >= commit_seq`` of the leader seen in the same status).

Every wait has a timeout (``--timeout``, seconds). Gateways: ``--base-url`` (comma list, default
DVS_BASE_URL or 127.0.0.1:8081..8085) and ``--api-key`` (default ``dev-admin``).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path
from typing import Any

DEFAULT_URLS = ",".join(f"http://127.0.0.1:808{i}" for i in range(1, 6))
Status = dict[str, Any]
Replica = dict[str, Any]


def node_of(r: Replica) -> str:
    """A replica's node. An unreachable one is only `{replica_id, shard, error}` (A7)."""
    return str(r.get("node_id") or r["replica_id"].split("/", 1)[1])


def is_leader(r: Replica) -> bool:
    return r.get("role") == "leader"


def fetch(urls: list[str], api_key: str, timeout_s: float = 2.0) -> Status:
    """The status from the first gateway that answers (a dead gateway is skipped)."""
    last: Exception | None = None
    for url in urls:
        req = urllib.request.Request(
            url.rstrip("/") + "/v1/admin/status", headers={"Authorization": f"Bearer {api_key}"}
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                data: Status = json.load(resp)
                data["_gateway"] = url
                return data
        except (urllib.error.URLError, OSError, ValueError) as e:
            last = e
    raise RuntimeError(f"no gateway answered /v1/admin/status: {last}")


def summary(status: Status) -> dict[str, Any]:
    replicas = status["replicas"]
    leaders = {r["shard"]: node_of(r) for r in replicas if is_leader(r)}
    shards = sorted({r["shard"] for r in replicas})
    return {
        "replicas": len(replicas),
        "ready": sum(1 for r in replicas if r.get("ready")),
        "unreachable": sorted(r["replica_id"] for r in replicas if "error" in r),
        "shards": len(shards),
        "leader_of_shard": {str(s): leaders.get(s) for s in shards},
        "leaders_per_node": dict(sorted(Counter(leaders.values()).items())),
        "terms": sorted({r["term"] for r in replicas if "term" in r}),
    }


def leader_node(status: Status) -> str:
    counts = Counter(node_of(r) for r in status["replicas"] if is_leader(r))
    if not counts:
        raise RuntimeError("no shard has a leader")
    return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]


def node_replicas(status: Status, node: str) -> list[dict[str, Any]]:
    return [r for r in status["replicas"] if node_of(r) == node]


def restarted(status: Status, node: str, old_incarnation: str) -> bool:
    mine = node_replicas(status, node)
    return bool(mine) and all(
        r.get("ready") and r.get("incarnation") not in (None, "", old_incarnation) for r in mine
    )


def caught_up(status: Status, node: str) -> bool:
    by_shard: dict[int, dict[str, Any]] = {}
    for r in status["replicas"]:
        if is_leader(r):
            by_shard[r["shard"]] = r
    mine = node_replicas(status, node)
    if not mine or len(by_shard) != len({r["shard"] for r in status["replicas"]}):
        return False
    return all(
        r.get("ready") and r["applied_seq"] >= by_shard[r["shard"]]["commit_seq"] for r in mine
    )


def _incarnation(status: Status, node: str) -> str:
    for n in status.get("nodes", []):
        if n["node_id"] == node:
            return str(n.get("incarnation") or "")
    mine = node_replicas(status, node)
    return str(mine[0].get("incarnation") or "") if mine else ""


def _wait(check: Any, args: argparse.Namespace) -> int:
    urls = args.base_url.split(",")
    start = time.monotonic()
    while True:
        try:
            if check(fetch(urls, args.api_key)):
                print(json.dumps({"ok": True, "waited_s": round(time.monotonic() - start, 2)}))
                return 0
        except RuntimeError:
            pass
        if time.monotonic() - start > args.timeout:
            print(json.dumps({"ok": False, "waited_s": round(time.monotonic() - start, 2)}))
            return 1
        time.sleep(0.25)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--base-url", default=os.environ.get("DVS_BASE_URL") or DEFAULT_URLS)
    p.add_argument("--api-key", default="dev-admin")
    p.add_argument("--timeout", type=float, default=60.0)
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fetch")
    f.add_argument("out", type=Path)
    s = sub.add_parser("summary")
    s.add_argument("file", type=Path)
    s.add_argument("--require-ready", action="store_true")
    ln = sub.add_parser("leader-node")
    ln.add_argument("file", type=Path)
    w = sub.add_parser("wait-restart")
    w.add_argument("node")
    w.add_argument("--old", type=Path, required=True, help="a status taken before the crash")
    c = sub.add_parser("caught-up")
    c.add_argument("node")
    args = p.parse_args(argv)

    if args.cmd == "fetch":
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(fetch(args.base_url.split(","), args.api_key), indent=2))
        return 0
    if args.cmd == "summary":
        result = summary(json.loads(args.file.read_text()))
        print(json.dumps(result, indent=2))
        if args.require_ready:
            complete = all(v is not None for v in result["leader_of_shard"].values())
            return 0 if result["ready"] == result["replicas"] and complete else 1
        return 0
    if args.cmd == "leader-node":
        print(leader_node(json.loads(args.file.read_text())))
        return 0
    if args.cmd == "wait-restart":
        old = _incarnation(json.loads(args.old.read_text()), args.node)
        return _wait(lambda st: restarted(st, args.node, old), args)
    if args.cmd == "caught-up":
        return _wait(lambda st: caught_up(st, args.node), args)
    return 2


if __name__ == "__main__":
    sys.exit(main())
