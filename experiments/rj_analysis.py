"""Evidence of RJ-05 (pairs of failures), RJ-06 (recovery), RJ-07 (2|3 partition) and RJ-14 (reads
during a fault) from runs of `experiments.runner_native` (run.json, faults.jsonl, SDK histories,
storage logs, status files).

    python -m experiments.rj_analysis pairs runs/<run> [runs/<run> ...]   # one row per run
    python -m experiments.rj_analysis recovery runs/<run>
    python -m experiments.rj_analysis partition runs/<run>
    python -m experiments.rj_analysis gateways runs/<run>   # searches by gateway (RJ-12, G8)
    python -m experiments.rj_analysis reads runs/<run>      # with --probe-reads (RJ-14, G5-G7)

Every command prints JSON and, with `--markdown FILE`, also writes a Markdown summary. Times are
monotonic seconds from the moment every fault was in place (`fault_applied` of the journal), the
same clock as the client histories and the server logs (one host).
"""

from __future__ import annotations

import argparse
import json
import statistics
from collections import Counter
from pathlib import Path
from typing import Any

from dvs.core.hashing import shard_for

WRITE_OPS = {"upsert", "insert", "update", "delete"}
HEALING_S = 1.0  # the heal removes the rules container by container before it is journaled
G8_BOUND_MS = 400.0  # a search answers within its deadline (300 ms by default) + 100 ms (G8)


# ───────────────────────────── loading ─────────────────────────────


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    return [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x.strip()]


class Run:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.run = json.loads((path / "run.json").read_text(encoding="utf-8"))
        self.journal = load_jsonl(path / "faults.jsonl") if (path / "faults.jsonl").exists() else []
        applied = [e["mono"] for e in self.journal if e["event"] == "fault_applied"]
        recovered = [e["mono"] for e in self.journal if e["event"] == "fault_recovered"]
        self.t0 = max(applied) if applied else None  # every fault in place
        self.t1 = min(recovered) if recovered else None  # the first recovery action
        self.histories = [
            r for f in sorted((path / "client").glob("history-*.jsonl")) for r in load_jsonl(f)
        ]
        self.events = [
            e for f in sorted((path / "logs").glob("storage-*.jsonl")) for e in load_jsonl(f)
        ]
        self.events.sort(key=lambda e: e["mono"])

    def status(self, name: str) -> dict[str, Any]:
        path = self.path / f"status_{name}.json"
        if not path.exists():
            return {}
        data = json.loads(path.read_text(encoding="utf-8"))
        return data.get("body", data) or {}

    def during(self, record: dict[str, Any]) -> bool:
        return (
            self.t0 is not None
            and self.t1 is not None
            and self.t0 <= record["t_inv_mono"] < self.t1
        )

    def rel(self, mono: float) -> float:
        return round(mono - (self.t0 or 0.0), 3)


def _node_of(replica: dict[str, Any]) -> str:
    return str(replica.get("node_id") or replica["replica_id"].split("/", 1)[1])


def storage_hit(run: Run) -> set[str]:
    """Nodes whose storage process the faults stopped (killed or paused node or storage)."""
    nodes: set[str] = set()
    for f in run.journal:
        if f["event"] != "fault_applied":
            continue
        kind, target = f["kind"], str(f["target"])
        if kind in ("node-kill", "node-pause"):
            nodes.add(target)
        elif kind in ("proc-kill", "proc-pause") and target.endswith("/storage"):
            nodes.add(target.partition("/")[0])
    return nodes


def gateways_hit(run: Run) -> set[str]:
    nodes: set[str] = set()
    for f in run.journal:
        if f["event"] != "fault_applied":
            continue
        kind, target = f["kind"], str(f["target"])
        if kind in ("node-kill", "node-pause"):
            nodes.add(target)
        elif kind in ("proc-kill", "proc-pause") and target.endswith("/gateway"):
            nodes.add(target.partition("/")[0])
    return nodes


def search_stats(records: list[dict[str, Any]]) -> dict[str, Any]:
    searches = [r for r in records if r["op"] == "search"]
    ok = [r for r in searches if r["outcome"] == "ok"]
    cov = [float((r.get("result_summary") or {}).get("coverage") or 0.0) for r in ok]
    return {
        "searches": len(searches),
        "answered": len(ok),
        "complete": sum(1 for c in cov if c >= 1.0),
        "partial": sum(1 for c in cov if c < 1.0),
        "min_coverage": min(cov) if cov else None,
        "mean_coverage": round(statistics.fmean(cov), 4) if cov else None,
        "errors": dict(
            Counter(str(r.get("http_status")) for r in searches if r["outcome"] != "ok")
        ),
    }


def write_stats(records: list[dict[str, Any]]) -> dict[str, Any]:
    writes = [r for r in records if r["op"] in WRITE_OPS]
    return {
        "writes": len(writes),
        "confirmed": sum(1 for r in writes if r["outcome"] == "ok"),
        "not_confirmed": dict(
            Counter(
                f"{r['outcome']}/{r.get('http_status')}" for r in writes if r["outcome"] != "ok"
            )
        ),
    }


def event_counts(run: Run, names: tuple[str, ...], since: float | None = None) -> dict[str, int]:
    c = Counter(e["event"] for e in run.events if e.get("event") in names)
    if since is not None:
        c = Counter(
            e["event"] for e in run.events if e.get("event") in names and e["mono"] >= since
        )
    return {n: c[n] for n in names}


# ───────────────────────────── RJ-05: pairs ─────────────────────────────


def pairs(run: Run) -> dict[str, Any]:
    r = run.run
    leaders = {int(s): n for s, n in (r.get("leaders_at_fault") or {}).items()}
    hit = storage_hit(run)
    affected = sorted(s for s, n in leaders.items() if n in hit)
    per_shard = (r.get("failover") or {}).get("per_shard", {})

    def worst(shards: list[int]) -> float | None:
        values = [per_shard[f"s{s}"]["failover_s"] for s in shards if f"s{s}" in per_shard]
        values = [v for v in values if v is not None]
        return max(values) if values else None

    window = [h for h in run.histories if run.during(h)]
    check = r.get("history_check") or {}
    return {
        "run": run.path.name,
        "faults": r.get("faults_applied"),
        "storage_hit": sorted(hit),
        "gateways_hit": sorted(gateways_hit(run)),
        "leaderless_shards": affected,
        "failover_s_leaderless": worst(affected),
        "failover_s_others": worst(sorted(set(leaders) - set(affected))),
        "searches_during": search_stats(window),
        "writes_during": write_stats(window),
        "checker_ok": check.get("ok"),
        "violations": check.get("total_violations"),
        "confirmed_writes": (check.get("writes") or {}).get("ok"),
        "lost": (r.get("durability_check") or {}).get("lost"),
        "final_reads": r.get("final_reads"),
        "ready_s_after_recovery": (r.get("ready_after_recovery") or {}).get("seconds"),
        "elections": event_counts(run, ("raft.election_started",))["raft.election_started"],
        "status": r.get("status"),
    }


def pairs_markdown(rows: list[dict[str, Any]], labels: dict[str, str]) -> str:
    lines = [
        "| Clase | Ejecución | Fallos | Shards sin líder | Failover (s): sin líder / resto | "
        "Búsquedas en la ventana: completas / parciales (cobertura mín.) | "
        "Escrituras en la ventana: confirmadas / no | Checker | Perdidas | "
        "Listo tras recuperar (s) |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        s, w = row["searches_during"], row["writes_during"]
        lines.append(
            f"| {labels.get(row['run'], '')} | `{row['run']}` | {', '.join(row['faults'] or [])} | "
            f"{len(row['leaderless_shards'])} | {row['failover_s_leaderless']} / "
            f"{row['failover_s_others']} | {s['complete']} / {s['partial']} "
            f"({s['min_coverage']}) | {w['confirmed']} / {sum(w['not_confirmed'].values())} | "
            f"{'0 violaciones' if row['checker_ok'] else row['violations']} | {row['lost']} | "
            f"{row['ready_s_after_recovery']} |"
        )
    return "\n".join(lines) + "\n"


# ───────────────────────────── RJ-06: recovery ─────────────────────────────


def recovery(run: Run) -> dict[str, Any]:
    hit = storage_hit(run)
    restarts = [
        e
        for e in run.events
        if e.get("event") == "storage.started"
        and e.get("node_id") in hit
        and run.t0 is not None
        and e["mono"] > run.t0
    ]
    out: dict[str, Any] = {"run": run.path.name, "storage_hit": sorted(hit), "nodes": {}}
    for start in restarts:
        inc = start["incarnation"]
        ready = [
            e
            for e in run.events
            if e.get("event") == "replica.ready" and e.get("incarnation") == inc
        ]
        not_ready = [
            e
            for e in run.events
            if e.get("event") == "replica.not_ready" and e.get("incarnation") == inc
        ]
        out["nodes"][start["node_id"]] = {
            "restarted_at_s": run.rel(start["mono"]),
            "recovered_entries": start.get("recovered_entries"),
            "log_read_ms": start.get("recovery_ms"),
            "torn_tail_bytes": sum(int(e.get("torn_tail_bytes") or 0) for e in not_ready),
            "replicas_ready": len(ready),
            "ready_ms_max": max((e["recovery_ms"] for e in ready), default=None),
            "ready_ms_per_shard": {str(e["shard"]): e["recovery_ms"] for e in ready},
        }
    after = run.status("after")
    commit = {
        r["shard"]: r["commit_seq"] for r in after.get("replicas", []) if r.get("role") == "leader"
    }
    behind = [
        r["replica_id"]
        for r in after.get("replicas", [])
        if _node_of(r) in hit
        and (not r.get("ready") or r.get("applied_seq", 0) < commit.get(r["shard"], 0))
    ]
    out["caught_up_at_end"] = not behind
    out["behind_at_end"] = behind
    out["runner_ready_s"] = (run.run.get("ready_after_recovery") or {}).get("seconds")
    out["checker_ok"] = (run.run.get("history_check") or {}).get("ok")
    out["lost"] = (run.run.get("durability_check") or {}).get("lost")
    out["vectors"] = run.run.get("vectors")
    return out


# ───────────────────────────── RJ-07: partition ─────────────────────────────


def partition(run: Run) -> dict[str, Any]:
    fault = next(
        f for f in run.journal if f["event"] == "fault_applied" and f["kind"] == "partition"
    )
    groups = [g.split(",") for g in str(fault["target"]).split("|")]
    majority = max(groups, key=len)
    minority = sorted(n for g in groups if g is not majority for n in g)
    t0, t1 = run.t0 or 0.0, run.t1 or 0.0
    leaders = {int(s): n for s, n in (run.run.get("leaders_at_fault") or {}).items()}
    isolated_leaders = sorted(s for s, n in leaders.items() if n in minority)

    def ev(
        name: str, nodes: list[str] | None = None, lo: float = t0, hi: float = 1e18
    ) -> list[dict[str, Any]]:
        return [
            e
            for e in run.events
            if e.get("event") == name
            and lo <= e["mono"] < hi
            and (nodes is None or e.get("node_id") in nodes)
        ]

    step_downs = ev("raft.stepped_down", minority, t0, t1)
    minority_gws = {f"http://127.0.0.1:808{n[1:]}" for n in minority}
    through_minority = [
        h for h in run.histories if run.during(h) and h.get("gateway") in minority_gws
    ]
    late = [h for h in through_minority if h["t_inv_mono"] >= t0 + 2.0]  # after the step-downs
    minority_probe = [
        h for h in run.histories if "-minority-" in str(h.get("client_id")) and run.during(h)
    ]
    strong = [h for h in minority_probe if h["op"] == "get" and h.get("consistency") == "strong"]
    eventual = [
        h for h in minority_probe if h["op"] == "get" and h.get("consistency") == "eventual"
    ]
    check = run.run.get("history_check") or {}
    return {
        "run": run.path.name,
        "partition": fault["target"],
        "held_s": round(t1 - t0, 2),
        "minority": minority,
        "leaders_isolated": isolated_leaders,
        # REQ-7.6: the minority commits nothing
        "minority_commits_after_2s": len(ev("write.committed", minority, t0 + 2.0, t1)),
        "writes_through_minority_after_2s": write_stats(late),
        # a write sent during the partition may be answered after the heal, and `fault_recovered`
        # is journaled once the rules of EVERY container are gone (one `docker exec` each, about
        # a second): only answers a second before it say what the cut-off side could confirm
        "confirmed_by_minority_before_heal": sum(
            1
            for h in late
            if h["op"] in WRITE_OPS and h["outcome"] == "ok" and h["t_resp_mono"] < t1 - HEALING_S
        ),
        # C3-2: the isolated leaders step down by themselves
        "step_downs_check_quorum": [
            {"shard": e["shard"], "node": e["node_id"], "at_s": run.rel(e["mono"])}
            for e in step_downs
            if e.get("reason") == "check_quorum"
        ],
        "majority_new_leaders": [
            {
                "shard": e["shard"],
                "node": e["node_id"],
                "term": e.get("term"),
                "at_s": run.rel(e["mono"]),
            }
            for e in ev("raft.leader_elected", majority, t0, t1)
        ],
        # C3-1: the minority never raises its term while cut off (pre-vote only)
        "minority_pre_votes": len(ev("raft.pre_vote_started", minority, t0, t1)),
        "minority_elections": len(ev("raft.election_started", minority, t0, t1)),
        # C4-2: the minority keeps serving eventual
        "searches_through_minority_after_2s": search_stats(late),
        "probe_strong_gets": dict(
            Counter(f"{h['outcome']}/{h.get('http_status')}" for h in strong)
        ),
        "probe_eventual_gets": dict(
            Counter(f"{h['outcome']}/{h.get('http_status')}" for h in eventual)
        ),
        # heal: reconciliation and no disruption
        "truncated_after_heal": [
            {
                "shard": e["shard"],
                "node": e["node_id"],
                "from_index": e.get("from_index"),
                "at_s": run.rel(e["mono"]),
            }
            for e in ev("raft.truncated", None, t1)
        ],
        "elections_after_heal": len(ev("raft.election_started", None, t1)),
        "pre_votes_after_heal": len(ev("raft.pre_vote_started", None, t1)),
        "checker_ok": check.get("ok"),
        "violations": check.get("total_violations"),
        "lost": (run.run.get("durability_check") or {}).get("lost"),
        "failover_s_max": (run.run.get("failover") or {}).get("max_failover_s"),
    }


# ───────────────────────────── RJ-12: searches by gateway ─────────────────────────────


def _gateway_node(url: str | None) -> str:
    """http://127.0.0.1:808N -> nN (the published ports of agreement A1)."""
    port = str(url or "").rsplit(":", 1)[-1]
    return f"n{int(port) - 8080}" if port.isdigit() and 8081 <= int(port) <= 8085 else "?"


def _latency_stats(records: list[dict[str, Any]]) -> dict[str, Any]:
    lat = sorted(
        1000 * (r["t_resp_mono"] - r["t_inv_mono"]) for r in records if r.get("t_resp_mono")
    )
    p99 = lat[min(len(lat) - 1, int(0.99 * len(lat)))] if lat else None
    return {
        **search_stats(records),
        "over_g8_bound": sum(1 for x in lat if x > G8_BOUND_MS),
        "p50_ms": round(statistics.median(lat), 1) if lat else None,
        "p99_ms": round(p99, 1) if p99 is not None else None,
        "max_ms": round(lat[-1], 1) if lat else None,
    }


def gateways(run: Run) -> dict[str, Any]:
    """Searches through each gateway before the fault and while it held, and the hedges each
    gateway launched while it held (its log): where a slowdown lands and whether G8 holds."""
    t0, t1 = run.t0 or 0.0, run.t1 or 0.0
    searches = [h for h in run.histories if h["op"] == "search"]
    hedges: Counter[str] = Counter()
    for f in sorted((run.path / "logs").glob("gateway-*.jsonl")):
        node = f.stem.split("-")[1]
        hedges[node] += sum(
            1
            for e in load_jsonl(f)
            if e.get("event") == "search.hedge" and t0 <= e.get("mono", -1.0) < t1
        )
    by_gateway: dict[str, Any] = {}
    for node in sorted({_gateway_node(h.get("gateway")) for h in searches}):
        mine = [h for h in searches if _gateway_node(h.get("gateway")) == node]
        by_gateway[node] = {
            "before": _latency_stats([h for h in mine if h["t_inv_mono"] < t0]),
            "during": _latency_stats([h for h in mine if run.during(h)]),
            "hedges_during": hedges.get(node, 0),
        }
    applied = [f for f in run.journal if f["event"] == "fault_applied"]
    return {
        "run": run.path.name,
        "faults": [f.get("fault") for f in applied],
        "held_s": round(t1 - t0, 2),
        "over_g8_bound_during": sum(g["during"]["over_g8_bound"] for g in by_gateway.values()),
        "elections": event_counts(run, ("raft.election_started",), since=t0),
        "gateways": by_gateway,
    }


# ───────────────────────────── RJ-14: reads during the fault ─────────────────────────────

FROZEN_AFTER_S = 1.0  # by then a cut-off replica has applied all it will apply until the heal
TOKENS_MOVED_AFTER_S = 4.0  # by then every shard confirmed a write that the minority lacks


def reads(run: Run) -> dict[str, Any]:
    """The reads by id of `--probe-reads` against the predictions of RJ-14: when each leaderless
    shard serves `strong` again, whether `read_your_writes` was blocked until it had a new leader
    (no live replica had applied the token), and what the gateways cut off by a partition served.
    Same window as `reads_in_fault` in run.json.

    `last_gateway_knew_s` is when the last live gateway learnt the new leader; `strong_again_s` is
    what the reader saw, asking one gateway every ~0.2 s in turn. It can be earlier (through the
    first gateway that knew) or later (its turn was on gateways that could not serve it).
    `could_be_wrong` counts the answers that a stale replica would have got wrong: a write of the id
    had been confirmed during the fault, before the read started."""
    info = run.run.get("reads_in_fault") or {}
    t0 = run.t0 or 0.0
    end = t0 + float(info.get("window_s") or 0.0)
    cut_off = set(info.get("cut_off_nodes") or [])
    num_shards = int(info.get("num_shards") or 1)
    gets = [
        h
        for h in run.histories
        if h["op"] == "get" and t0 <= h["t_inv_mono"] and h["t_resp_mono"] <= end
    ]
    gets.sort(key=lambda h: h["t_resp_mono"])
    minority = [h for h in gets if _gateway_node(h.get("gateway")) in cut_off]
    majority = [h for h in gets if h.get("gateway") and h not in minority]

    def answered(records: list[dict[str, Any]], level: str) -> list[dict[str, Any]]:
        return [h for h in records if h["consistency"] == level and h["outcome"] == "ok"]

    confirmed: dict[str, dict[int, dict[str, Any]]] = {}  # id -> seq -> its confirmed write
    for h in run.histories:
        if h["op"] in WRITE_OPS and h["outcome"] == "ok" and h.get("id"):
            confirmed.setdefault(h["id"], {})[h["token"]["seq"]] = h

    def newer_write(h: dict[str, Any], since: float = t0, above: int = -1) -> int:
        """Writes of the id, after position `above`, started after `since` and confirmed before
        the read started."""
        return sum(
            1
            for seq, w in confirmed.get(h["id"], {}).items()
            if seq > above and w["t_inv_mono"] > since and w["t_resp_mono"] < h["t_inv_mono"]
        )

    lost = {int(s) for s in info.get("leaderless_shards") or []}
    gateway_events = [
        (f.stem.split("-")[1], e)
        for f in sorted((run.path / "logs").glob("gateway-*.jsonl"))
        for e in load_jsonl(f)
        if t0 <= e.get("mono", -1.0) <= end
    ]
    old_leader_until = {
        e["shard"]: e["mono"]
        for e in run.events
        if e["event"] == "raft.stepped_down" and e.get("node_id") in cut_off and e["mono"] >= t0
    }
    new_leader_from = {
        e["shard"]: e["mono"]
        for e in reversed(run.events)
        if e["event"] == "raft.leader_elected" and e["mono"] >= t0
    }

    leaderless: dict[str, Any] = {}
    for shard in info.get("leaderless_shards") or []:
        mine = [
            h for h in majority if shard_for(h["collection"], h["id"], num_shards) == int(shard)
        ]
        strong = answered(mine, "strong")
        again = strong[0]["t_resp_mono"] if strong else end
        elected = new_leader_from.get(int(shard), end)
        waiting = [
            h for h in mine if h["consistency"] == "read_your_writes" and h["t_resp_mono"] < elected
        ]
        knew = [
            e["mono"]
            for node, e in gateway_events
            if e.get("event") == "leader.changed" and e["shard"] == int(shard)
            if node not in cut_off and e.get("new")
        ]
        leaderless[f"s{shard}"] = {
            "last_gateway_knew_s": run.rel(max(knew)) if knew else None,
            "strong_again_s": run.rel(again) if strong else None,
            "leader_elected_s": run.rel(elected) if int(shard) in new_leader_from else None,
            "ryw_asked_before": len(waiting),
            "ryw_answered_before": len(answered(waiting, "read_your_writes")),
            "ryw_blocked": bool(waiting) and not answered(waiting, "read_your_writes"),
        }
    versions: dict[str, set[int]] = {}
    settled = [h for h in answered(minority, "eventual") if h["t_inv_mono"] >= t0 + FROZEN_AFTER_S]
    for h in settled:
        versions.setdefault(h["id"], set()).add(h["result_summary"]["seq"])
    behind = [newer_write(h, above=h["result_summary"]["seq"]) for h in settled]
    ryw_minority = answered(minority, "read_your_writes")
    strong_minority = [h for h in minority if h["consistency"] == "strong"]

    def shard_of(h: dict[str, Any]) -> int:
        return shard_for(h["collection"], h["id"], num_shards)

    searches = [h for h in run.histories if h["op"] == "search" and run.during(h)]
    check = run.run.get("history_check") or {}
    return {
        "run": run.path.name,
        "faults": run.run.get("faults_applied"),
        "commit": run.run.get("git_commit"),
        "checker_ok": check.get("ok"),
        "violations": check.get("violations"),
        "checker_reads": check.get("reads"),
        "lost": (run.run.get("durability_check") or {}).get("lost"),
        "reads_in_fault": info,
        "leaderless": leaderless,
        "ryw_blocked_shards": sum(1 for s in leaderless.values() if s["ryw_blocked"]),
        "could_be_wrong": {
            level: sum(
                1
                for h in answered(majority, level)
                if (not lost or shard_of(h) in lost) and newer_write(h)
            )
            for level in ("read_your_writes", "strong")
        },
        "stale_redirects_of_gets": sum(
            1
            for _, e in gateway_events
            if e.get("event") == "search.stale_redirect" and "query_id" not in e
        ),
        "minority": {
            "strong_asked": len(strong_minority),
            "strong_answered": len(answered(minority, "strong")),
            "strong_while_the_old_leader_led": sum(
                1
                for h in strong_minority
                if h["t_inv_mono"] < old_leader_until.get(shard_of(h), t0)
            ),
            "strong_an_answer_would_be_stale": sum(1 for h in strong_minority if newer_write(h)),
            "two_leaders_at_once_s_max": max(
                (
                    round(until - new_leader_from[s], 2)
                    for s, until in old_leader_until.items()
                    if s in new_leader_from
                ),
                default=None,
            ),
            "eventual_after_1s": len(settled),
            "eventual_after_1s_stale": sum(1 for n in behind if n),
            "eventual_confirmed_writes_missed_max": max(behind, default=None),
            "ryw_answered": len(ryw_minority),
            "ryw_last_answer_s": run.rel(ryw_minority[-1]["t_resp_mono"]) if ryw_minority else None,
            "ryw_answered_after_4s": sum(
                1 for h in ryw_minority if h["t_inv_mono"] >= t0 + TOKENS_MOVED_AFTER_S
            ),
            "ids_read_after_1s": len(versions),
            "ids_whose_version_changed_after_1s": sum(1 for v in versions.values() if len(v) > 1),
        }
        if cut_off
        else None,
        "searches_during": search_stats(searches),
        "searches_with_no_shard": sum(
            1
            for h in run.histories
            if h["op"] == "search" and (h.get("result_summary") or {}).get("coverage") == 0.0
        ),
        "searches_partial_whole_run": search_stats(run.histories)["partial"],
        "elections_after_fault": event_counts(run, ("raft.election_started",), since=t0)[
            "raft.election_started"
        ],
        "failover_s_max": (run.run.get("failover") or {}).get("max_failover_s"),
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("command", choices=("pairs", "recovery", "partition", "gateways", "reads"))
    p.add_argument("runs", nargs="+", type=Path)
    p.add_argument("--label", action="append", default=[], help="RUN=CLASS (pairs)")
    p.add_argument("--markdown", type=Path)
    p.add_argument("--json", type=Path)
    args = p.parse_args(argv)
    runs = [Run(r) for r in args.runs]
    if args.command == "pairs":
        result: Any = [pairs(r) for r in runs]
        labels = dict(x.split("=", 1) for x in args.label)
        if args.markdown:
            args.markdown.write_text(pairs_markdown(result, labels), encoding="utf-8")
    elif args.command == "recovery":
        result = [recovery(r) for r in runs]
    elif args.command == "gateways":
        result = [gateways(r) for r in runs]
    elif args.command == "reads":
        result = [reads(r) for r in runs]
    else:
        result = [partition(r) for r in runs]
    text = json.dumps(result, indent=2, ensure_ascii=False)
    if args.json:
        args.json.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
