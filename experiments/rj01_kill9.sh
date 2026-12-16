#!/usr/bin/env bash
# RJ-01: kill -9 of a storage process in the middle of SDK writes, against the native Compose with
# the real node. Claim: no confirmed write is lost (history checker, J-15) and the killed process
# comes back on its own (supervisor), recovers its log from /data and catches up (REQ-7.3, 7.4).
#
#   experiments/rj01_kill9.sh [RUN_ID]          (default f2-rj01-kill9)
#
# Steps: fresh volumes and `make up-native` (default storage = real) -> status -> 4 SDK writers
# over the 5 gateways for LOAD_S seconds -> at KILL_AT_S, kill -9 of the storage of the node that
# leads the most shards -> wait for its restart (new incarnation, 8 replicas ready) -> end of the
# load, final strong reads -> checker -> status after and catch-up check -> archive.
# Env: DVS_DOCKERFILE (default Dockerfile.offline), CLIENTS, LOAD_S, KILL_AT_S, IDS. Needs the
# docker group in this shell (or run it under `sg docker -c`).
set -euo pipefail

cd "$(dirname "$0")/.."
RUN_ID="${1:-f2-rj01-kill9}"
RUN="runs/$RUN_ID"
PY="${PY:-.venv/bin/python}"
CLIENTS="${CLIENTS:-4}"
LOAD_S="${LOAD_S:-60}"
KILL_AT_S="${KILL_AT_S:-15}"
IDS="${IDS:-100}"
export DVS_DOCKERFILE="${DVS_DOCKERFILE:-deploy/native/Dockerfile.offline}"
COMPOSE="docker compose -f deploy/native/docker-compose.yml"
URLS="$(printf 'http://127.0.0.1:808%d,' 1 2 3 4 5)"; URLS="${URLS%,}"
STATUS="$PY -m experiments.native_status --base-url $URLS"

now() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }
mono() { python3 -c 'import time; print(round(time.monotonic(), 6))'; }  # = the logs' `mono`
fault() { printf '{"ts":"%s","mono":%s,%s}\n' "$(now)" "$(mono)" "$1" >> "$RUN/faults.jsonl"; }

rm -rf "$RUN"; mkdir -p "$RUN/client"
cat > "$RUN/run.json" <<JSON
{"run_id": "$RUN_ID", "task": "RJ-01", "git_commit": "$(git rev-parse --short HEAD)$(git diff --quiet || echo '+dirty')",
 "started": "$(now)", "command": "experiments/rj01_kill9.sh $RUN_ID",
 "dockerfile": "$DVS_DOCKERFILE", "clients": $CLIENTS, "ids_per_client": $IDS,
 "load_s": $LOAD_S, "kill_at_s": $KILL_AT_S, "fault": "kill -9 of the storage process of the node leading the most shards"}
JSON
echo "== fresh cluster ($RUN_ID)"
make down-native DOWN_ARGS=-v >/dev/null 2>&1 || true
env -u DVS_STORAGE_IMPL DVS_RUN_ID="$RUN_ID" make up-native >/dev/null
$STATUS fetch "$RUN/status_before.json"
$STATUS summary "$RUN/status_before.json" --require-ready > "$RUN/summary_before.json"
VICTIM="$($STATUS leader-node "$RUN/status_before.json")"
LED="$(python3 -c "import json; print(json.load(open('$RUN/summary_before.json'))['leaders_per_node']['$VICTIM'])")"
echo "   victim: storage of $VICTIM (leads $LED of 8 shards)"

echo "== $CLIENTS writers for ${LOAD_S}s; kill -9 at ${KILL_AT_S}s"
$PY -m experiments.sdk_writers --base-url "$URLS" --out "$RUN/client" --run-id "$RUN_ID" \
    --clients "$CLIENTS" --ids "$IDS" --duration "$LOAD_S" > "$RUN/writers.json" &
WRITERS=$!
sleep "$KILL_AT_S"
OLD_PID="$($COMPOSE exec -T "$VICTIM" cat /run/dvs/storage.pid)"
fault "\"fault\":\"proc-kill\",\"phase\":\"sent\",\"target\":\"$VICTIM/storage\",\"pid\":$OLD_PID,\"signal\":\"KILL\""
$COMPOSE exec -T "$VICTIM" sh -c 'kill -9 "$(cat /run/dvs/storage.pid)"'
# `docker compose exec` takes ~0.1-0.5 s: the kill lands between "sent" and "done"
fault "\"fault\":\"proc-kill\",\"phase\":\"done\",\"target\":\"$VICTIM/storage\",\"pid\":$OLD_PID"
echo "   killed storage pid $OLD_PID on $VICTIM"
if $STATUS --timeout 60 wait-restart "$VICTIM" --old "$RUN/status_before.json" > "$RUN/restart.json"; then
  fault "\"event\":\"recovered\",\"target\":\"$VICTIM/storage\",\"waited_s\":$(python3 -c "import json;print(json.load(open('$RUN/restart.json'))['waited_s'])")"
  echo "   restarted and ready: $(cat "$RUN/restart.json")"
else
  echo "   NOT restarted within 60 s" >&2
fi

wait "$WRITERS"
echo "   writers: $(cat "$RUN/writers.json")"
$STATUS --timeout 30 caught-up "$VICTIM" > "$RUN/caught_up.json" || true
$STATUS fetch "$RUN/status_after.json"
$STATUS summary "$RUN/status_after.json" > "$RUN/summary_after.json"

echo "== checker"
set +e
$PY -m experiments.history_checker "$RUN/client" > "$RUN/checker.json"
CHECK=$?
set -e
python3 - "$RUN" "$VICTIM" "$OLD_PID" "$CHECK" <<'EOF'
import json, sys
from collections import Counter
from pathlib import Path
run, victim, old_pid, check = Path(sys.argv[1]), sys.argv[2], sys.argv[3], int(sys.argv[4])
starts = []
for f in sorted((run / "logs").glob(f"storage-{victim}-*.jsonl")):
    for line in f.read_text().splitlines():
        d = json.loads(line)
        if d.get("event") in ("storage.started", "replica.ready"):
            starts.append({k: d.get(k) for k in ("event", "pid", "incarnation", "shard",
                                                 "recovered_entries", "recovery_ms")})
checker = json.loads((run / "checker.json").read_text())

# Failover per shard the victim led: the longest gap between two confirmed writes of that shard
# around the kill (from the SDK histories: same host, same monotonic clock as faults.jsonl).
faults = [json.loads(x) for x in (run / "faults.jsonl").read_text().splitlines()]
sent = next(f["mono"] for f in faults if f.get("phase") == "sent")
before = json.loads((run / "summary_before.json").read_text())["leader_of_shard"]
after = json.loads((run / "summary_after.json").read_text())["leader_of_shard"]
records = [json.loads(x) for f in sorted((run / "client").glob("history-*.jsonl"))
           for x in f.read_text().splitlines()]
oks = [r for r in records if r["op"] in ("upsert", "delete") and r["outcome"] == "ok" and r["token"]]
failover = {}
for shard, node in sorted(before.items()):
    times = sorted(r["t_resp_mono"] for r in oks if r["token"]["shard"] == int(shard))
    gaps = [(b - a, a) for a, b in zip(times, times[1:]) if b > sent]
    gap, start = max(gaps) if gaps else (None, None)
    failover[shard] = {
        "leader_before": node, "leader_after": after.get(shard),
        "longest_write_gap_s": round(gap, 3) if gap is not None else None,
        "gap_starts_after_sent_s": round(start - sent, 3) if start is not None else None,
    }
new = [s for s in starts if str(s["pid"]) != old_pid]
result = {
    "victim": victim,
    "killed_pid": int(old_pid),
    "restart": json.loads((run / "restart.json").read_text() or "{}"),
    "caught_up": json.loads((run / "caught_up.json").read_text() or "{}"),
    "after_restart": {
        "storage.started": [s for s in new if s["event"] == "storage.started"],
        "replica.ready": sum(1 for s in new if s["event"] == "replica.ready"),
    },
    "writers": json.loads((run / "writers.json").read_text()),
    "failover_per_shard": failover,
    "write_errors": dict(Counter(f"{r['outcome']}/{r['http_status']}/{r['error_code']}"
                                 for r in records if r["op"] in ("upsert", "delete")
                                 and r["outcome"] != "ok")),
    "checker": {k: checker[k] for k in ("writes", "reads", "violations", "total_violations", "ok")},
    "checker_exit": check,
}
(run / "result.json").write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps(result, indent=2))
EOF
echo "== evidence in $RUN (archive: $PY -m experiments.archive $RUN --dest experiments/results/f2)"
exit "$CHECK"
