#!/usr/bin/env bash
# RJ-08: real end-to-end trace (informe §4) of one upsert and one read-your-writes search with a
# filter, from the JSON logs of the native Compose with the real node.
#
#   experiments/rj08_trace.sh [RUN_ID]          (default f2-rj08-trace)
#
# Fresh volumes, `make up-native` with DVS_LOG_LEVEL=DEBUG (replicas log every read they serve,
# agreement A8 `read.served`), then `python -m experiments.rj08_trace`. Output in
# experiments/results/f2/<RUN_ID>/: trace.md, trace.jsonl, responses.json and the run's logs.
# Needs the docker group in this shell (or run it under `sg docker -c`).
set -euo pipefail

cd "$(dirname "$0")/.."
RUN_ID="${1:-f2-rj08-trace}"
RUN="runs/$RUN_ID"
OUT="experiments/results/f2/$RUN_ID"
PY="${PY:-.venv/bin/python}"
export DVS_DOCKERFILE="${DVS_DOCKERFILE:-deploy/native/Dockerfile.offline}"

rm -rf "$RUN" "$OUT"; mkdir -p "$RUN/client"
cat > "$RUN/run.json" <<JSON
{"run_id": "$RUN_ID", "task": "RJ-08", "git_commit": "$(git rev-parse --short HEAD)$(git diff --quiet || echo '+dirty')",
 "started": "$(date -u +%Y-%m-%dT%H:%M:%SZ)", "command": "experiments/rj08_trace.sh $RUN_ID",
 "dockerfile": "$DVS_DOCKERFILE", "log_level": "DEBUG"}
JSON
make down-native DOWN_ARGS=-v >/dev/null 2>&1 || true
env -u DVS_STORAGE_IMPL DVS_LOG_LEVEL=DEBUG DVS_RUN_ID="$RUN_ID" make up-native >/dev/null
$PY -m experiments.native_status fetch "$RUN/status_before.json"
$PY -m experiments.rj08_trace --run "$RUN" --out "$RUN/trace"
$PY -m experiments.native_status fetch "$RUN/status_after.json"
$PY -m experiments.archive "$RUN" --dest experiments/results/f2 >/dev/null  # logs, histories, status
cp "$RUN"/trace/* "$OUT"/
echo "trace in $OUT/trace.md"
