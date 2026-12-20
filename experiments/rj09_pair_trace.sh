#!/usr/bin/env bash
# RJ-09 (informe §5.3–5.5): the request of section 4 (upsert + read_your_writes search with a
# filter, on shard s) followed through the representative pair of failures, and through three.
#
#   experiments/rj09_pair_trace.sh [pair|three|both] [RUN_ID]  (default both; RUN_ID for pair or three)
#   experiments/rj09_pair_trace.sh archive RUN_ID              (archive a finished run, see below)
#
#   pair   f2-rj09-pair: docker kill of the node that leads s and of another node (the guarantee)
#   three  f2-rj09-three: the same with three nodes (--beyond-tolerance: past the guarantee)
#
# RJ09_ARCHIVE=0 leaves the run in runs/ without archiving it: archiving rewrites tracked files,
# so a later run would record a dirty tree (experiments/phase2_final.sh archives at the end).
#
# Each run: fresh volumes and the native Compose (real node), then `python -m
# experiments.rj09_pair_trace` (pairs every 0.25 s; nodes down 15 s; restart; until every replica
# is ready again; final strong reads and the history checker). Evidence in
# experiments/results/f2/<RUN_ID>/: summary.json, timeline.md, pairs.jsonl, injector.txt,
# docker_events.json (the instants of each kill and restart, containers' clock), the
# status before and after, faults.jsonl and the logs and history (compressed).
# Env: PY (default .venv/bin/python), DVS_DOCKERFILE, SHARD (3).
set -euo pipefail

cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1  # Git Bash on Windows: keep /workspace/... paths as they are
PY="${PY:-.venv/bin/python}"
SHARD="${SHARD:-3}"
COMPOSE="docker compose -f deploy/native/docker-compose.yml"
WHICH="${1:-both}"
FAILED=0

one() {  # one RUN_ID NODES
  local run_id="$1" nodes="$2" run out
  run="runs/$run_id"
  out="experiments/results/f2/$run_id"
  echo "== $run_id: $nodes nodes down, shard s$SHARD"
  rm -rf "$run"
  mkdir -p "$run"
  cp deploy/native/config.native.yaml "$run/config.native.yaml"  # the configuration measured
  cat >"$run/run.json" <<JSON
{"run_id": "$run_id", "task": "RJ-09", "git_commit": "$(git rev-parse --short HEAD)$(git diff --quiet HEAD || echo '+dirty')",
 "started": "$(date -u +%Y-%m-%dT%H:%M:%SZ)", "command": "experiments/rj09_pair_trace.sh",
 "nodes_down": $nodes, "shard": $SHARD}
JSON
  $COMPOSE down --remove-orphans -v >/dev/null 2>&1 || true
  DVS_RUN_ID="$run_id" $COMPOSE up --build --detach --wait --wait-timeout 600 >/dev/null
  $COMPOSE exec -T n1 python /workspace/deploy/native/check_cluster.py
  if ! "$PY" -m experiments.rj09_pair_trace --run "$run" --out "$run" --shard "$SHARD" \
    --nodes "$nodes" >"$run/trace.txt" 2>&1; then
    FAILED=1
    echo "$run_id: the trace or the checker failed, see $run/trace.txt" >&2
  fi
  tail -n 3 "$run/trace.txt"
  $COMPOSE down --remove-orphans >/dev/null
  if [ "${RJ09_ARCHIVE:-1}" = 0 ]; then
    echo "== $run_id left in $run (not archived: RJ09_ARCHIVE=0)"
  else
    archive_run "$run_id"
  fi
}

archive_run() {  # archive_run RUN_ID: the archiver's files plus the trace's own
  local run="runs/$1" out="experiments/results/f2/$1"
  "$PY" -m experiments.archive "$run" --dest experiments/results/f2 >/dev/null
  cp "$run/summary.json" "$run/timeline.md" "$run/pairs.jsonl" "$run/injector.txt" \
    "$run/docker_events.json" "$run/probes.jsonl" "$run/config.native.yaml" "$out/"
  echo "== evidence in $out"
}

case "$WHICH" in
  pair) one "${2:-f2-rj09-pair}" 2 ;;
  three) one "${2:-f2-rj09-three}" 3 ;;
  both) one f2-rj09-pair 2 && one f2-rj09-three 3 ;;
  archive) archive_run "${2:?usage: $0 archive RUN_ID}" ;;
  *) echo "usage: $0 [pair|three|both] [RUN_ID] | archive RUN_ID" >&2; exit 2 ;;
esac
exit "$FAILED"
