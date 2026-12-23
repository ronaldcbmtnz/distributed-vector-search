#!/usr/bin/env bash
# RJ-14: reads at the three consistency levels WHILE a fault is active (G5-G7), judged by the
# history checker: the leader's node down, two nodes down, and a 2|3 partition. Predictions,
# written before the first run: docs/fase3_verificacion/05_predicciones_linea_r.md (RJ-14).
#
#   experiments/rj14_reads_under_faults.sh [RUN ...]            # all three, or only the named ones
#   experiments/rj14_reads_under_faults.sh archive [RUN ...]    # archive finished runs + summary
#
# RJ14_ARCHIVE=0 leaves the runs in runs/ (experiments/phase2_final.sh archives at the end).
#
# Every run starts from a fresh cluster with empty volumes and a CLEAN tree (each run.json records
# the commit, with -dirty if a tracked file changed); everything is archived at the end, because
# archiving rewrites tracked files. Results: experiments/results/f2/f2-rj14-*. About 3 minutes.
# Exit code 1 if a run failed, found a violation, or its probe got no answer at some level in the
# shards that lost their leader: its "0 violations" would then say nothing about the fault.
# Needs the docker group.
set -u
cd "$(dirname "$0")/.."
PY="${PY:-.venv/bin/python}"
export DVS_DOCKERFILE="${DVS_DOCKERFILE:-deploy/native/Dockerfile.offline}"
export DVS_STORAGE_IMPL=real
E="--scenario e1 --queries 2000 --clients 8 --probe-reads --fault-after 2"  # as phase2_final.sh

archive_runs() {  # the runs, and the measures that the predictions name
  local id out=0
  for id in "$@"; do
    "$PY" -m experiments.archive "runs/$id" --dest experiments/results/f2 >/dev/null \
      || { echo "archive failed: $id" >&2; out=1; }
  done
  mkdir -p experiments/results/f2/rj14-reads
  "$PY" -m experiments.rj_analysis reads --json experiments/results/f2/rj14-reads/summary.json \
    "${@/#/runs/}" >/dev/null || { echo "summary failed" >&2; out=1; }
  return "$out"
}

ALL=(f2-rj14-leader f2-rj14-two-nodes f2-rj14-partition)
if [ "${1:-}" = archive ]; then
  shift
  [ $# -eq 0 ] && set -- "${ALL[@]}"
  archive_runs "$@"
  exit
fi

if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
  echo "the tree has uncommitted changes: commit first, so every run.json names its code" >&2
  exit 2
fi

declare -A FAULTS=(
  [f2-rj14-leader]="--fault node-kill:leader:s0 --fault-duration 10"
  [f2-rj14-two-nodes]="--fault node-kill:leader:s0 --fault node-kill:follower:s0 --fault-duration 10"
  [f2-rj14-partition]="--fault partition:n1,n2|n3,n4,n5 --fault-duration 15"
)
RUNS=("$@")
[ ${#RUNS[@]} -eq 0 ] && RUNS=("${ALL[@]}")
for id in "${RUNS[@]}"; do
  [ -n "${FAULTS[$id]+x}" ] || { echo "unknown run: $id (known: ${!FAULTS[*]})" >&2; exit 2; }
done

summary() {  # $1 run id: one line per group of reads; fails if the run is not good evidence
  "$PY" - "$1" <<'PY_EOF'
import json, sys
run = json.load(open(f"runs/{sys.argv[1]}/run.json"))
check, reads = run.get("history_check") or {}, run.get("reads_in_fault") or {}
print(f"   status {run['status']}, commit {run['git_commit']}, violations "
      f"{check.get('total_violations')}, leaderless {reads.get('leaderless_shards')}, "
      f"every level answered: {reads.get('checked')}")
for group in ("all", "leaderless", "via_cut_off_gateways", "via_other_gateways"):
    if group in reads:
        print(f"   {group}: {reads[group]}")
sys.exit(not (run["status"] == "completed" and check.get("ok") and reads.get("checked")))
PY_EOF
}

failed=0
done_runs=()
for id in "${RUNS[@]}"; do
  export DVS_RUN_ID=$id
  rm -rf "runs/$id"
  make down-native DOWN_ARGS=-v >/dev/null 2>&1
  make up-native >/dev/null 2>&1 || { echo "make up-native failed for $id" >&2; failed=1; continue; }
  echo "== $id: $E ${FAULTS[$id]} ($(date +%T))"
  # shellcheck disable=SC2086  # the arguments are lists of words
  "$PY" -m experiments.runner_native --run-id "$id" $E ${FAULTS[$id]} >"runs/$id.out" 2>&1 \
    || { echo "   the runner failed: see runs/$id.out" >&2; failed=1; }
  [ -f "runs/$id/run.json" ] || continue
  summary "$id" || { echo "   NOT good evidence: $id" >&2; failed=1; }
  done_runs+=("$id")
done
make down-native DOWN_ARGS=-v >/dev/null 2>&1
# every run is done: only now are tracked files rewritten
if [ "${RJ14_ARCHIVE:-1}" != 0 ] && [ ${#done_runs[@]} -gt 0 ]; then
  archive_runs "${done_runs[@]}" || failed=1
fi
echo "== done $(date +%T)"
exit "$failed"
