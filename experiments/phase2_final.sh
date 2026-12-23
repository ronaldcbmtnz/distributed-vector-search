#!/usr/bin/env bash
# Final evidence of phase 2, after the review (H2, H6, H10, H13, H14): every run on a fresh
# cluster, from a CLEAN tree (each run.json records the commit, with -dirty if a tracked file
# changed: archiving rewrites tracked files, so nothing is archived until every run, rj09
# included with RJ09_ARCHIVE=0, is done). Results to experiments/results/f2/. About 80 minutes.
# Needs the docker group.
#
#   experiments/phase2_final.sh [STEP ...]   # all, or some of: pairs rj09 review e3 loss pause
#                                            #                  rj14 restart
#
#   pairs   the 12 runs of RJ-05..RJ-07 (experiments/rj05_07.sh) + the summaries
#   rj09    the pair and three-node traces on Linux (f2-rj09-pair-linux, f2-rj09-three-linux)
#   review  the reviewer's scenario 3 times (two nodes, leader and follower of s0): recovery range
#   e3      E3 (concurrent writes and reads of the same ids, G3) against phase 2
#   loss    5 % packet loss on a node, for the rest of the cluster (F4)
#   pause   two nodes paused at once (docker pause), leader and follower of s0 (H10)
#   rj14    reads at the three levels during a fault (experiments/rj14_reads_under_faults.sh)
#   restart the 5 nodes killed and started at once, under searches (experiments/cluster_restart.py)
set -u
cd "$(dirname "$0")/.."
PY="${PY:-.venv/bin/python}"
export DVS_DOCKERFILE="${DVS_DOCKERFILE:-deploy/native/Dockerfile.offline}"
export DVS_STORAGE_IMPL=real
E="--scenario e1 --queries 2000 --clients 8"
HOLD="--fault-after 2 --fault-duration 10"
SUMMARY=experiments/results/f2/rj05-07-summary

if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
  echo "the tree has uncommitted changes: commit first, so every run.json names its code" >&2
  exit 2
fi

archive() {  # $1 run id
  "$PY" -m experiments.archive "runs/$1" --dest experiments/results/f2 >/dev/null \
    || echo "archive failed: $1" >&2
}

DONE=()  # runs to archive at the end

run() {  # $1 run id, rest: runner arguments (fresh cluster)
  local id=$1
  shift
  export DVS_RUN_ID=$id
  rm -rf "runs/$id"
  make down-native DOWN_ARGS=-v >/dev/null 2>&1
  make up-native >/dev/null 2>&1 || { echo "make up-native failed for $id" >&2; return 1; }
  echo "== $id: $* ($(date +%T))"
  "$PY" -m experiments.runner_native --run-id "$id" "$@" 2>/dev/null | tail -1
  DONE+=("$id")
}

step_pairs() {
  experiments/rj05_07.sh
  local r
  for r in runs/f2-rj05-* runs/f2-rj06-* runs/f2-rj07-*; do DONE+=("$(basename "$r")"); done
}

summaries() {  # the RJ-05..RJ-07 summaries, once everything is archived
  [ -d runs/f2-rj05-a-two-gateways ] || return 0
  for r in f2-rj07-partition-a f2-rj07-partition-b; do  # not copied by the archiver
    cp "runs/$r/partition_probe.json" "experiments/results/f2/$r/"
  done
  local labels=(--label f2-rj05-a-two-gateways=A --label f2-rj05-b-gateway-storage=B
    --label f2-rj05-c-two-follower-storages=C --label f2-rj05-d-leader-follower-storages=D
    --label f2-rj05-e-two-nodes=E --label f2-rj05-e-leader-follower-nodes=E
    --label f2-rj05-f-gateway-node=F --label f2-rj05-f-storage-node=F)
  "$PY" -m experiments.rj_analysis pairs "${labels[@]}" --markdown "$SUMMARY/pairs.md" \
    --json "$SUMMARY/pairs.json" runs/f2-rj05-* >/dev/null
  "$PY" -m experiments.rj_analysis recovery --json "$SUMMARY/recovery.json" runs/f2-rj06-* >/dev/null
  "$PY" -m experiments.rj_analysis partition --json "$SUMMARY/partition.json" runs/f2-rj07-* >/dev/null
}

RJ09_RUNS=(f2-rj09-pair-linux f2-rj09-three-linux)

step_rj09() {  # left in runs/: archived with the rest at the end (archive_rj09)
  RJ09_ARCHIVE=0 experiments/rj09_pair_trace.sh pair "${RJ09_RUNS[0]}"
  RJ09_ARCHIVE=0 experiments/rj09_pair_trace.sh three "${RJ09_RUNS[1]}"
}

archive_rj09() {
  local id
  for id in "${RJ09_RUNS[@]}"; do
    [ -f "runs/$id/run.json" ] || { echo "archive failed: $id (no run)" >&2; continue; }
    experiments/rj09_pair_trace.sh archive "$id" >/dev/null || echo "archive failed: $id" >&2
  done
}

step_review() {
  local i
  for i in 1 2 3; do
    run "f2-review-e-$i" $E --fault node-kill:leader:s0 --fault node-kill:follower:s0 $HOLD
  done
}

step_e3() { run f2-e3 --scenario e3 --queries 2000 --clients 8; }

step_loss() { run f2-f4-loss5 $E --fault "netem:n2;loss_pct=5;scope=cluster" $HOLD; }

step_pause() {
  run f2-pause-pair $E --fault node-pause:leader:s0 --fault node-pause:follower:s0 $HOLD
}

step_rj14() { RJ14_ARCHIVE=0 experiments/rj14_reads_under_faults.sh; }  # archived at the end

step_restart() {
  local id=f2-restart-all
  export DVS_RUN_ID=$id
  rm -rf "runs/$id"
  make down-native DOWN_ARGS=-v >/dev/null 2>&1
  make up-native >/dev/null 2>&1 || { echo "make up-native failed for $id" >&2; return 1; }
  echo "== $id ($(date +%T))"
  "$PY" -m experiments.cluster_restart --run-id "$id" 2>/dev/null \
    || echo "   an answer hid what was missing: see runs/$id/run.json" >&2
  DONE+=("$id")
}

STEPS=("$@")
[ ${#STEPS[@]} -eq 0 ] && STEPS=(pairs review e3 loss pause rj14 restart rj09)
for step in "${STEPS[@]}"; do
  "step_$step" || echo "step $step failed" >&2
done
make down-native DOWN_ARGS=-v >/dev/null 2>&1
# every run is done: only now are tracked files rewritten
for id in "${DONE[@]}"; do archive "$id"; done
summaries
case " ${STEPS[*]} " in *" rj09 "*) archive_rj09 ;; esac
case " ${STEPS[*]} " in *" rj14 "*) experiments/rj14_reads_under_faults.sh archive ;; esac
echo "== done $(date +%T)"
