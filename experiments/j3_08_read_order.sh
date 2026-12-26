#!/usr/bin/env bash
# J3-08: search capacity before and after the read order (each shard's turn starts at a different
# replica), with step `capacity` of rj04_calibration.sh: 100 000 vectors, `eventual` searches, 1,
# 2, 4 and 8 closed-loop clients. One batch per version of the code, both on the same machine and
# the same day:
#
#   git worktree add ../dvs-v2-native v2-native                  # once: the delivered code
#   experiments/j3_08_read_order.sh before ../dvs-v2-native      # code of that worktree
#   experiments/j3_08_read_order.sh after                        # code of this checkout
#
# The prediction is in experiments/results/f3/j3-08-read-order/record.md, committed before the
# first run. Each batch: a warm-up run (load for WARMUP_S, 180 s; its host record is kept, the
# run is not archived), then the capacity CAPACITY_REPS times (2), every run on a fresh cluster
# with empty volumes and from a clean tree. Every run records the commit of the measured code
# (commit.txt) and the host: the ACPI interrupt count before and after
# (/sys/firmware/acpi/interrupts/sci) and the kernel messages of its window (journalctl -k).
# Runs stay in <tree>/runs/ until the batch ends; then they are archived to
# experiments/results/f3/j3-08-read-order/<version>/ with summary.json, and comparison.md is
# written once both versions are there. About 20 minutes per batch. Needs the docker group.
#
# STEP=slow measures the searches while one node is slow instead (F3): the load and the fault of
# f2-rj12-netem-cluster (200 ms on what n2 sends to the cluster, 10 s), with 2 and 8 clients,
# SLOW_REPS times each (3). Prediction: experiments/results/f3/j3-08-slow-node/record.md, where its
# evidence goes too. Both trees must have the load generator of v2-native, so that only src/
# changes: the commit of J3-08 has it, later ones do not. About 16 minutes per batch:
#
#   git worktree add ../dvs-j3-08 1b165fe                             # once: the commit of J3-08
#   STEP=slow experiments/j3_08_read_order.sh before ../dvs-v2-native
#   STEP=slow experiments/j3_08_read_order.sh after ../dvs-j3-08
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LABEL="${1:-}"
TREE="$(cd "${2:-$ROOT}" && pwd)" || exit 2
case "$LABEL" in
  before | after) ;;
  *) echo "usage: $0 before|after [TREE]  (TREE: the checkout whose code runs)" >&2; exit 2 ;;
esac
PY="${PY:-$ROOT/.venv/bin/python}"
STEP="${STEP:-capacity}"
case "$STEP" in
  capacity) RESULTS="experiments/results/f3/j3-08-read-order" ;;
  slow) RESULTS="experiments/results/f3/j3-08-slow-node" ;;
  *) echo "STEP must be capacity or slow: $STEP" >&2; exit 2 ;;
esac
CAPACITY_REPS="${CAPACITY_REPS:-2}"
SLOW_REPS="${SLOW_REPS:-3}"
WARMUP_S="${WARMUP_S:-180}"
SETTLE_S="${SETTLE_S:-10}"  # pause after loading and between capacity points (as RJ-04)
export DVS_DOCKERFILE="${DVS_DOCKERFILE:-deploy/native/Dockerfile.offline}"
export DVS_STORAGE_IMPL=real
export PYTHONPATH="$TREE/src:$TREE"  # the clients and tools of the measured tree
SCI="${SCI:-/sys/firmware/acpi/interrupts/sci}"

if [ -n "$(git -C "$TREE" status --porcelain --untracked-files=no)" ]; then
  echo "$TREE has uncommitted changes: commit first, so every run names its code" >&2
  exit 2
fi
GENERATOR=(experiments/runner_native.py experiments/workloads.py experiments/faults_native.py
  experiments/data_gen.py src/dvs/client)
if [ "$STEP" = slow ] && ! git -C "$TREE" diff --quiet v2-native HEAD -- "${GENERATOR[@]}"; then
  echo "$TREE does not have the load generator of v2-native: the client would change with the" \
    "code. Measure a worktree of v2-native (before) or of 1b165fe (after)" >&2
  exit 2
fi
[ -r "$SCI" ] || echo "warning: $SCI not readable; the host record will lack interrupts" >&2
case "$DVS_DOCKERFILE" in  # the offline image copies <tree>/.venv into the image
  *Dockerfile.offline)
    SITE=.venv/lib/python3.12/site-packages
    [ -d "$ROOT/$SITE" ] || { echo "no $ROOT/$SITE: run make install first" >&2; exit 2; }
    if [ ! -d "$TREE/$SITE" ]; then  # a fresh worktree has none: same packages in both batches
      mkdir -p "$TREE/.venv" && cp -a "$ROOT/.venv/lib" "$TREE/.venv/" || exit 2
    fi ;;
esac
cd "$TREE" || exit 2
COMMIT=$(git rev-parse HEAD)
echo "== J3-08 $LABEL, $STEP: code $COMMIT in $TREE ($(date +%T))"

fresh_cluster() {  # $1 run id: empty volumes, config variant and override as rj04_calibration.sh
  local id=$1 compose="docker compose -f deploy/native/docker-compose.yml"
  export DVS_RUN_ID=$id
  rm -rf "runs/$id"
  mkdir -p "runs/$id"
  echo "$COMMIT" >"runs/$id/commit.txt"
  "$PY" -m experiments.rj04_calibration config --out "runs/$id/config" >/dev/null || return 1
  compose="$compose -f runs/$id/config/compose.override.yml"
  make down-native DOWN_ARGS=-v COMPOSE_NATIVE="$compose" >/dev/null 2>&1
  make up-native COMPOSE_NATIVE="$compose" >/dev/null 2>&1 \
    || { echo "make up-native failed for $id" >&2; return 1; }
  host_mark >"runs/$id/host-sci.txt"
  echo "== $id ready $(date +%T)"
}

host_mark() {  # "<epoch s> <ACPI SCI count>"
  local count
  count=$(awk '{print $1; exit}' "$SCI" 2>/dev/null)
  echo "$(date +%s.%N) ${count:-NA}"
}

host_end() {  # $1 run id: the mark of the end, and the kernel messages since the first one
  local since
  since=$(head -n 1 "runs/$1/host-sci.txt" | cut -d' ' -f1)
  host_mark >>"runs/$1/host-sci.txt"
  journalctl -k --since "@${since%.*}" --no-pager -o short-iso >"runs/$1/host-kernel.txt" 2>&1 \
    || echo "-- journalctl -k failed (permissions?)" >>"runs/$1/host-kernel.txt"
}

warmup() {  # the machine stalls in its first minutes of load (plan phase 3, §0)
  local id="f3-j308-$LABEL-warmup"
  fresh_cluster "$id" || return 1
  "$PY" -m experiments.rj04_calibration load --vectors 5000 >/dev/null
  "$PY" -m experiments.rj04_calibration search --vectors 5000 --clients 8 \
    --duration "$WARMUP_S" --out "runs/$id/result-warmup.json" >/dev/null
  host_end "$id"
  WARMUP_ID=$id
}

capacity() {  # $1 run id: step `capacity` of rj04_calibration.sh (1, 2, 4, 8 clients, 60 s)
  local id=$1 clients
  fresh_cluster "$id" || return 1
  "$PY" -m experiments.rj04_calibration load --vectors 100000 \
    --out "runs/$id/result-load.json" >/dev/null || return 1
  sleep "$SETTLE_S"
  for clients in 1 2 4 8; do
    "$PY" -m experiments.rj04_calibration search --vectors 100000 --clients "$clients" \
      --duration 60 --logs "runs/$id/logs" --out "runs/$id/result-search-c$clients.json" >/dev/null \
      || { echo "$id left out: the run with $clients clients failed" >&2; return 1; }
    sleep "$SETTLE_S"
  done
  host_end "$id"
  RUN_IDS+=("$id")
}

slow_node() {  # $1 run id, $2 clients, $3 searches (enough to outlast the fault)
  local id=$1
  fresh_cluster "$id" || return 1
  # the runner wants a directory of its own: runs/$id/$id; it takes the logs from runs/$id/logs
  "$PY" -m experiments.runner_native --run-id "$id" --output-dir "runs/$id" --scenario e2 \
    --clients "$2" --queries "$3" --fault "netem:n2;delay_ms=200;scope=cluster" \
    --fault-after 2 --fault-duration 10 >/dev/null \
    || { echo "$id left out: the run failed" >&2; return 1; }
  host_end "$id"
  cp "runs/$id/commit.txt" "runs/$id"/host-*.txt "runs/$id/config/config.native.yaml" \
    "runs/$id/$id/"
  RUN_IDS+=("$id")
}

archive_batch() {  # every run is done: only now are files of this checkout written
  local out="$ROOT/$RESULTS/$LABEL" id dirs=()
  rm -rf "$out"
  for id in "${RUN_IDS[@]}"; do
    if [ "$STEP" = slow ]; then
      dirs+=("$TREE/runs/$id/$id")
      (cd "$ROOT" && PYTHONPATH="$ROOT/src:$ROOT" "$PY" -m experiments.archive \
        "$TREE/runs/$id/$id" --dest "$out" >/dev/null) || { echo "archive failed" >&2; return 1; }
      cp "runs/$id/$id"/{commit.txt,config.native.yaml,host-*.txt} "$out/$id/"
      continue
    fi
    dirs+=("$TREE/runs/$id")
    mkdir -p "$out/$id"
    cp "runs/$id"/result-*.json "runs/$id/config/config.native.yaml" "runs/$id/commit.txt" \
      "runs/$id"/host-*.txt "$out/$id/"
  done
  [ -n "$WARMUP_ID" ] && dirs+=("$TREE/runs/$WARMUP_ID")
  (cd "$ROOT" && PYTHONPATH="$ROOT/src:$ROOT" "$PY" -m experiments.j3_08_read_order batch \
    "${dirs[@]}" --json "$out/summary.json" --raft-events "$out" >/dev/null) \
    || { echo "summary failed" >&2; return 1; }
  echo "== evidence in $out"
}

RUN_IDS=()
WARMUP_ID=
warmup || echo "warm-up failed" >&2
if [ "$STEP" = slow ]; then
  WANTED=$((2 * SLOW_REPS))
  for i in $(seq 1 "$SLOW_REPS"); do
    slow_node "f3-j308-$LABEL-slow-c2-$i" 2 1500
    slow_node "f3-j308-$LABEL-slow-c8-$i" 8 3000
  done
else
  WANTED=$CAPACITY_REPS
  for i in $(seq 1 "$CAPACITY_REPS"); do
    capacity "f3-j308-$LABEL-capacity-$i"
  done
fi
make down-native DOWN_ARGS=-v >/dev/null 2>&1
if [ ${#RUN_IDS[@]} -eq 0 ]; then
  echo "no run completed: nothing archived, earlier evidence untouched" >&2
  exit 1
fi
archive_batch || exit 1
if [ -f "$ROOT/$RESULTS/before/summary.json" ] && [ -f "$ROOT/$RESULTS/after/summary.json" ]; then
  (cd "$ROOT" && PYTHONPATH="$ROOT/src:$ROOT" "$PY" -m experiments.j3_08_read_order compare \
    "$RESULTS/before/summary.json" "$RESULTS/after/summary.json" \
    --markdown "$RESULTS/comparison.md")
fi
echo "== done: ${#RUN_IDS[@]} of $WANTED runs ($(date +%T))"
