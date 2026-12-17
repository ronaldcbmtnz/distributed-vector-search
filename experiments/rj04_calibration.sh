#!/usr/bin/env bash
# RJ-04: measurements for the calibration of timeouts and capacity on the native Compose with the
# real node. Every measurement starts from a fresh cluster with empty volumes; results go to
# runs/rj04-<step>/ (result-*.json, logs/, client/), measured by experiments/rj04_calibration.py.
#
#   experiments/rj04_calibration.sh [STEP ...]     # all steps, or only the named ones
#
# Steps: cpu (status poll cost), capacity (RNF-2), soak-campaign, soak-capacity (0 spurious
# elections), netem-write (write deadline); and, only when named, shards (S = 4 and 16).
# About 50 minutes for the default steps.
# Needs the docker group in this shell (or `sg docker -c`). Extra config for every step:
# RJ04_SET="timeouts_ms.write=1000 ..." (key=value, as `rj04_calibration.py config --set`).
set -u
cd "$(dirname "$0")/.."
PY="${PY:-.venv/bin/python}"
CAL="$PY -m experiments.rj04_calibration"
export DVS_DOCKERFILE="${DVS_DOCKERFILE:-deploy/native/Dockerfile.offline}"
export DVS_STORAGE_IMPL=real
BASE_COMPOSE="docker compose -f deploy/native/docker-compose.yml"
SOAK_S="${SOAK_S:-600}"

fresh_cluster() {  # $1 run id, rest: extra key=value settings
  local id=$1 sets=() kv
  shift
  export DVS_RUN_ID=$id
  rm -rf "runs/$id"
  mkdir -p "runs/$id"
  for kv in ${RJ04_SET:-} "$@"; do sets+=(--set "$kv"); done
  $CAL config --out "runs/$id/config" "${sets[@]}" >/dev/null || return 1
  COMPOSE="$BASE_COMPOSE -f runs/$id/config/compose.override.yml"
  make down-native DOWN_ARGS=-v COMPOSE_NATIVE="$COMPOSE" >/dev/null 2>&1
  make up-native COMPOSE_NATIVE="$COMPOSE" >/dev/null 2>&1 \
    || { echo "make up-native failed for $id" >&2; return 1; }
  echo "== $id ready $(date +%T)"
}

cal() {  # $1 run id, $2 result name, rest: rj04_calibration arguments
  local id=$1 name=$2
  shift 2
  $CAL "$@" --logs "runs/$id/logs" --out "runs/$id/result-$name.json" >/dev/null \
    || echo "$id/$name failed" >&2
}

step_cpu() {  # CPU at rest with several status polls (CPU_POLLS, ms; RJ04_TAG for a repeat)
  local id
  for poll in ${CPU_POLLS:-1000 250}; do
    id=rj04-cpu-poll$poll${RJ04_TAG:-}
    fresh_cluster $id "gateway.status_poll_ms=$poll" || return 1
    sleep 20
    $CAL cpu --seconds 60 --out "runs/$id/result-cpu.json" >/dev/null
  done
}

step_capacity() {  # searches/s with 100 000 vectors and 1, 2, 4, 8 closed-loop clients
  local id=rj04-capacity
  fresh_cluster $id || return 1
  $CAL load --vectors 100000 --out "runs/$id/result-load.json" >/dev/null || return 1
  sleep 10
  for clients in 1 2 4 8; do
    cal $id "search-c$clients" search --vectors 100000 --clients $clients --duration 60
    sleep 10
  done
}

step_soak_campaign() {  # the load of the RJ-05 campaign (5 000 vectors), sustained
  local id=rj04-soak-campaign
  fresh_cluster $id || return 1
  $CAL load --vectors 5000 --out "runs/$id/result-load.json" >/dev/null || return 1
  cal $id soak soak --vectors 5000 --writers 4 --searchers 4 --duration "$SOAK_S"
}

step_soak_capacity() {  # 100 000 vectors, searches at the measured capacity, sustained
  local id=rj04-soak-capacity
  fresh_cluster $id || return 1
  $CAL load --vectors 100000 --out "runs/$id/result-load.json" >/dev/null || return 1
  cal $id soak soak --vectors 100000 --writers 2 --searchers "${SOAK_SEARCHERS:-2}" \
    --duration "$SOAK_S"
}

step_netem_write() {  # write latency with 200 ms of netem on the node that leads s0
  local id=rj04-netem-write
  fresh_cluster $id || return 1
  $CAL load --vectors 5000 --out "runs/$id/result-load.json" >/dev/null || return 1
  $PY -m experiments.faults_native --run-dir "runs/$id" run \
    --fault "netem:leader:s0;delay_ms=200" --duration-seconds 80 >/dev/null 2>&1 &
  local injector=$!
  sleep 10
  cal $id soak soak --vectors 5000 --writers 4 --searchers 0 --duration 60
  wait $injector || echo "netem injector failed" >&2
}

step_shards() {  # RJ-04h: search capacity with S = 4 and S = 16 (S = 8 is step capacity)
  local id s clients
  for s in 4 16; do
    id=rj04-shards$s
    fresh_cluster $id "cluster.num_shards=$s" || return 1
    $CAL load --vectors 100000 --out "runs/$id/result-load.json" >/dev/null || return 1
    sleep 10
    for clients in 2 4; do
      cal $id "search-c$clients" search --vectors 100000 --clients $clients --duration 60
      sleep 10
    done
  done
}

STEPS=("$@")
[ ${#STEPS[@]} -eq 0 ] && STEPS=(cpu capacity soak-campaign soak-capacity netem-write)
for step in "${STEPS[@]}"; do
  "step_${step//-/_}" || echo "step $step failed" >&2
done
make down-native DOWN_ARGS=-v >/dev/null 2>&1
echo "== done $(date +%T)"
