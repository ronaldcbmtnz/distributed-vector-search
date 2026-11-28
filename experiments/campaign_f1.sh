#!/usr/bin/env bash
# Phase-1 experiment campaign (T121b) on the Docker Compose Ray cluster. Every run starts from a
# fresh cluster, so faults never leak from one run into the next. Run from the repository root:
#
#   experiments/campaign_f1.sh                    # every run below
#   experiments/campaign_f1.sh f1-e2-slow-shard   # only the named runs
#
# Results go to runs/<run_id>/ (gitignored); archive the ones the report cites with
#   .venv/bin/python -m experiments.archive runs/f1-*
# Slow network: export DVS_DOCKERFILE=deploy/ray/Dockerfile.offline first (deploy/ray/README.md).
set -u
cd "$(dirname "$0")/.."
PY=.venv/bin/python
E="--queries 2000 --clients 8"

fresh_cluster() {  # $1 run id, $2 actor max_restarts ("" = value from the config)
  export DVS_RUN_ID=$1 DVS_ACTORS_MAX_RESTARTS=$2
  make down-ray >/dev/null 2>&1
  make up-ray >/dev/null 2>&1 || { echo "make up-ray failed for $1" >&2; return 1; }
}

summary() {
  "$PY" - "$1" <<'EOF'
import json, sys
d = json.load(open(f"runs/{sys.argv[1]}/run.json"))
print(sys.argv[1], {k: d.get(k) for k in ("status", "fault_status", "recall_at_k", "e3_check") if d.get(k) is not None})
EOF
}

run() {  # $1 run id, $2 max_restarts, rest: runner arguments
  local id=$1 restarts=$2
  shift 2
  rm -rf "runs/$id"
  fresh_cluster "$id" "$restarts" || return 1
  "$PY" -m experiments.runner --target-kind ray --run-id "$id" "$@" | tail -1
  summary "$id"
}

two_workers() {  # E1 with two worker nodes killed at the same time (second one from a side job)
  local id=f1-e1-two-workers
  rm -rf "runs/$id"
  fresh_cluster "$id" "" || return 1
  (
    for _ in $(seq 600); do
      ls "runs/$id/client/" 2>/dev/null | grep -q "history-e1-search" && break
      sleep 0.2
    done
    sleep 3
    "$PY" -m experiments.faults --run-dir "runs/$id" run --kind docker-kill \
      --target ray-worker-3 --duration-seconds 10 | tail -1
  ) &
  "$PY" -m experiments.runner --target-kind ray --run-id "$id" --scenario e1 \
    --queries 3000 --clients 8 --fault-kind docker-kill --fault-target ray-worker-1 \
    --fault-after 2 --fault-duration 12 | tail -1
  wait
  summary "$id"
}

shard_down_contract() {  # the contract's fault tests need a shard with no live replica
  DVS_BASE_URL=http://127.0.0.1:8080 DVS_FAULTS_EXPECT_PARTIAL=1 \
    "$PY" -m pytest tests/contract -q -m faults | tail -1
}

declare -A RUNS=(
  [f1-e2-base]="run f1-e2-base '' --scenario e2 $E"
  [f1-e2-raydelay]="run f1-e2-raydelay '' --scenario e2 $E --fault-kind ray-delay --fault-target s1/r0 --fault-ms 500 --fault-after 2 --fault-duration 8"
  [f1-e2-slow-shard]="run f1-e2-slow-shard '' --scenario e2 $E --fault-kind ray-delay --fault-target s1 --fault-ms 500 --fault-after 2 --fault-duration 8"
  [f1-e2-netem]="run f1-e2-netem '' --scenario e2 $E --fault-kind netem --fault-target ray-worker-2 --fault-ms 200 --fault-after 2 --fault-duration 8"
  [f1-e2-shard-down]="run f1-e2-shard-down '' --scenario e2 $E --fault-kind ray-kill-shard --fault-target s0 --fault-after 2 --fault-duration 1 && shard_down_contract"
  [f1-e3]="run f1-e3 '' --scenario e3 $E"
  [f1-e1-norestart]="run f1-e1-norestart '' --scenario e1 $E --fault-kind kill-pid --fault-target s0/r0 --fault-after 2 --fault-duration 5"
  [f1-e1-restart]="run f1-e1-restart 3 --scenario e1 $E --fault-kind kill-pid --fault-target s0/r0 --fault-after 2 --fault-duration 5"
  [f1-e1-two-workers]="two_workers"
)
ORDER=(f1-e2-base f1-e2-raydelay f1-e2-slow-shard f1-e2-netem f1-e2-shard-down f1-e3
  f1-e1-norestart f1-e1-restart f1-e1-two-workers)

selected=("$@")
[ ${#selected[@]} -eq 0 ] && selected=("${ORDER[@]}")
for id in "${selected[@]}"; do
  [ -n "${RUNS[$id]+x}" ] || { echo "unknown run: $id (known: ${ORDER[*]})" >&2; exit 2; }
  eval "${RUNS[$id]}"
done
make down-ray >/dev/null 2>&1
