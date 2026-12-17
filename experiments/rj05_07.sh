#!/usr/bin/env bash
# RJ-05 (pairs of failures, one run per pair class of report §5.2), RJ-06 (recovery with the large
# dataset) and RJ-07 (2|3 partition, heal and the zombie leader) on the native Compose with the
# real node. Every run starts from a fresh cluster with empty volumes and uses
# experiments/runner_native.py (SDK over the 5 gateways, faults, final strong reads, checker).
#
#   experiments/rj05_07.sh [RUN ...]      # all runs, or only the named ones
#
# Results: runs/<run>/ (report.md, run.json, ...); summaries with experiments/rj_analysis.py.
# Needs the docker group in this shell (or `sg docker -c`). About 35 minutes for everything.
set -u
cd "$(dirname "$0")/.."
PY="${PY:-.venv/bin/python}"
export DVS_DOCKERFILE="${DVS_DOCKERFILE:-deploy/native/Dockerfile.offline}"
export DVS_STORAGE_IMPL=real
E="--scenario e1 --queries 2000 --clients 8"   # as campaign_f2.sh
HOLD="--fault-after 2 --fault-duration 10"
BIG="--scenario e1 --vectors 100000 --queries 3000 --clients 4 --batch-size 500"

fresh_cluster() {  # $1 run id
  export DVS_RUN_ID=$1
  rm -rf "runs/$1"
  make down-native DOWN_ARGS=-v >/dev/null 2>&1
  make up-native >/dev/null 2>&1 || { echo "make up-native failed for $1" >&2; return 1; }
}

runner() {  # $1 run id, rest: runner arguments
  local id=$1
  shift
  echo "== $id: $*"
  "$PY" -m experiments.runner_native --run-id "$id" "$@" 2>/dev/null | tail -1
}

run() {  # $1 run id, rest: runner arguments
  fresh_cluster "$1" || return 1
  runner "$@"
}

run_class_c() {  # two storage processes of nodes that lead no shard (class C)
  local id=f2-rj05-c-two-follower-storages nodes=""
  for _ in 1 2 3; do
    fresh_cluster "$id" || return 1
    nodes=$("$PY" - <<'EOF'
from experiments.native_status import DEFAULT_URLS, fetch, leader_node, summary
s = summary(fetch(DEFAULT_URLS.split(","), "dev-admin"))
idle = [n for n in ("n1", "n2", "n3", "n4", "n5") if n not in s["leaders_per_node"]]
print(" ".join(idle[:2]) if len(idle) >= 2 else "")
EOF
)
    [ -n "$nodes" ] && break
    echo "   fewer than 2 nodes lead nothing; new cluster"
  done
  [ -n "$nodes" ] || { echo "no pair of non-leaders after 3 clusters" >&2; return 1; }
  set -- $nodes
  runner "$id" $E --fault "proc-kill:$1/storage" --fault "proc-kill:$2/storage" $HOLD
}

run_partition() {  # $1 run id, $2 groups, $3 a minority gateway for the probe
  local id=$1 groups=$2 gateway=$3
  fresh_cluster "$id" || return 1
  runner "$id" $E --fault "partition:$groups" --fault-after 2 --fault-duration 15 &
  local pid=$!
  for _ in $(seq 1 600); do  # the probe starts when the fault is in place
    grep -q '"fault_applied"' "runs/$id/faults.jsonl" 2>/dev/null && break
    sleep 0.2
  done
  "$PY" -m experiments.partition_probe --run-dir "runs/$id" --run-id "$id" \
    --gateway "$gateway" --duration 13 > "runs/$id/partition_probe.json"
  wait "$pid"
}

declare -A RUNS=(
  # RJ-05: one run per pair class (report §5.2)
  [f2-rj05-a-two-gateways]="run f2-rj05-a-two-gateways $E --fault proc-kill:n2/gateway --fault proc-kill:n4/gateway $HOLD"
  [f2-rj05-b-gateway-storage]="run f2-rj05-b-gateway-storage $E --fault proc-kill:leader:s1/storage --fault proc-kill:follower:s1/gateway $HOLD"
  [f2-rj05-c-two-follower-storages]="run_class_c"
  [f2-rj05-d-leader-follower-storages]="run f2-rj05-d-leader-follower-storages $E --fault proc-kill:leader:s0/storage --fault proc-kill:follower:s0/storage $HOLD"
  [f2-rj05-e-two-nodes]="run f2-rj05-e-two-nodes $E --fault node-kill:n1 --fault node-kill:n2 $HOLD"
  [f2-rj05-e-leader-follower-nodes]="run f2-rj05-e-leader-follower-nodes $E --fault node-kill:leader:s0 --fault node-kill:follower:s0 $HOLD"
  [f2-rj05-f-gateway-node]="run f2-rj05-f-gateway-node $E --fault proc-kill:n1/gateway --fault node-kill:n3 $HOLD"
  [f2-rj05-f-storage-node]="run f2-rj05-f-storage-node $E --fault proc-kill:leader:s1/storage --fault node-kill:follower:s1 $HOLD"
  # RJ-06: recovery with 100 000 vectors; the node misses 30 s of writes
  [f2-rj06-node-kill]="run f2-rj06-node-kill $BIG --fault node-kill:leader:s0 --fault-after 5 --fault-duration 30"
  [f2-rj06-proc-kill]="run f2-rj06-proc-kill $BIG --fault proc-kill:leader:s0/storage --fault-after 5 --fault-duration 30"
  # RJ-07: partition 2|3 and heal, with a reader on the minority side
  [f2-rj07-partition-a]="run_partition f2-rj07-partition-a 'n1,n2|n3,n4,n5' http://127.0.0.1:8081"
  [f2-rj07-partition-b]="run_partition f2-rj07-partition-b 'n4,n5|n1,n2,n3' http://127.0.0.1:8085"
)
ORDER=(f2-rj05-a-two-gateways f2-rj05-b-gateway-storage f2-rj05-c-two-follower-storages
  f2-rj05-d-leader-follower-storages f2-rj05-e-two-nodes f2-rj05-e-leader-follower-nodes
  f2-rj05-f-gateway-node f2-rj05-f-storage-node f2-rj06-node-kill f2-rj06-proc-kill
  f2-rj07-partition-a f2-rj07-partition-b)

selected=("$@")
[ ${#selected[@]} -eq 0 ] && selected=("${ORDER[@]}")
for id in "${selected[@]}"; do
  [ -n "${RUNS[$id]+x}" ] || { echo "unknown run: $id (known: ${ORDER[*]})" >&2; exit 2; }
  eval "${RUNS[$id]}"
done
make down-native >/dev/null 2>&1
