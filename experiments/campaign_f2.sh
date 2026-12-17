#!/usr/bin/env bash
# Phase 2 experiment campaign on the native Compose cluster (dvs-f2). Skeleton: the runs below
# cover the pair classes of the report (§5.2) and the 2|3 partition; RJ-04 to RJ-07 tune sizes,
# durations and repetitions. Every run starts from a fresh cluster with empty volumes, so faults
# never leak into the next run and the history checker sees every write since the store was empty.
#
#   experiments/campaign_f2.sh                       # every run below
#   experiments/campaign_f2.sh f2-e1-leader-follower # only the named runs
#
# Results go to runs/<run_id>/ (gitignored). DVS_STORAGE_IMPL=fake runs them on the fake storage.
set -u
cd "$(dirname "$0")/.."
PY=.venv/bin/python
export DVS_STORAGE_IMPL=${DVS_STORAGE_IMPL:-real}
E="--queries 2000 --clients 8"
HOLD="--fault-after 2 --fault-duration 10"

fresh_cluster() {  # $1 run id
  export DVS_RUN_ID=$1
  make down-native DOWN_ARGS=-v >/dev/null 2>&1
  make up-native >/dev/null 2>&1 || { echo "make up-native failed for $1" >&2; return 1; }
}

summary() {
  "$PY" - "$1" <<'EOF'
import json, sys
d = json.load(open(f"runs/{sys.argv[1]}/run.json"))
keys = ("status", "fault_status", "recall_at_k")
out = {k: d.get(k) for k in keys if d.get(k) is not None}
out["history_ok"] = (d.get("history_check") or {}).get("ok")
out["max_failover_s"] = (d.get("failover") or {}).get("max_failover_s")
out["ready_s"] = (d.get("ready_after_recovery") or {}).get("seconds")
print(sys.argv[1], out)
EOF
}

run() {  # $1 run id, rest: runner arguments
  local id=$1
  shift
  rm -rf "runs/$id"
  fresh_cluster "$id" || return 1
  "$PY" -m experiments.runner_native --run-id "$id" "$@" | tail -1
  summary "$id"
}

declare -A RUNS=(
  [f2-e2-base]="run f2-e2-base --scenario e2 $E"
  [f2-e3]="run f2-e3 --scenario e3 $E"
  [f2-e1-leader-proc]="run f2-e1-leader-proc --scenario e1 $E --fault proc-kill:leader:s0/storage $HOLD"
  # pairs of failures (report §5.2, RJ-05)
  [f2-e1-two-nodes]="run f2-e1-two-nodes --scenario e1 $E --fault node-kill:n1 --fault node-kill:n2 $HOLD"
  [f2-e1-leader-follower]="run f2-e1-leader-follower --scenario e1 $E --fault node-kill:leader:s0 --fault node-kill:follower:s0 $HOLD"
  [f2-e1-gateway-node]="run f2-e1-gateway-node --scenario e1 $E --fault proc-kill:n1/gateway --fault node-kill:n3 $HOLD"
  [f2-e1-storage-node]="run f2-e1-storage-node --scenario e1 $E --fault proc-kill:leader:s1/storage --fault node-kill:follower:s1 $HOLD"
  [f2-e1-two-gateways]="run f2-e1-two-gateways --scenario e1 $E --fault proc-kill:n2/gateway --fault proc-kill:n4/gateway $HOLD"
  # partition 2|3 and heal (RJ-07)
  [f2-e1-partition]="run f2-e1-partition --scenario e1 $E --fault 'partition:n1,n2|n3,n4,n5' --fault-after 2 --fault-duration 15"
  # slow components
  [f2-e2-slow-shard]="run f2-e2-slow-shard --scenario e2 $E --fault 'native-delay:all;ms=500;shards=1;ops=search' $HOLD"
  [f2-e2-netem]="run f2-e2-netem --scenario e2 $E --fault 'netem:n2;delay_ms=200' $HOLD"
)
ORDER=(f2-e2-base f2-e3 f2-e1-leader-proc f2-e1-two-nodes f2-e1-leader-follower
  f2-e1-gateway-node f2-e1-storage-node f2-e1-two-gateways f2-e1-partition f2-e2-slow-shard
  f2-e2-netem)

selected=("$@")
[ ${#selected[@]} -eq 0 ] && selected=("${ORDER[@]}")
for id in "${selected[@]}"; do
  [ -n "${RUNS[$id]+x}" ] || { echo "unknown run: $id (known: ${ORDER[*]})" >&2; exit 2; }
  eval "${RUNS[$id]}"
done
make down-native >/dev/null 2>&1
