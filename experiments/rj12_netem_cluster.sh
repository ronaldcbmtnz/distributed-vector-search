#!/usr/bin/env bash
# RJ-12, Ronald's rehearsal: netem on a node with scope=all (everything that leaves it, the
# replies of its gateway to the clients too) against scope=cluster (only what goes to the rest of
# the cluster). The scenario of f2-e2-netem (experiments/campaign_f2.sh): E2 searches, 8 SDK
# clients over the 5 gateways, 200 ms on n2 at 2 s for 10 s, each run on a fresh cluster.
#
#   experiments/rj12_netem_cluster.sh            # both runs, then the summary by gateway
#
# Prediction written before measuring: experiments/results/f2/rj12-netem-cluster/prediction.md.
# Results: runs/<run>/, and runs/rj12-netem-cluster/gateways.json (experiments/rj_analysis.py).
# Needs the docker group in this shell (or `sg docker -c`). About 4 minutes.
set -u
cd "$(dirname "$0")/.."
PY="${PY:-.venv/bin/python}"
export DVS_DOCKERFILE="${DVS_DOCKERFILE:-deploy/native/Dockerfile.offline}"
export DVS_STORAGE_IMPL=real
E="--scenario e2 --queries 2000 --clients 8"   # as f2-e2-netem in campaign_f2.sh
HOLD="--fault-after 2 --fault-duration 10"

run() {  # $1 run id, $2 fault
  export DVS_RUN_ID=$1
  rm -rf "runs/$1"
  make down-native DOWN_ARGS=-v >/dev/null 2>&1
  make up-native >/dev/null 2>&1 || { echo "make up-native failed for $1" >&2; return 1; }
  echo "== $1: $2"
  "$PY" -m experiments.runner_native --run-id "$1" $E --fault "$2" $HOLD 2>/dev/null | tail -1
}

run f2-rj12-netem-all "netem:n2;delay_ms=200"
run f2-rj12-netem-cluster "netem:n2;delay_ms=200;scope=cluster"
make down-native DOWN_ARGS=-v >/dev/null 2>&1
mkdir -p runs/rj12-netem-cluster
"$PY" -m experiments.rj_analysis gateways runs/f2-rj12-netem-all runs/f2-rj12-netem-cluster \
  --json runs/rj12-netem-cluster/gateways.json >/dev/null
echo "== summary in runs/rj12-netem-cluster/gateways.json"
