#!/usr/bin/env bash
# Reproduce: SDK writers + docker kill of n1 and n2 together, a copy of both volumes while they
# are down, then look for replicas that never get ready.  Usage: repro.sh <run_id>
set -u
cd "$(dirname "$0")/../../../.."  # repository root
RUN=$1; R=runs/$RUN; rm -rf $R; mkdir -p $R
export DVS_DOCKERFILE=deploy/native/Dockerfile.offline
make down-native DOWN_ARGS=-v >/dev/null 2>&1
DVS_RUN_ID=$RUN make up-native >/dev/null 2>&1 || { echo up failed; exit 1; }
URLS=$(printf 'http://127.0.0.1:808%d,' 1 2 3 4 5); URLS=${URLS%,}
.venv/bin/python -m experiments.sdk_writers --base-url $URLS --out $R/client --run-id $RUN --clients 8 --ids 200 --duration 35 > $R/writers.json 2>/dev/null &
W=$!
sleep 10
.venv/bin/python -m experiments.faults_native --run-dir $R run --fault node-kill:n1 --fault node-kill:n2 --duration-seconds 10 > $R/fault.out 2>&1 &
F=$!
sleep 3   # both nodes are down now: copy their volumes before the restart touches them
for n in n1 n2; do docker run --rm -v dvs-f2_$n-data:/v:ro -v "$PWD/$R":/out python:3.12-slim cp -a /v /out/disk-$n; done
wait $W
sleep 5
.venv/bin/python -m experiments.native_status fetch $R/status_after.json
python3 - $R <<'PY'
import json, sys, collections, glob
R=sys.argv[1]
st=json.load(open(f"{R}/status_after.json"))
print("not ready:", [r["replica_id"] for r in st["replicas"] if not r.get("ready")])
c=collections.Counter()
for f in glob.glob(f"{R}/logs/storage-*.jsonl"):
    for l in open(f):
        d=json.loads(l)
        if d.get("event")=="raft.append_rejected": c[(d["node_id"], d["shard"], d["conflict_index"])]+=1
print("rejections:", [(k,v) for k,v in c.most_common(5)])
stuck=[r["replica_id"] for r in st["replicas"] if not r.get("ready")]
open(f"{R}/stuck.txt","w").write(" ".join(stuck))
PY
kill $F 2>/dev/null; wait $F 2>/dev/null; cat $R/fault.out | tail -1
