#!/usr/bin/env bash
# RJ-03: the phase 1 contract suite (tests/contract, unchanged) against the 5 native gateways with
# the real Raft node, including the `-m faults` tests: an unavailable shard is prepared with
# native-delay (Admin.InjectDelay) on the 5 replicas of one shard, through the fault injector.
#
#   experiments/rj03_contract.sh [RUN_ID]          (default f2-rj03-contract)
#
# 1. fresh cluster; the suite on each gateway (the faults tests skip: nothing prepared);
# 2. native-delay:all;ms=DELAY;shards=SHARD;ops=search held while the faults tests run on each
#    gateway with DVS_FAULTS_EXPECT_PARTIAL=1 (marked partial; 503 with allow_partial=false);
# 3. after the injector clears it, the suite again on each gateway (searches complete again).
# Output (pytest logs, one search response during the fault, faults.jsonl) in runs/<RUN_ID>/;
# copied to experiments/results/f2/<RUN_ID>/. Needs the docker group (or `sg docker -c`).
set -uo pipefail

cd "$(dirname "$0")/.."
RUN_ID="${1:-f2-rj03-contract}"
RUN="runs/$RUN_ID"
OUT="experiments/results/f2/$RUN_ID"
PY="${PY:-.venv/bin/python}"
SHARD="${SHARD:-1}"
DELAY_MS="${DELAY_MS:-500}"
HOLD_S="${HOLD_S:-60}"
export DVS_DOCKERFILE="${DVS_DOCKERFILE:-deploy/native/Dockerfile.offline}"
FAILED=0

contract() {  # $1 phase, $2 gateway port, rest: pytest arguments
  local phase=$1 port=$2
  shift 2
  if DVS_BASE_URL="http://127.0.0.1:$port" "$PY" -m pytest tests/contract -q -rs -p no:cacheprovider \
      "$@" > "$RUN/$phase-$port.txt" 2>&1; then
    echo "   $phase :$port $(tail -1 "$RUN/$phase-$port.txt")"
  else
    echo "   $phase :$port FAILED: $(tail -1 "$RUN/$phase-$port.txt")"
    FAILED=1
  fi
}

rm -rf "$RUN"; mkdir -p "$RUN"
echo "== fresh cluster ($RUN_ID)"
make down-native DOWN_ARGS=-v >/dev/null 2>&1 || true
env -u DVS_STORAGE_IMPL DVS_RUN_ID="$RUN_ID" make up-native >/dev/null || exit 1

echo "== 1. contract on the 5 gateways, no fault"
for port in 8081 8082 8083 8084 8085; do contract before "$port"; done

echo "== 2. native-delay ${DELAY_MS} ms on the searches of shard $SHARD, on its 5 replicas"
"$PY" -m experiments.faults_native --run-dir "$RUN" run \
  --fault "native-delay:all;ms=$DELAY_MS;shards=$SHARD;ops=search" \
  --duration-seconds "$HOLD_S" > "$RUN/injector.out" 2>&1 &
INJECTOR=$!
for _ in $(seq 1 100); do  # until every node has the delay (fault_applied in the journal)
  grep -q '"fault_applied"' "$RUN/faults.jsonl" 2>/dev/null && break
  sleep 0.2
done
curl -s -X POST http://127.0.0.1:8081/v1/collections/demo/search \
  -H "Authorization: Bearer dev-key-ro" -H "Content-Type: application/json" \
  -d "{\"vector\": [$(printf '0.1,%.0s' $(seq 1 127))0.1], \"k\": 3, \"deadline_ms\": 50}" \
  > "$RUN/search_during_fault.json"
for port in 8081 8082 8083 8084 8085; do
  DVS_FAULTS_EXPECT_PARTIAL=1 contract faults "$port" -m faults
done
wait "$INJECTOR" || FAILED=1
tail -1 "$RUN/injector.out"

echo "== 3. contract on the 5 gateways after the recovery"
for port in 8081 8082 8083 8084 8085; do contract after "$port"; done

rm -rf "$OUT"; mkdir -p "$OUT"
cp "$RUN"/*.txt "$RUN"/*.json "$RUN"/faults.jsonl "$RUN"/injector.out "$OUT"/
echo "== evidence in $OUT"
exit "$FAILED"
