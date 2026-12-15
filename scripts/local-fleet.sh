#!/usr/bin/env bash
# A two-node cytra fleet on one machine, against the bundled local S3 server,
# then a kill -9 of the owner to show failover. Run inside `nix develop`.
#
#   scripts/local-fleet.sh            # demo, then tear down the processes
#   KEEP=1 scripts/local-fleet.sh     # leave the fleet running
#
# Each run uses a fresh state directory under .cytra/ (printed at the start).
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .cytra
STATE=$(mktemp -d .cytra/fleet.XXXXXX)
echo "== state in $STATE"
cargo build -q -p cytra
CYTRA=target/debug/cytra
export CYTRA_BUCKET=s3://fleet CYTRA_ENDPOINT=http://127.0.0.1:9000 CYTRA_REGION=us-east-1
export AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID:-cytra} AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY:-cytra-local-secret}
export CYTRA_TTL_MS=${CYTRA_TTL_MS:-3000}
pids=()
cleanup() { [ -n "${KEEP:-}" ] || kill "${pids[@]}" 2>/dev/null || true; }
trap cleanup EXIT

wait_http() {
  for _ in $(seq 1 100); do curl -sf -o /dev/null "$1" && return 0; sleep 0.1; done
  echo "timeout: $1"; exit 1
}

$CYTRA s3 --data "$STATE/s3" --listen 127.0.0.1:9000 --create-bucket fleet >"$STATE/s3.log" 2>&1 &
pids+=($!)
sleep 0.5
$CYTRA deploy examples/counter
for n in a b; do
  port=$([ $n = a ] && echo 8080 || echo 8090)
  $CYTRA node --node-id $n --data-dir "$STATE/$n" --listen 127.0.0.1:$port \
    --internal-listen 127.0.0.1:$((port + 1)) >"$STATE/$n.log" 2>&1 &
  pids+=($!)
done
wait_http http://127.0.0.1:8081/healthz
wait_http http://127.0.0.1:8091/healthz
echo "== fleet up: a=http://127.0.0.1:8080 b=http://127.0.0.1:8090"

for _ in 1 2 3; do echo "inc via a -> $(curl -s -XPOST localhost:8080/counter/demo/inc)"; done
for _ in 1 2 3; do echo "inc via b -> $(curl -s -XPOST localhost:8090/counter/demo/inc)"; done
$CYTRA diagnose
echo "== cells"
$CYTRA cells
owner=$($CYTRA cells | awk '/^Counter:demo/{print $2}')
echo "== owner of Counter:demo is $owner: kill -9 it"
if [ "$owner" = a ]; then kill -9 "${pids[1]}"; survivor=8090; else kill -9 "${pids[2]}"; survivor=8080; fi
t0=$(date +%s)
echo "inc via survivor -> $(curl -s -XPOST localhost:$survivor/counter/demo/inc) (after $(($(date +%s) - t0))s)"
echo "value -> $(curl -s localhost:$survivor/counter/demo)"
$CYTRA cells
