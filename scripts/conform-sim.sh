#!/usr/bin/env bash
# Check simulator traces against the TLA+ specifications with
# `everystate conform`. Run inside `nix develop`.
#
#   scripts/conform-sim.sh [SEEDS]     # default 50 seeds per configuration
#
# CellPersistence traces come from runs without followers (FleetAck is not
# in that spec); FleetDurability traces from runs without compaction and GC
# (not in that spec). Every trace must conform: the code under test, the
# protocol in crates/cytra-logic, took only steps the spec allows, and the
# spec's invariants held on every matched state.
set -euo pipefail
cd "$(dirname "$0")/.."
SEEDS=${1:-50}
ES=${EVERYSTATE:-everystate}
cargo build -q --release -p cytra-sim
SIM=target/release/cytra-sim
OUT=$(mktemp -d "${TMPDIR:-/tmp}/cytra-conform.XXXXXX")
fail=0

check() { # name spec flags...
  local name=$1 spec=$2 ext=$3; shift 3
  "$SIM" --seeds "$SEEDS" --steps 800 --trace-dir "$OUT/$name" "$@" >/dev/null
  local ok=0 bad=0
  for t in "$OUT/$name"/*."$ext".jsonl; do
    # -stutter: a re-upload of a frame that already landed changes nothing.
    if "$ES" conform -stutter -trace "$t" -config "specs/conform/$spec.cfg" "specs/$spec.tla" >"$t.out" 2>&1; then
      ok=$((ok + 1))
    else
      bad=$((bad + 1)); fail=1
      echo "does not conform: $t"; head -20 "$t.out"
    fi
  done
  printf '%-28s %-16s %d conform, %d do not\n' "$name" "$spec" "$ok" "$bad"
}

check persistence      CellPersistence cp
check persistence-paged CellPersistence cp --paged
check fleet-1          FleetDurability fd --followers 1 --no-compaction --no-gc
check fleet-2          FleetDurability fd --followers 2 --no-compaction --no-gc
check fleet-1-disks    FleetDurability fd --followers 1 --no-compaction --no-gc --disk-loss 300
check fleet-2-disks    FleetDurability fd --followers 2 --no-compaction --no-gc --disk-loss 300
echo "traces in $OUT"
exit $fail
