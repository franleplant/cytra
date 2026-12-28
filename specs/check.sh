#!/usr/bin/env bash
# Model-check every configuration and compare with its pinned verdict.
# Run inside `nix develop` (provides everystate). Exit status 0 only if every
# configuration produced exactly its expected verdict.
#
#   specs/check.sh            # all
#   specs/check.sh Fleet      # configurations whose name contains "Fleet"
set -uo pipefail
cd "$(dirname "$0")"
ES=${EVERYSTATE:-everystate}
filter=${1:-}
fail=0

# spec | config | mode | expected
#   mode: exhaustive, or sim:<traces>:<depth> (seeded, reproducible)
#   expected: pass, or the name of the invariant that must be violated
while read -r spec cfg mode expected; do
  [[ -z "$spec" || "$spec" == \#* ]] && continue
  [[ -n "$filter" && "$cfg" != *"$filter"* ]] && continue
  if [[ "$mode" == exhaustive ]]; then
    args=(-workers auto)
  else
    IFS=: read -r _ num depth <<<"$mode"
    args=(-simulate "num=$num" -depth "$depth" -seed 1)
  fi
  out=$("$ES" "${args[@]}" -config "$cfg.cfg" "$spec.tla" 2>&1)
  if grep -q "is violated" <<<"$out"; then
    got=$(grep -o "Invariant [A-Za-z]* is violated" <<<"$out" | head -1 | awk '{print $2}')
  elif grep -qE "No error has been found|traces generated" <<<"$out" && ! grep -q "^Error" <<<"$out"; then
    got=pass
  else
    got="error: $(grep -m1 -i error <<<"$out")"
  fi
  if [[ "$got" == "$expected" ]]; then
    printf 'ok    %-44s %-16s %s\n' "$cfg" "$mode" "$got"
  else
    printf 'FAIL  %-44s %-16s expected %s, got %s\n' "$cfg" "$mode" "$expected" "$got"
    fail=1
  fi
done <<'TABLE'
# The persistence protocol as built.
CellPersistence CellPersistence_small                 exhaustive        pass
CellPersistence CellPersistence                       sim:300000:40     pass
# Past and plausible bugs: each must keep producing its counterexample.
CellPersistence CellPersistence_BlindAcquire          sim:300000:40     OneWriterPerEpoch
CellPersistence CellPersistence_BreakReread           sim:300000:40     NoLostAck
CellPersistence CellPersistence_BreakLink4            sim:2000000:60    NoFault
CellPersistence CellPersistence_BreakGCReread         sim:300000:40     NoFault
CellPersistence CellPersistence_BreakGCPinned         sim:300000:40     NoFault
CellPersistence CellPersistence_BreakPruneReread      sim:1000000:50    NoFault
# Resume (an abandoned activation continued) is safe only before its epoch
# restored, wrote or uploaded anything.
CellPersistence CellPersistence_BreakResume           sim:300000:40     NoLostAck
# Redundant guards: with atomic listings the own.json re-read alone keeps GC
# safe, so removing both the marker and the own-top guard passes (README).
CellPersistence CellPersistence_BreakNoMarkerGCOwnTop sim:300000:40     pass
# Fleet durability: follower ensembles, seals, the recovery gate.
FleetDurability FleetDurability_small                 exhaustive        pass
FleetDurability FleetDurability                       sim:300000:50     pass
FleetDurability FleetDurability_two                   sim:300000:60     pass
FleetDurability FleetDurability_disk_small            exhaustive        pass
FleetDurability FleetDurability_disk                  sim:300000:60     pass
FleetDurability FleetDurability_BreakAckOne           sim:1000000:60    NoLostAck
FleetDurability FleetDurability_BreakNoSeal           sim:1000000:60    NoLostAck
FleetDurability FleetDurability_BreakRecGate          sim:1000000:60    NoLostAck
FleetDurability FleetDurability_BreakReconfTier       sim:1000000:60    NoLostAck
FleetDurability FleetDurability_BreakSealCheck        sim:1000000:60    NoLostAck
FleetDurability FleetDurability_BreakDiskId           sim:1000000:60    NoLostAck
TABLE
exit $fail
