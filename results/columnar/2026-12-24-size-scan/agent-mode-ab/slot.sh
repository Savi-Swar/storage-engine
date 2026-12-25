#!/bin/bash
# Takes the HARD lock, runs ab.py once after the quiet gate, releases by rm.
# usage: slot.sh <worktree> <ticks.duckdb> <out dir>
set -u
W=${1:?}; DUCK=${2:?}; OUT=${3:?}; LOCK=$HOME/Projects/.bench-lock
[ "$(ps -o nice= -p $$ | tr -d " ")" = 0 ] || { echo "nice is $(ps -o nice= -p $$), not 0: not starting"; exit 3; }
[ -e "$LOCK" ] && { echo "lock exists: $(cat "$LOCK"): not starting"; exit 4; }
pmset -g batt | head -1 | grep -q "AC Power" || { echo "on battery: not starting"; exit 5; }
mkdir -p "$OUT"; cd "$W" || exit 6
echo "storage-engine $(date -u +%Y-%m-%dT%H:%M:%SZ) HARD duckdb q4 agent-env A/B (PR 196, unscored), about 5 min" > "$LOCK"
trap 'rm -f "$LOCK"; echo "released $(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$OUT/slot.txt"' EXIT
{ echo "taken $(date -u +%Y-%m-%dT%H:%M:%SZ): $(cat "$LOCK")"; uptime; pmset -g batt | head -1; ioreg -r -k AppleClamshellState -d 4 | grep -m1 AppleClamshellState; echo "nice of this script: $(ps -o nice= -p $$)"; duckdb -no-agent -version | tail -1; shasum -a 256 "$(command -v duckdb)"; ls -l "$DUCK"; } > "$OUT/slot.txt" 2>&1
t0=$(date +%s); met=false
while :; do
  b=$("$HOME/Projects/bin/cpubusy")
  if awk -v b="$b" 'BEGIN{exit !(b ~ /^[0-9]+(\.[0-9]+)?$/ && b + 0 <= 1.5)}'; then met=true; break; fi
  [ $(($(date +%s) - t0)) -ge 180 ] && break
  sleep 5
done
echo "gate: waited $(($(date +%s) - t0)) s, busy ${b:-unread}, quiet_gate_met $met" >> "$OUT/slot.txt"
{ echo "== before $(date -u +%H:%M:%SZ)"; uptime; pmset -g batt | head -1; ps -Ao pcpu,rss,comm -r | head -11; } > "$OUT/ab.host.txt" 2>&1
GUARDED_OWNER=storage-engine "$HOME/Projects/bin/guarded" python3 -I results/columnar/2026-12-24-size-scan/agent-mode-ab/ab.py "$DUCK" "$OUT/ab.jsonl" 6 4 > "$OUT/ab.out" 2>&1
rc=$?
{ echo "== after $(date -u +%H:%M:%SZ)"; uptime; pmset -g batt | head -1; ps -Ao pcpu,rss,comm -r | head -11; } >> "$OUT/ab.host.txt" 2>&1
echo "ab rc=$rc $(date -u +%Y-%m-%dT%H:%M:%SZ) busy after $("$HOME/Projects/bin/cpubusy")" >> "$OUT/slot.txt"
exit $rc
