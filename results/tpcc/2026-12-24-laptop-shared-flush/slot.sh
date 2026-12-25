#!/bin/bash
# Takes the HARD lock, runs the scored TPC-C pass, releases the lock by rm whatever happens.
O=/Users/savi/Projects/.storage-session-tools; LOCK=$HOME/Projects/.bench-lock; OUT=$O/tpcc-scored; SCR=/private/tmp/claude-501/s/623662082720/tpcc4/scored-work
set -u
# The measured processes inherit this script's nice value: refuse to start unless it is 0.
[ "$(ps -o nice= -p $$ | tr -d " ")" = 0 ] || { echo "nice is $(ps -o nice= -p $$), not 0: not starting"; exit 3; }
[ -e "$LOCK" ] && { echo "lock exists: not starting"; exit 4; }
mkdir -p "$OUT" "$SCR"
echo "storage-engine $(date -u +%Y-%m-%dT%H:%M:%SZ) HARD tpcc laptop A/B (PR 195, C 3bd379d), about 20 min" > "$LOCK"
trap 'rm -f "$LOCK"; echo "released $(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$OUT/slot.txt"' EXIT
{ echo "taken $(date -u +%Y-%m-%dT%H:%M:%SZ): $(cat $LOCK)"; echo "busy at take: $($HOME/Projects/bin/cpubusy)"; uptime; pmset -g batt | head -1; ioreg -r -k AppleClamshellState -d 4 | grep -m1 AppleClamshellState; } > "$OUT/slot.txt" 2>&1
cp $O/tpcc-bins/worktrees.txt "$OUT/worktrees.txt"; cp $O/tpcc-run-3bd379d.sh "$OUT/run.sh.used"
GUARDED_OWNER=storage-engine $HOME/Projects/bin/guarded bash $O/tpcc-run-3bd379d.sh $O/tpcc-bins/b $O/tpcc-bins/c "$SCR" "$OUT" a70ddcdd0a77807340b192a0465fbd395a40b035 3bd379d0c5072f07e4ead817a2497640a3141416 > "$OUT/run.out" 2>&1
echo "run rc=$? $(date -u +%Y-%m-%dT%H:%M:%SZ) busy $($HOME/Projects/bin/cpubusy)" >> "$OUT/slot.txt"
