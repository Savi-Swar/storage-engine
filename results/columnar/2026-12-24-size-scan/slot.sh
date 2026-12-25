#!/bin/bash
# Waits for my own TPC-C slot to end, takes the HARD lock, runs the scored q4 pass, releases by rm.
O=/Users/savi/Projects/.storage-session-tools; LOCK=$HOME/Projects/.bench-lock; OUT=$O/q4-scored; W=$O/wt-colscan
set -u
[ "$(ps -o nice= -p $$ | tr -d " ")" = 0 ] || { echo "nice is $(ps -o nice= -p $$), not 0: not starting"; exit 3; }
prev=$(cat $O/tpcc-slot.pid)
while kill -0 "$prev" 2>/dev/null; do sleep 1; done
[ -e "$LOCK" ] && { echo "lock exists after my TPC-C slot ended: $(cat $LOCK): not starting"; exit 4; }
pmset -g batt | head -1 | grep -q "AC Power" || { echo "on battery: not starting"; exit 5; }
cd "$W" || exit 6
[ "$(git rev-parse HEAD)" = a10120e42cfd9cd18219d4d23e951caaf611cc3f ] && [ -z "$(git status --porcelain)" ] || { echo "worktree moved: not starting"; exit 7; }
mkdir -p "$OUT"
echo "storage-engine $(date -u +%Y-%m-%dT%H:%M:%SZ) HARD duckdb q4 scan (PR 196, C a10120e), about 15 min at most" > "$LOCK"
trap 'rm -f "$LOCK"; echo "released $(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$OUT/slot.txt"' EXIT
{ echo "taken $(date -u +%Y-%m-%dT%H:%M:%SZ): $(cat $LOCK)"; echo "busy at take: $($HOME/Projects/bin/cpubusy)"; uptime; pmset -g batt | head -1; ioreg -r -k AppleClamshellState -d 4 | grep -m1 AppleClamshellState; echo "nice of this script: $(ps -o nice= -p $$)"; } > "$OUT/slot.txt" 2>&1
cp $O/q4-run-a10120e.sh "$OUT/run.sh.used"
GUARDED_OWNER=storage-engine $HOME/Projects/bin/guarded bash $O/q4-run-a10120e.sh $O/colscan-bins/tsbench /Users/savi/Projects/storage-engine/bench-data/ts1b-a10120e /Users/savi/Projects/storage-engine/bench-data/ticks.duckdb "$OUT" a10120e42cfd9cd18219d4d23e951caaf611cc3f $O/colscan-bins/build-record.txt > "$OUT/run.out" 2>&1
echo "run rc=$? $(date -u +%Y-%m-%dT%H:%M:%SZ) busy $($HOME/Projects/bin/cpubusy)" >> "$OUT/slot.txt"
