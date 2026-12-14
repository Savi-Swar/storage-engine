#!/bin/bash
# The memtable insert on its own: one runner job. Run from the repository
# root on a Linux runner (through ~/Projects/bin/offload), with $OUT the
# folder the runner uploads. prediction.md in this directory says what is
# run and why.
#
# Rows go to $OUT/rows.jsonl, the bench's output to $OUT/bench-log.txt and
# the summary to $OUT/summary.json, whether the run passed or not. Exit
# codes: 100 the build failed, 101 the bench's tests failed, otherwise the
# bench's own.
set -u
ROUNDS=${ROUNDS:-10}
OUT=${OUT:?the folder to keep results in}
mkdir -p "$OUT"

{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== clocksource"; cat /sys/devices/system/clocksource/clocksource0/current_clocksource
  echo "== memory"; free -m
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)|Hypervisor|Thread|Core|L2|L3' "$OUT/machine.txt"

export BENCH_COMMIT; BENCH_COMMIT=$(git rev-parse HEAD)
echo "commit $BENCH_COMMIT"
T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --bin membench > "$OUT/build-log.txt" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/build-log.txt"; exit 100; }
CARGO_TARGET_DIR=$T cargo test --release --bin membench > "$OUT/bench-tests.txt" 2>&1 \
  || { echo "the bench's tests failed"; tail -n 40 "$OUT/bench-tests.txt"; exit 101; }
grep -E '^test result' "$OUT/bench-tests.txt"

echo "load before $(cut -d' ' -f1-3 /proc/loadavg)"
"$T/release/membench" --rounds "$ROUNDS" --json "$OUT/rows.jsonl" > "$OUT/bench-log.txt" 2>&1
rc=$?
echo "bench rc=$rc, load after $(cut -d' ' -f1-3 /proc/loadavg)"
cat "$OUT/bench-log.txt"
python3 -I scripts/membench_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/summary-log.txt" \
  || { echo "summary failed"; cat "$OUT/summary-log.txt"; [ "$rc" -eq 0 ] && rc=1; }
python3 -I scripts/membench_table.py --text "$OUT" 2>&1
exit "$rc"
