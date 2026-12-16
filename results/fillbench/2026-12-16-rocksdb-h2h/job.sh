#!/bin/bash
# This engine against RocksDB on main, in the README's configuration: one
# runner job. Run from the repository root on a Linux runner (through
# ~/Projects/bin/offload), with $OUT the folder the runner uploads.
# prediction.md in this directory says what is run, why, and how it is
# scored.
#
# CELLS picks the cells (one job runs the 100 B fills, another the 1000 B
# fills and YCSB A and B, so each job stays near 20 minutes):
#   S1 fillseq,    8,000,000 records of 100 B
#   R1 fillrandom, 8,000,000 records of 100 B
#   S2 fillseq,    1,000,000 records of 1000 B
#   R2 fillrandom, 1,000,000 records of 1000 B
#   A  YCSB A, 1,000,000 records of 1000 B, 1,000,000 operations
#   B  YCSB B, the same
# All with 8 client threads. YCSB starts its run phase on an empty L0 for
# both engines (--settle-l0-empty). Engines: o RocksDB with its statistics
# off, l this engine, both from this commit's harness.
#
# Every run's row goes to $OUT/rows/<run>.json, its output to
# $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv, whether it passed
# or not. The job's exit code is the number of runs that failed (the build
# and the bench's own tests failing stop it at once).
set -u
ROUNDS=${ROUNDS:-4}
CELLS=${CELLS:?S1 R1, or S2 R2 A B}
OUT=${OUT:?the folder to keep results in}
mkdir -p "$OUT/rows" "$OUT/logs"

{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== clocksource"; cat /sys/devices/system/clocksource/clocksource0/current_clocksource
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)|Hypervisor|Thread|Core' "$OUT/machine.txt"
echo "$CELLS" > "$OUT/cells.txt"

export BENCH_COMMIT; BENCH_COMMIT=$(git rev-parse HEAD)
echo "commit $BENCH_COMMIT, cells $CELLS, rounds $ROUNDS"
T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --features rocksdb-bench --bin ycsb > "$OUT/logs/build.log" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/logs/build.log"; exit 100; }
# The harness's own tests, RocksDB's side included (CI does not build it).
CARGO_TARGET_DIR=$T cargo test --release --features rocksdb-bench --bin ycsb > "$OUT/logs/bench-tests.log" 2>&1 \
  || { echo "the bench's tests failed"; tail -n 40 "$OUT/logs/bench-tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/bench-tests.log"
Y=$T/release/ycsb

cell() {
  case $1 in
    S1) echo "--workload fillseq --records 8000000 --value-size 100" ;;
    R1) echo "--workload fillrandom --records 8000000 --value-size 100" ;;
    S2) echo "--workload fillseq --records 1000000 --value-size 1000" ;;
    R2) echo "--workload fillrandom --records 1000000 --value-size 1000" ;;
    A) echo "--workload a --settle-l0-empty" ;;
    B) echo "--workload b --settle-l0-empty" ;;
    *) echo "unknown cell $1" >&2; exit 102 ;;
  esac
}
engine() { case $1 in o) echo "--engine rocksdb --rocksdb-stats off" ;; l) echo "--engine lsm" ;; esac; }
for c in $CELLS; do cell "$c" > /dev/null || exit 102; done

printf 'run\tround\tfirst\tengine\tcell\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for rd in $(seq 1 "$ROUNDS"); do
  # Odd rounds run RocksDB first in every cell, even rounds this engine.
  if [ $((rd % 2)) -eq 1 ]; then order="o l"; first=o; else order="l o"; first=l; fi
  for c in $CELLS; do
    for e in $order; do
      name="r$rd-$first-$e-$c"
      rm -rf d
      load=$(cut -d' ' -f1-3 /proc/loadavg)
      t0=$(date +%s)
      # shellcheck disable=SC2046
      timeout 900 "$Y" $(engine "$e") $(cell "$c") --threads 8 --seed 1 \
        --dir d --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
      rc=$?
      [ "$rc" -eq 0 ] || failed=$((failed + 1))
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$e" "$c" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
    done
  done
  echo "round $rd ($order) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg)"
done
rm -rf d
python3 -I scripts/h2h_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.log" \
  || { echo "summary failed"; cat "$OUT/logs/summary.log"; failed=$((failed + 1)); }
python3 -I scripts/h2h_table.py --text "$OUT" 2>&1 | head -n 40
echo "failed runs: $failed"
exit "$failed"
