#!/bin/bash
# The fillrandom gap, split: one runner job. Run from the repository root on
# a Linux runner (through ~/Projects/bin/offload), with $OUT the folder the
# runner uploads. prediction.md in this directory says what is run and why.
#
# Every run's row goes to $OUT/rows/<run>.json, its output to
# $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv, whether it passed
# or not. The job's exit code is the number of runs that failed (the build
# and the bench's own tests failing stop it at once).
set -u
ROUNDS=${ROUNDS:-6}
RECORDS=${RECORDS:-4000000}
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

export BENCH_COMMIT; BENCH_COMMIT=$(git rev-parse HEAD)
echo "commit $BENCH_COMMIT"
T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --features rocksdb-bench --bin ycsb > "$OUT/logs/build.log" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/logs/build.log"; exit 100; }
# The new flag and the CPU split, on this machine and against RocksDB too
# (CI does not build RocksDB).
CARGO_TARGET_DIR=$T cargo test --release --features rocksdb-bench --bin ycsb > "$OUT/logs/bench-tests.log" 2>&1 \
  || { echo "the bench's tests failed"; tail -n 40 "$OUT/logs/bench-tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/bench-tests.log"
Y=$T/release/ycsb

# Cells: R fillrandom, N fillrandom with no compaction, S fillseq.
# Engines: o RocksDB with its statistics off, l this engine.
cell() { case $1 in R) echo "--workload fillrandom";; N) echo "--workload fillrandom --no-compaction";; S) echo "--workload fillseq";; esac; }
engine() { case $1 in o) echo "--engine rocksdb --rocksdb-stats off";; l) echo "--engine lsm";; esac; }

printf 'run\tround\tfirst\tengine\tcell\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for rd in $(seq 1 "$ROUNDS"); do
  # Odd rounds run RocksDB first in every cell, even rounds this engine.
  if [ $((rd % 2)) -eq 1 ]; then order="o l"; first=o; else order="l o"; first=l; fi
  for c in R N S; do
    for e in $order; do
      name="r$rd-$first-$e-$c"
      rm -rf d
      load=$(cut -d' ' -f1-3 /proc/loadavg)
      t0=$(date +%s)
      # shellcheck disable=SC2046
      "$Y" $(engine "$e") $(cell "$c") --records "$RECORDS" --value-size 100 --threads 8 --seed 1 \
        --dir d --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
      rc=$?
      [ "$rc" -eq 0 ] || failed=$((failed + 1))
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$e" "$c" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
    done
  done
  echo "round $rd ($order) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg)"
done
rm -rf d
python3 -I scripts/fillgap_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.log" \
  || { echo "summary failed"; cat "$OUT/logs/summary.log"; failed=$((failed + 1)); }
python3 -I scripts/fillgap_table.py --text "$OUT" 2>&1 | head -n 60
echo "failed runs: $failed"
exit "$failed"
