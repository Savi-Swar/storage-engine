#!/bin/bash
# Where this engine's serial write path spends its time: one runner job.
# Run from the repository root on a Linux runner (through
# ~/Projects/bin/offload), with $OUT the folder the runner uploads.
# plan.md in this directory says what is run and how the result is read.
#
# Every run's row goes to $OUT/rows/<run>.json as the run finishes, its
# output to $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv. The
# job's exit code is the number of runs that failed (100: build, 101: tests).
set -u
ROUNDS=${ROUNDS:-3}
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
CARGO_TARGET_DIR=$T cargo build --release --bin ycsb > "$OUT/logs/build.log" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/logs/build.log"; exit 100; }
CARGO_TARGET_DIR=$T cargo test --release --lib write_path_timing > "$OUT/logs/tests.log" 2>&1 \
  || { echo "the timing tests failed"; tail -n 40 "$OUT/logs/tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/tests.log"
Y=$T/release/ycsb

# Cells: R fillrandom, N fillrandom with no compaction, S fillseq.
# Arms: t timed (--time-write-path), u untimed (the timers' own cost).
cell() { case $1 in R) echo "--workload fillrandom";; N) echo "--workload fillrandom --no-compaction";; S) echo "--workload fillseq";; esac; }
arm() { case $1 in t) echo "--time-write-path";; u) echo "";; esac; }

printf 'run\tround\tfirst\tarm\tcell\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for rd in $(seq 1 "$ROUNDS"); do
  # Odd rounds run the timed arm first in every cell, even rounds untimed.
  if [ $((rd % 2)) -eq 1 ]; then order="t u"; first=t; else order="u t"; first=u; fi
  for c in R N S; do
    for a in $order; do
      name="r$rd-$first-$a-$c"
      rm -rf d
      load=$(cut -d' ' -f1-3 /proc/loadavg)
      t0=$(date +%s)
      # shellcheck disable=SC2046
      "$Y" --engine lsm $(cell "$c") $(arm "$a") --records "$RECORDS" --value-size 100 --threads 8 --seed 1 \
        --dir d --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
      rc=$?
      [ "$rc" -eq 0 ] || failed=$((failed + 1))
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$a" "$c" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
    done
  done
  echo "round $rd ($order) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg)"
done
rm -rf d
python3 -I scripts/write_path_split.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.log" \
  || { echo "summary failed"; cat "$OUT/logs/summary.log"; failed=$((failed + 1)); }
python3 -I scripts/write_path_split.py --text "$OUT" 2>&1 | head -n 40
echo "failed runs: $failed"
exit "$failed"
