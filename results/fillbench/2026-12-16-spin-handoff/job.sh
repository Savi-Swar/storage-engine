#!/bin/bash
# Spin-then-park group-commit handoff, A/B in the fill with the write
# path timed: one
# runner job. B is the engine before the change (BASE below), C the
# commit checked out. Run from the repository root on a Linux runner
# (through ~/Projects/bin/offload), with $OUT the folder the runner
# uploads. prediction.md in this directory says what is run and why.
#
# Every run's row goes to $OUT/rows/<run>.json as the run finishes, its
# output to $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv. The
# job's exit code is the number of runs that failed (100: build, 101:
# C's tests).
set -u
BASE=542ae640f13f0ca2f2850f1941946e6ade7b46b8
ROUNDS=${ROUNDS:-4}
RECORDS=${RECORDS:-4000000}
OUT=${OUT:?the folder to keep results in}
mkdir -p "$OUT/rows" "$OUT/logs"

{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"

export BENCH_COMMIT; BENCH_COMMIT=$(git rev-parse HEAD)
echo "C $BENCH_COMMIT, B $BASE"
T=$PWD/../tgt
build_failed() { echo "build failed"; tail -n 30 "$OUT"/logs/build-*.log; exit 100; }
rm -rf ../base
git worktree add -q --detach ../base "$BASE" || build_failed
(cd ../base && CARGO_TARGET_DIR=$T/b cargo build --release --bin ycsb) > "$OUT/logs/build-b.log" 2>&1 || build_failed
CARGO_TARGET_DIR=$T/c cargo build --release --bin ycsb > "$OUT/logs/build-c.log" 2>&1 || build_failed
CARGO_TARGET_DIR=$T/c cargo test --release --lib -- write_path_timing handoff > "$OUT/logs/tests-c.log" 2>&1 \
  || { echo "C's tests failed"; tail -n 40 "$OUT/logs/tests-c.log"; exit 101; }
CARGO_TARGET_DIR=$T/c cargo test --release --test crash_recovery --test db_basic > "$OUT/logs/tests-c-crash.log" 2>&1 \
  || { echo "C's crash and basic tests failed"; tail -n 40 "$OUT/logs/tests-c-crash.log"; exit 101; }
grep -E '^test result' "$OUT/logs/tests-c.log" "$OUT/logs/tests-c-crash.log"

# Cells: R fillrandom, Rt fillrandom timed (--time-write-path), S fillseq.
cell() { case $1 in R) echo "--workload fillrandom";; Rt) echo "--workload fillrandom --time-write-path";; S) echo "--workload fillseq";; esac; }

printf 'run\tround\tfirst\tbin\tcell\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for rd in $(seq 1 "$ROUNDS"); do
  # Odd rounds run B first in every cell, even rounds C.
  if [ $((rd % 2)) -eq 1 ]; then order="b c"; first=b; else order="c b"; first=c; fi
  for c in R Rt S; do
    for b in $order; do
      name="r$rd-$first-$b-$c"
      rm -rf d
      load=$(cut -d' ' -f1-3 /proc/loadavg)
      t0=$(date +%s)
      # shellcheck disable=SC2046
      "$T/$b/release/ycsb" --engine lsm $(cell "$c") --records "$RECORDS" --value-size 100 --threads 8 --seed 1 \
        --dir d --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
      rc=$?
      [ "$rc" -eq 0 ] || failed=$((failed + 1))
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$b" "$c" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
    done
  done
  echo "round $rd ($order) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg)"
done
rm -rf d
python3 -I scripts/spin_fill_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.log" \
  || { echo "summary failed"; cat "$OUT/logs/summary.log"; failed=$((failed + 1)); }
python3 -I scripts/spin_fill_table.py --text "$OUT" 2>&1 | head -n 30
echo "failed runs: $failed"
exit "$failed"
