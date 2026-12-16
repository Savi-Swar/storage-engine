#!/bin/bash
# Spin-then-park group-commit handoff against reads and synced writes:
# one runner job (prediction-reads.md). B is the engine at BASE (main),
# C the commit checked out. Both binaries are built from C's harness
# (src/bin/ycsb.rs), so the engines are the only difference. Run from the
# repository root on a Linux runner (through ~/Projects/bin/offload),
# with $OUT the folder the runner uploads.
#
# Every run's row goes to $OUT/rows/<run>.json as the run finishes, its
# output to $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv. The
# job's exit code is the number of runs that failed (100: build or the
# source check, 101: C's tests).
set -u
BASE=542ae640f13f0ca2f2850f1941946e6ade7b46b8
ROUNDS=${ROUNDS:-6}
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
# The engines may differ; nothing else in src/ may, once B has C's harness.
git diff --name-only "$BASE" HEAD -- src > "$OUT/src-diff.txt"
cat "$OUT/src-diff.txt"
[ "$(sort "$OUT/src-diff.txt" | tr '\n' ' ')" = "src/bin/ycsb.rs src/db.rs src/rt.rs " ] \
  || { echo "unexpected source difference"; exit 100; }
cp src/bin/ycsb.rs ../base/src/bin/ycsb.rs
(cd ../base && CARGO_TARGET_DIR=$T/b cargo build --release --bin ycsb) > "$OUT/logs/build-b.log" 2>&1 || build_failed
CARGO_TARGET_DIR=$T/c cargo build --release --bin ycsb > "$OUT/logs/build-c.log" 2>&1 || build_failed
CARGO_TARGET_DIR=$T/c cargo test --release --lib -- handoff > "$OUT/logs/tests-c.log" 2>&1 \
  || { echo "C's tests failed"; tail -n 40 "$OUT/logs/tests-c.log"; exit 101; }
CARGO_TARGET_DIR=$T/c cargo test --release --bin ycsb -- sync_is_off > "$OUT/logs/tests-c-sync.log" 2>&1 \
  || { echo "C's harness test failed"; tail -n 40 "$OUT/logs/tests-c-sync.log"; exit 101; }
grep -E '^test result' "$OUT/logs/tests-c.log" "$OUT/logs/tests-c-sync.log"

# Cells: A and B are YCSB A and B in the README's configuration; Y is a
# synced fillrandom, write path timed.
cell() {
  case $1 in
    A) echo "--workload a --settle-l0-empty" ;;
    B) echo "--workload b --settle-l0-empty" ;;
    Y) echo "--workload fillrandom --sync --records 50000 --value-size 100 --time-write-path" ;;
  esac
}

printf 'run\tround\tfirst\tbin\tcell\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for rd in $(seq 1 "$ROUNDS"); do
  # Odd rounds run B first in every cell, even rounds C.
  if [ $((rd % 2)) -eq 1 ]; then order="b c"; first=b; else order="c b"; first=c; fi
  for c in A B Y; do
    for b in $order; do
      name="r$rd-$first-$b-$c"
      rm -rf d
      load=$(cut -d' ' -f1-3 /proc/loadavg)
      t0=$(date +%s)
      # shellcheck disable=SC2046
      timeout 600 "$T/$b/release/ycsb" --engine lsm $(cell "$c") --threads 8 --seed 1 \
        --dir d --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
      rc=$?
      [ "$rc" -eq 0 ] || failed=$((failed + 1))
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$b" "$c" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
    done
  done
  echo "round $rd ($order) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg)"
done
rm -rf d
python3 -I scripts/spin_reads_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.log" \
  || { echo "summary failed"; cat "$OUT/logs/summary.log"; failed=$((failed + 1)); }
python3 -I scripts/spin_reads_table.py --text "$OUT" 2>&1 | head -n 30
echo "failed runs: $failed"
exit "$failed"
