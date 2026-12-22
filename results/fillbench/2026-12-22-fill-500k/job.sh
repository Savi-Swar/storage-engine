#!/bin/bash
# The scored A/B for the 500k writes/s row (prediction.md in this
# directory). One runner job, run from the repository root at C's commit
# through ~/Projects/bin/offload -L (ubuntu-latest, 4 vCPUs), with $OUT the
# folder the runner uploads and B_SHA the full SHA of main to compare with.
#
# Builds: B = B_SHA, C = this checkout's HEAD, both `cargo build --release
# --bin ycsb` with no RUSTFLAGS and no features.
#
# Cells, 8 client threads, seed 1, every other setting at ycsb's defaults
# (64 MiB memtable, 1 compaction thread, 256 MiB cache, WAL written with
# write(2) per write group, no fsync, no compression):
#   R fillrandom, 8,000,000 records, 100 B values (the scored cell)
#   S fillseq,    8,000,000 records, 100 B values (a guard, not the target)
# ROUNDS rounds (default 6). Odd rounds run B first in each cell, even
# rounds C first. Then TROUNDS timed rounds (default 2, same alternation) of
# R with --time-write-path, for the serial split only; their rates are not
# scored.
#
# Each run's row goes to $OUT/rows/<run>.json and its output to
# $OUT/logs/<run>.log; $OUT/runs.tsv gets one line per run whatever its exit
# code. The job's exit code is the number of runs that failed (a build or
# test failure stops it at once).
set -u
ROUNDS=${ROUNDS:-6}
TROUNDS=${TROUNDS:-2}
OUT=${OUT:?the folder to keep results in}
B_SHA=${B_SHA:?the full SHA of main}
mkdir -p "$OUT/rows" "$OUT/logs"
C_SHA=$(git rev-parse HEAD)
echo "B $B_SHA" > "$OUT/builds.txt"; echo "C $C_SHA" >> "$OUT/builds.txt"
{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"
[ "$(nproc)" = 4 ] || echo "WARNING: nproc is $(nproc), not 4"

git fetch -q origin "$B_SHA" 2>/dev/null || git fetch -q --unshallow origin 2>/dev/null
git worktree add -q ../b "$B_SHA" || { echo "no worktree for B"; exit 100; }
(cd ../b && CARGO_TARGET_DIR=$PWD/../tb cargo build --release --bin ycsb) > "$OUT/logs/build-b.log" 2>&1 \
  || { echo "B build failed"; tail -n 30 "$OUT/logs/build-b.log"; exit 100; }
CARGO_TARGET_DIR=$PWD/../tc cargo build --release --bin ycsb > "$OUT/logs/build-c.log" 2>&1 \
  || { echo "C build failed"; tail -n 30 "$OUT/logs/build-c.log"; exit 100; }
# C's own write-path and memtable tests on this runner, before any timing.
CARGO_TARGET_DIR=$PWD/../tc cargo test --release --lib -- memtable handoff write_path > "$OUT/logs/c-tests.log" 2>&1 \
  || { echo "C's tests failed"; tail -n 40 "$OUT/logs/c-tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/c-tests.log"

bin() { case $1 in b) echo "$PWD/../tb/release/ycsb" ;; c) echo "$PWD/../tc/release/ycsb" ;; esac; }
sha() { case $1 in b) echo "$B_SHA" ;; c) echo "$C_SHA" ;; esac; }
cell() {
  case $1 in
    R) echo "--workload fillrandom --records 8000000 --value-size 100" ;;
    S) echo "--workload fillseq --records 8000000 --value-size 100" ;;
  esac
}

printf 'run\tround\tfirst\tbuild\tcell\ttimed\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
one() { # round first build cell timed
  local rd=$1 first=$2 b=$3 c=$4 timed=$5 name extra=""
  name="r$rd-$first-$b-$c"; [ "$timed" = 1 ] && { name="t$name"; extra="--time-write-path"; }
  rm -rf d
  local load t0 rc
  load=$(cut -d' ' -f1-3 /proc/loadavg); t0=$(date +%s)
  # shellcheck disable=SC2046
  BENCH_COMMIT=$(sha "$b") timeout 900 "$(bin "$b")" --engine lsm $(cell "$c") --threads 8 --seed 1 $extra \
    --dir d --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
  rc=$?
  [ "$rc" -eq 0 ] || failed=$((failed + 1))
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$b" "$c" "$timed" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
  echo "$name rc=$rc $(grep -h -m1 'writes/s' "$OUT/logs/$name.log")"
}
for rd in $(seq 1 "$ROUNDS"); do
  if [ $((rd % 2)) -eq 1 ]; then order="b c"; first=b; else order="c b"; first=c; fi
  for c in R S; do for b in $order; do one "$rd" "$first" "$b" "$c" 0; done; done
done
for rd in $(seq 1 "$TROUNDS"); do
  if [ $((rd % 2)) -eq 1 ]; then order="b c"; first=b; else order="c b"; first=c; fi
  for b in $order; do one "$rd" "$first" "$b" R 1; done
done
rm -rf d
echo "failed runs: $failed"
exit "$failed"
