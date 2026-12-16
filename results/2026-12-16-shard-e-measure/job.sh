#!/bin/bash
# Why more block-cache shards cost YCSB E: measurement only. One runner job,
# one cell. Run from the repository root on a Linux runner (through
# ~/Projects/bin/offload), with $OUT the folder the runner uploads.
# prediction.md in this directory says why and how it is read.
#
# This engine only (no RocksDB arm), built once with the cache-stats
# feature, so both arms run the same binary and differ only in
# --block-cache-shards: s16 (main's 16) and s64 (64, the shard-dose
# candidate). Each run's row records, for its run phase:
#   run.cache_stats  per-shard lookups, hits and inserts by source (point,
#                    scan, compaction, other), evictions, usage, and lock
#                    acquisitions that found the lock held, with the wait;
#   run.client_sched the client threads' on-CPU and run-queue wait
#                    nanoseconds (/proc/thread-self/schedstat).
#
# Cells (CELL=):
#   E8  YCSB E,  8 client threads, 3,000,000 operations
#   E4  YCSB E,  4 client threads (the runner's vCPU count), 3,000,000
#   C8  YCSB C,  8 client threads, 40,000,000 operations
# All: 1,000,000 records of 1000 B loaded fresh for every run, 256 MiB
# block cache, seed 1, the run phase starting on an empty L0
# (--settle-l0-empty). 6 rounds: odd rounds s16 first, even rounds s64.
#
# Every run's row goes to $OUT/rows/<run>.json, its output to
# $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv. The job's exit
# code is the number of runs that failed (a failed build stops it).
set -u
ROUNDS=6
CELL=${CELL:?E8, E4 or C8}
OUT=${OUT:?the folder to keep results in}
case $CELL in
  E8) WL=e; THREADS=8; OPS=3000000 ;;
  E4) WL=e; THREADS=4; OPS=3000000 ;;
  C8) WL=c; THREADS=8; OPS=40000000 ;;
  *) echo "CELL must be E8, E4 or C8" >&2; exit 102 ;;
esac
mkdir -p "$OUT/rows" "$OUT/logs"
echo "$CELL $WL $THREADS $OPS" > "$OUT/cell.txt"
{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== schedstats"; cat /proc/sys/kernel/sched_schedstats 2>&1
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"

export BENCH_COMMIT; BENCH_COMMIT=$(git rev-parse HEAD)
echo "commit $BENCH_COMMIT, cell $CELL ($WL, $THREADS threads, $OPS ops), rounds $ROUNDS"
T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --features cache-stats --bin ycsb > "$OUT/logs/build.log" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/logs/build.log"; exit 100; }
CARGO_TARGET_DIR=$T cargo test --release --features cache-stats --lib cache:: > "$OUT/logs/cache-tests.log" 2>&1 \
  || { echo "the cache tests failed"; tail -n 30 "$OUT/logs/cache-tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/cache-tests.log"
Y=$T/release/ycsb

printf 'run\tround\tfirst\tarm\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for rd in $(seq 1 "$ROUNDS"); do
  if [ $((rd % 2)) -eq 1 ]; then order="16 64"; first=s16; else order="64 16"; first=s64; fi
  for sh in $order; do
    name="r$rd-$first-s$sh-$CELL"
    rm -rf d
    load=$(cut -d' ' -f1-3 /proc/loadavg)
    t0=$(date +%s)
    timeout 900 "$Y" --engine lsm --workload "$WL" --records 1000000 --ops "$OPS" --threads "$THREADS" \
      --seed 1 --settle-l0-empty --block-cache-shards "$sh" --dir d --json "$OUT/rows/$name.json" \
      > "$OUT/logs/$name.log" 2>&1
    rc=$?
    [ "$rc" -eq 0 ] || failed=$((failed + 1))
    printf '%s\t%s\t%s\ts%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$sh" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
  done
  echo "round $rd ($order) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg)"
done
rm -rf d
python3 -I scripts/shard_measure_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.log" \
  || { echo "summary failed"; cat "$OUT/logs/summary.log"; failed=$((failed + 1)); }
python3 -I scripts/shard_measure_table.py --text "$OUT" 2>&1 | head -n 40
echo "failed runs: $failed"
exit "$failed"
