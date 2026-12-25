#!/bin/bash
# One scored job for the amplification row's retry (prediction.md in this
# directory). Run from the repository root at the commit named in
# prediction.md, through ~/Projects/bin/offload without -L (ubuntu-24.04,
# 4 vCPUs), with:
#   OUT  the folder the runner uploads
#   WL   the workload, a or f
#   JOB  the job index, 1 to 6; it is the seed of every run in the job and
#        sets the order of the configurations
#
# Builds ycsb with the RocksDB feature, RocksDB's CRC32C in hardware
# (docs/rocksdb-build-audit.md), runs the harness's own tests, then runs the
# 5 configurations at 10,000,000 run-phase operations and then the same 5
# at 1,000,000, each from a fresh load in a fresh directory, all with
# --settle-after-run. Configuration order is cyclic, starting at
# configuration (JOB - 1) mod 5 of: 1 thread round-robin, 1 thread
# min-overlap, 4 threads round-robin, 4 threads min-overlap, RocksDB with
# statistics off. The same order is used at both sizes.
#
# Each run's JSON line goes to $OUT/rows/<size>-<config>.json as soon as the
# run ends, its output to $OUT/logs/, and one line to $OUT/runs.tsv whatever
# its exit code (with /proc/loadavg read just before it). The job's exit
# code is the number of runs that failed; a build or test failure stops it
# with 100 or 101 before any run.
#
# This is the Dec 23 job (../2026-12-23-scored/job.sh) with two changes: the
# engine commit below, and this header. The runs, their flags and their
# order are the same.
set -u
OUT=${OUT:?the folder to keep results in}
WL=${WL:?a or f}
JOB=${JOB:?the job index, 1 to 6}
case $WL in a | f) ;; *) echo "WL must be a or f"; exit 102 ;; esac
case $JOB in [1-6]) ;; *) echo "JOB must be 1 to 6"; exit 102 ;; esac
mkdir -p "$OUT/rows" "$OUT/logs"
git rev-parse HEAD > "$OUT/commit.txt"
echo "$WL $JOB" > "$OUT/job.txt"
{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
  echo "== rustc"; rustc -V
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"
[ "$(nproc)" = 4 ] || echo "WARNING: nproc is $(nproc), not 4"

# The engine's source must be the scored commit's (prediction.md, "Code").
ENGINE=1e093d7b79046c2feeef89522e6d3b0273500acb
git fetch -q origin "$ENGINE" 2>/dev/null || git fetch -q --unshallow origin 2>/dev/null
git diff --quiet "$ENGINE" HEAD -- src Cargo.toml Cargo.lock \
  || { echo "engine source differs from $ENGINE"; git diff --stat "$ENGINE" HEAD -- src Cargo.toml Cargo.lock; exit 100; }

export CARGO_TARGET_DIR=$PWD/../tgt
export RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
cargo build --release --features rocksdb-bench --bin ycsb > "$OUT/logs/build.log" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/logs/build.log"; exit 100; }
cargo test --release --features rocksdb-bench --bin ycsb > "$OUT/logs/tests.log" 2>&1 \
  || { echo "harness tests failed"; tail -n 40 "$OUT/logs/tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/tests.log"
BIN=$CARGO_TARGET_DIR/release/ycsb

CONFIGS=("lsm-1-rr" "lsm-1-min" "lsm-4-rr" "lsm-4-min" "rocksdb")
flags() {
  case $1 in
    lsm-1-rr) echo "--engine lsm --compaction-threads 1 --compaction-pick rr" ;;
    lsm-1-min) echo "--engine lsm --compaction-threads 1 --compaction-pick min" ;;
    lsm-4-rr) echo "--engine lsm --compaction-threads 4 --compaction-pick rr" ;;
    lsm-4-min) echo "--engine lsm --compaction-threads 4 --compaction-pick min" ;;
    rocksdb) echo "--engine rocksdb --rocksdb-stats off" ;;
  esac
}
printf 'size\tconfig\tposition\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for size in 10000000 1000000; do
  for pos in 0 1 2 3 4; do
    cfg=${CONFIGS[$(((JOB - 1 + pos) % 5))]}
    name=$size-$cfg
    rm -rf ../work
    load=$(cut -d' ' -f1-3 /proc/loadavg); t0=$(date +%s)
    echo "== $name position $pos load $load"
    # shellcheck disable=SC2046
    "$BIN" $(flags "$cfg") --workload "$WL" --records 1000000 --value-size 1000 \
      --threads 8 --ops "$size" --seed "$JOB" --settle-after-run \
      --dir ../work --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
    rc=$?
    [ "$rc" = 0 ] || { failed=$((failed + 1)); echo "run $name failed: rc $rc"; tail -n 20 "$OUT/logs/$name.log"; }
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$size" "$cfg" "$pos" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
  done
done
rm -rf ../work
echo "failed runs: $failed"
exit "$failed"
