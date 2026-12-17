#!/bin/bash
# YCSB A, E or F against RocksDB at 4 client threads (= the runner's vCPUs)
# and at 8, on the same runner: as ../2026-12-16-bd-at-vcpus/job.sh for B
# and D. W=A runs cells A4 and A8, W=E cells E4 and E8, W=F cells F4 and F8,
# both cells in every job. Run from the repository root on a Linux runner
# (through ~/Projects/bin/offload, -t 90), with $OUT the folder the runner
# uploads. prediction.md in this directory says why and how it is scored.
#
# Everything but the workload and the operation count is the B and D job's:
# main's code (16 block-cache shards), both engines built with
#   RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq",
# the job stops unless RocksDB's own LOG reports hardware CRC32C and unless
# nproc is 4, 1,000,000 records of 1000 B loaded fresh for every run, seed
# 1, each run phase starting on an empty L0 (--settle-l0-empty), RocksDB's
# statistics off, 6 rounds (odd rounds run RocksDB first, even rounds this
# engine; rounds 1, 2, 5 and 6 run the 4-thread cell first, rounds 3 and 4
# the 8-thread cell). $OUT/ops.txt records the operation count for
# scripts/h2h_aef_table.py.
#
# Operations per run phase: A 17,000,000, F 17,000,000, E 4,000,000 (the
# B and D job ran 40,000,000). They are sized for run phases of 30 to 60 s
# at 4 threads, from the one runner with both engines at 4 threads on these
# workloads: calibration.tsv in this directory (offload run 49955781799,
# main ae63550, EPYC 9V74, one run per cell).
#   A4 there: this engine 293,089 ops/s, RocksDB 285,391 -> 58.0 and 59.6 s
#   F4 there: this engine 291,296 ops/s, RocksDB 315,255 -> 58.4 and 53.9 s
#   E4 there: this engine  96,445 ops/s, RocksDB  71,150 -> 41.5 and 56.2 s
# A run phase stays at 30 s or more up to 566,666 ops/s on A and F and
# 133,333 ops/s on E. The fastest single committed runs on a runner, all at
# 8 threads with 1,000,000 operations (run phases of 2 to 15 s):
#   A: 515,244 ops/s, this engine on the Xeon 6975P-C
#      (../fillbench/2026-12-16-spin-handoff/runner-reads/49726737812);
#      RocksDB's fastest is 355,670, with hardware CRC32C on the same CPU
#      (../fillbench/2026-12-16-rocksdb-h2h-hwcrc/runner/49752005139);
#   F: 333,892 (this engine, CPU not recorded,
#      ../compaction/2026-12-08-linux/paired-1) and 277,296 (RocksDB,
#      software CRC32C, Xeon 6975P-C, ../compaction/2026-12-10-offtree/runner);
#   E: 110,631 (this engine, EPYC 9V45,
#      ../compaction/2026-12-10-pick-ab/runner) and 64,824 (RocksDB,
#      software CRC32C, Xeon Platinum 8573C,
#      ../2026-12-11-std-mutex/runner-tail).
# E at 4 threads, this engine only, 3,000,000 operations: 83,233 to 89,450
# ops/s on the Xeon 6975P-C and 75,064 to 77,893 on the EPYC 7763, with 16
# shards (../2026-12-16-shard-e-measure/runner/49812653828 and
# 49812748295).
# No committed run has A or F at 4 threads, or RocksDB's E at 4 threads or
# with hardware CRC32C, on a runner: hence the calibration.
#
# How long a job takes, from the calibration's run phases scaled to these
# counts, its 19 s of load and settle around each run phase and 7 minutes of
# build, tests and probe (the B and D jobs: 383 to 435 s): about 42 minutes
# for A, 42 for F and 34 for E on the EPYC 9V74. On the slowest runner in
# committed data, the EPYC 7763 (8 threads, 10,000,000 operations,
# software CRC32C: A 114,046 ops/s for RocksDB and 216,551 for this engine,
# F 104,254 and 202,884, ../compaction/2026-12-10-linux-statsoff/runner),
# and assuming 4 threads are no faster there than 8: about 60 minutes for
# A and 64 for F.
#
# Disk. Each run starts from an empty directory (rm -rf d) and the bench
# removes its database when it ends, so only one database exists at a time.
# A and F overwrite the 1,000,000 loaded records and E adds 200,000. In the
# calibration (10,000,000 operations of A and F, 3,000,000 of E) the
# database directory peaked at 2,322 MiB, sampled every 2 s. The largest
# committed end-of-run size of an A, E or F run on a runner is
# 2,432,666,734 B (10,000,000 operations of A,
# ../compaction/2026-12-08-linux/paired-3/base). The most such a run wrote
# in total, load and compaction included, is 21,155,135,488 B (this engine,
# 10,000,000 operations of A, EPYC 7763,
# ../compaction/2026-12-10-linux-statsoff/runner); at 17,000,000 operations
# that is under 36 GB even if no file were ever deleted. The 4-vCPU runners
# of the Dec 16 jobs had 85 to 88 GB free. The job stops (107) unless
# MIN_FREE_GB is free at its start, and a run is not started, and counts as
# failed with rc 107, when less is free before it. Free disk before every
# run is in runs.tsv.
#
# Every run's row goes to $OUT/rows/<run>.json, its output to
# $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv, whether it passed
# or not. The job's exit code is the number of runs that failed (the build,
# the bench's own tests or the probe failing stop it at once, as does a
# RocksDB that does not report hardware CRC32C).
set -u
ROUNDS=6
W=${W:?A, E or F}
case $W in
  A) OPS=17000000 ;;
  E) OPS=4000000 ;;
  F) OPS=17000000 ;;
  *) echo "W must be A, E or F" >&2; exit 102 ;;
esac
CELLS="${W}4 ${W}8"
# The job stops unless this much disk is free, and a run is not started (rc
# 107 in runs.tsv) with less free before it.
MIN_FREE_GB=40
BUILD=hwcrc
OUT=${OUT:?the folder to keep results in}
mkdir -p "$OUT/rows" "$OUT/logs" "$OUT/rocksdb"
export RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
echo "$BUILD ${RUSTFLAGS:-}" > "$OUT/build.txt"
# cc prints each compiler command into the build script's output.
export CC_ENABLE_DEBUG_OUTPUT=1

{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== clocksource"; cat /sys/devices/system/clocksource/clocksource0/current_clocksource
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)|Hypervisor|Thread|Core' "$OUT/machine.txt"
# The 4-thread cell is "threads = vCPUs" only on a 4-vCPU runner.
[ "$(nproc)" = 4 ] || { echo "nproc is $(nproc), not 4"; exit 106; }
free_gb() { df -P -BG . | awk 'NR == 2 { sub("G", "", $4); print $4 }'; }
echo "free disk $(free_gb) GB"
[ "$(free_gb)" -ge "$MIN_FREE_GB" ] || { echo "only $(free_gb) GB of disk free, under $MIN_FREE_GB"; exit 107; }
echo "$CELLS" > "$OUT/cells.txt"
echo "$OPS" > "$OUT/ops.txt"

export BENCH_COMMIT; BENCH_COMMIT=$(git rev-parse HEAD)
echo "commit $BENCH_COMMIT, cells $CELLS, rounds $ROUNDS, ops $OPS"
T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --features rocksdb-bench --bin ycsb > "$OUT/logs/build.log" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/logs/build.log"; exit 100; }
{
  echo "== c++"; c++ --version | head -n 1
  echo "== rustc"; rustc --version
  echo "== RUSTFLAGS"; echo "${RUSTFLAGS:-}"
  echo "== crc32c.cc"; grep -h -m1 'util/crc32c.cc' "$T"/release/build/librocksdb-sys-*/output
} > "$OUT/rocksdb/compile.txt" 2>&1
grep -q 'util/crc32c.cc' "$OUT/rocksdb/compile.txt" || echo "no crc32c.cc compile line in cc's output"
# The harness's own tests, RocksDB's side included (CI does not build it).
CARGO_TARGET_DIR=$T cargo test --release --features rocksdb-bench --bin ycsb > "$OUT/logs/bench-tests.log" 2>&1 \
  || { echo "the bench's tests failed"; tail -n 40 "$OUT/logs/bench-tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/bench-tests.log"
Y=$T/release/ycsb

# What RocksDB says about this build and its options, from one small kept
# database (not a measurement).
rm -rf p
"$Y" --engine rocksdb --rocksdb-stats off --workload fillseq --records 10000 \
  --value-size 100 --threads 1 --seed 1 --dir p --keep --json "$OUT/rocksdb/probe-row.json" \
  > "$OUT/logs/probe.log" 2>&1 || { echo "probe failed"; tail -n 20 "$OUT/logs/probe.log"; exit 104; }
grep -E 'RocksDB version|Fast CRC32|Compression algorithms|Options\.(compression|bottommost_compression|max_background_jobs|use_fsync|manual_wal_flush|wal_bytes_per_sync|bytes_per_sync|paranoid_checks|verify_sst_unique_id_in_manifest)|checksum:|block_cache:|filter_policy:|block_size:|whole_key_filtering:' \
  p/rocksdb-fillseq/LOG > "$OUT/rocksdb/log-lines.txt"
grep -q 'Fast CRC32' "$OUT/rocksdb/log-lines.txt" || { echo "RocksDB's LOG has no Fast CRC32 line"; exit 105; }
if ! grep -q 'Fast CRC32 supported: Supported on x86' "$OUT/rocksdb/log-lines.txt"; then
  echo "RocksDB was built without its hardware CRC32C"; exit 105
fi
cp p/rocksdb-fillseq/OPTIONS-* "$OUT/rocksdb/" 2>/dev/null
for f in "$OUT"/rocksdb/OPTIONS-*; do [ -e "$f" ] && mv "$f" "$f.txt"; done
rm -rf p
cat "$OUT/rocksdb/compile.txt" "$OUT/rocksdb/log-lines.txt" | grep -E 'c\+\+|Fast CRC32|RUSTFLAGS' -A1 | head -n 12

cell() {
  case $1 in
    A4) echo "--workload a --ops $OPS --settle-l0-empty --threads 4" ;;
    A8) echo "--workload a --ops $OPS --settle-l0-empty --threads 8" ;;
    E4) echo "--workload e --ops $OPS --settle-l0-empty --threads 4" ;;
    E8) echo "--workload e --ops $OPS --settle-l0-empty --threads 8" ;;
    F4) echo "--workload f --ops $OPS --settle-l0-empty --threads 4" ;;
    F8) echo "--workload f --ops $OPS --settle-l0-empty --threads 8" ;;
    *) echo "unknown cell $1" >&2; exit 102 ;;
  esac
}
engine() { case $1 in o) echo "--engine rocksdb --rocksdb-stats off" ;; l) echo "--engine lsm" ;; esac; }
for c in $CELLS; do cell "$c" > /dev/null || exit 102; done

printf 'run\tround\tfirst\tengine\tcell\trc\tstart\tsecs\tload_before\tfree_gb_before\n' > "$OUT/runs.tsv"
failed=0
for rd in $(seq 1 "$ROUNDS"); do
  # Odd rounds run RocksDB first in every cell, even rounds this engine.
  if [ $((rd % 2)) -eq 1 ]; then order="o l"; first=o; else order="l o"; first=l; fi
  case $rd in 3|4) cells="${W}8 ${W}4" ;; *) cells="${W}4 ${W}8" ;; esac
  for c in $cells; do
    for e in $order; do
      name="r$rd-$first-$e-$c"
      rm -rf d
      load=$(cut -d' ' -f1-3 /proc/loadavg)
      free=$(free_gb)
      t0=$(date +%s)
      if [ "$free" -ge "$MIN_FREE_GB" ]; then
        # shellcheck disable=SC2046
        timeout 900 "$Y" $(engine "$e") $(cell "$c") --seed 1 \
          --dir d --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
        rc=$?
      else
        echo "not run: $free GB of disk free, under $MIN_FREE_GB" > "$OUT/logs/$name.log"
        rc=107
      fi
      [ "$rc" -eq 0 ] || failed=$((failed + 1))
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$e" "$c" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" "$free" >> "$OUT/runs.tsv"
    done
  done
  echo "round $rd ($order; $cells) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg), free disk $(free_gb) GB"
done
rm -rf d
python3 -I scripts/h2h_aef_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.log" \
  || { echo "summary failed"; cat "$OUT/logs/summary.log"; failed=$((failed + 1)); }
python3 -I scripts/h2h_aef_table.py --text "$OUT" 2>&1 | head -n 40
echo "failed runs: $failed"
exit "$failed"
