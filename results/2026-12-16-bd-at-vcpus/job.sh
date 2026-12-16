#!/bin/bash
# YCSB B or D against RocksDB at 4 client threads (= the runner's vCPUs)
# and at 8, on the same runner: as ../2026-12-16-c-at-vcpus/job.sh for C.
# W=B runs cells B4 and B8, W=D cells D4 and D8, both cells in every job. Run from the
# repository root on a Linux runner (through ~/Projects/bin/offload), with
# $OUT the folder the runner uploads. prediction.md in this directory says
# why and how it is scored.
#
# As ../2026-12-16-rocksdb-reads-hwcrc-long/job.sh, 40,000,000 operations
# per run phase, main's code (16 block-cache shards). Odd rounds run RocksDB
# first and even rounds this engine; rounds 1, 2, 5 and 6 run the 4-thread
# cell first, rounds 3 and 4 the 8-thread cell. As ../2026-12-16-rocksdb-reads-hwcrc/job.sh: both
# engines built with
#   RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq",
# the job stops unless RocksDB's own LOG reports hardware CRC32C, 1,000,000
# records of 1000 B loaded fresh for every run, seed 1,
# each run phase starting on an empty L0 (--settle-l0-empty), RocksDB's
# statistics off, 6 rounds (odd rounds RocksDB first, even rounds this
# engine). $OUT/ops.txt records the operation count for
# scripts/h2h_reads_table.py.
#
# Every run's row goes to $OUT/rows/<run>.json, its output to
# $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv, whether it passed
# or not. The job's exit code is the number of runs that failed (the build,
# the bench's own tests or the probe failing stop it at once, as does a
# RocksDB that does not report hardware CRC32C).
set -u
ROUNDS=6
W=${W:?B or D}
case $W in B|D) ;; *) echo "W must be B or D" >&2; exit 102 ;; esac
CELLS="${W}4 ${W}8"
OPS=40000000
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
    B4) echo "--workload b --ops $OPS --settle-l0-empty --threads 4" ;;
    B8) echo "--workload b --ops $OPS --settle-l0-empty --threads 8" ;;
    D4) echo "--workload d --ops $OPS --settle-l0-empty --threads 4" ;;
    D8) echo "--workload d --ops $OPS --settle-l0-empty --threads 8" ;;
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
  case $rd in 3|4) cells="${W}8 ${W}4" ;; *) cells="${W}4 ${W}8" ;; esac
  for c in $cells; do
    for e in $order; do
      name="r$rd-$first-$e-$c"
      rm -rf d
      load=$(cut -d' ' -f1-3 /proc/loadavg)
      t0=$(date +%s)
      # shellcheck disable=SC2046
      timeout 900 "$Y" $(engine "$e") $(cell "$c") --seed 1 \
        --dir d --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
      rc=$?
      [ "$rc" -eq 0 ] || failed=$((failed + 1))
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$e" "$c" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
    done
  done
  echo "round $rd ($order; $cells) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg)"
done
rm -rf d
python3 -I scripts/h2h_reads_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.log" \
  || { echo "summary failed"; cat "$OUT/logs/summary.log"; failed=$((failed + 1)); }
python3 -I scripts/h2h_reads_table.py --text "$OUT" 2>&1 | head -n 40
echo "failed runs: $failed"
exit "$failed"
