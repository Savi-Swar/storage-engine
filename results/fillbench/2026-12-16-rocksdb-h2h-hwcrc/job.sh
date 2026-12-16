#!/bin/bash
# The Dec 16 head-to-head against RocksDB again, with RocksDB's hardware
# CRC32C. One runner job. Run from the repository root on a Linux runner
# (through ~/Projects/bin/offload), with $OUT the folder the runner uploads.
# prediction.md in this directory says why and how it is scored.
#
# The first run (../2026-12-16-rocksdb-h2h/) built RocksDB with rustc's
# default x86-64 target features (sse2 only). librocksdb-sys passes
# -msse4.2 and -mpclmul only when rustc's target has them, and RocksDB 8.10
# picks its CRC32C at compile time on x86 ("runtime detection no longer
# supported on x86", util/crc32c.cc), so that RocksDB computed every WAL
# and block checksum in software. This engine's crc32fast picks a hardware
# path at run time. Here both arms are built with
#   RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
# (BUILD=hwcrc, the default). BUILD=default builds as the first run did.
#
# Cells as in the first run:
#   S1 fillseq,    8,000,000 records of 100 B
#   R1 fillrandom, 8,000,000 records of 100 B
#   S2 fillseq,    1,000,000 records of 1000 B
#   R2 fillrandom, 1,000,000 records of 1000 B
#   A  YCSB A, 1,000,000 records of 1000 B, 1,000,000 operations
#   B  YCSB B, the same
# CELLS=none only builds and probes. All runs use 8 client threads; YCSB
# starts its run phase on an empty L0 for both engines (--settle-l0-empty).
# Engines: o RocksDB with its statistics off, l this engine.
#
# Before the rounds, a probe keeps one small RocksDB database and copies
# what RocksDB reports about itself (its LOG's CRC32C, compression and
# option lines, and its OPTIONS file) to $OUT/rocksdb/, with the compiler's
# version and the command that compiled RocksDB's util/crc32c.cc.
#
# Every run's row goes to $OUT/rows/<run>.json, its output to
# $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv, whether it passed
# or not. The job's exit code is the number of runs that failed (the build,
# the bench's own tests or the probe failing stop it at once, as does a
# hwcrc build whose RocksDB does not report hardware CRC32C).
set -u
ROUNDS=${ROUNDS:-4}
CELLS=${CELLS:?S1 R1, S2 R2 A B, or none}
BUILD=${BUILD:-hwcrc}
OUT=${OUT:?the folder to keep results in}
mkdir -p "$OUT/rows" "$OUT/logs" "$OUT/rocksdb"
case $BUILD in
  hwcrc) export RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq" ;;
  default) unset RUSTFLAGS ;;
  *) echo "BUILD must be hwcrc or default" >&2; exit 102 ;;
esac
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
echo "$CELLS" > "$OUT/cells.txt"

export BENCH_COMMIT; BENCH_COMMIT=$(git rev-parse HEAD)
echo "commit $BENCH_COMMIT, cells $CELLS, rounds $ROUNDS"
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
if [ "$BUILD" = hwcrc ] && ! grep -q 'Fast CRC32 supported: Supported on x86' "$OUT/rocksdb/log-lines.txt"; then
  echo "RocksDB was built without its hardware CRC32C"; exit 105
fi
cp p/rocksdb-fillseq/OPTIONS-* "$OUT/rocksdb/" 2>/dev/null
for f in "$OUT"/rocksdb/OPTIONS-*; do [ -e "$f" ] && mv "$f" "$f.txt"; done
rm -rf p
cat "$OUT/rocksdb/compile.txt" "$OUT/rocksdb/log-lines.txt" | grep -E 'c\+\+|Fast CRC32|RUSTFLAGS' -A1 | head -n 12
[ "$CELLS" = none ] && { echo "probe only"; exit 0; }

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
[ "$CELLS" = none ] || for c in $CELLS; do cell "$c" > /dev/null || exit 102; done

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
