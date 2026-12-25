#!/bin/bash
# amp-20 retry exploration (unscored), 2026-12-24. Same harness as the Dec 23
# scored job (results/amp-20/2026-12-23-scored/job.sh): ycsb, 1,000,000
# records of 1000 B, 8 threads, --settle-after-run, RocksDB stats off,
# RocksDB built with hardware CRC32C. 1,000,000 run-phase operations only.
# Round 3, on the retry branch (round-robin free moves first, score less in
# flight by default): the Dec 23 job's 5 configurations with its flags, rep 0
# at 10,000,000 operations, reps 1..REPS at 1,000,000; pick traces on.
set -u
OUT=${OUT:?}; WL=${WL:?}; JOB=${JOB:?}; REPS=${REPS:-3}
mkdir -p "$OUT/rows" "$OUT/logs"
git rev-parse HEAD > "$OUT/commit.txt"
{ lscpu; uname -a; nproc; free -m; df -h . | tail -n 1; rustc -V; } > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"
export CARGO_TARGET_DIR=$PWD/../tgt
export RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
cargo build --release --features rocksdb-bench --bin ycsb > "$OUT/logs/build.log" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/logs/build.log"; exit 100; }
BIN=$CARGO_TARGET_DIR/release/ycsb
CONFIGS=(lsm-1-rr lsm-1-min lsm-4-rr lsm-4-min rocksdb)
flags() {
  case $1 in
    lsm-1-rr) echo "--engine lsm --compaction-threads 1 --compaction-pick rr --trace-picks" ;;
    lsm-1-min) echo "--engine lsm --compaction-threads 1 --compaction-pick min --trace-picks" ;;
    lsm-4-rr) echo "--engine lsm --compaction-threads 4 --compaction-pick rr --trace-picks" ;;
    lsm-4-min) echo "--engine lsm --compaction-threads 4 --compaction-pick min --trace-picks" ;;
    lsm-4-rr-s) echo "--engine lsm --compaction-threads 4 --compaction-pick rr --score-less-in-flight --trace-picks" ;;
    lsm-4-min-s) echo "--engine lsm --compaction-threads 4 --compaction-pick min --score-less-in-flight --trace-picks" ;;
    lsm-1-rr-s) echo "--engine lsm --compaction-threads 1 --compaction-pick rr --score-less-in-flight --trace-picks" ;;
    rocksdb) echo "--engine rocksdb --rocksdb-stats off" ;;
  esac
}
n=${#CONFIGS[@]}
printf 'rep\tseed\tconfig\tposition\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for rep in $(seq 0 "$REPS"); do
  seed=$((JOB * 10 + rep)); ops=1000000; [ "$rep" = 0 ] && ops=10000000
  for pos in $(seq 0 $((n - 1))); do
    cfg=${CONFIGS[$(((JOB + rep + pos) % n))]}
    name=r$rep-$cfg
    rm -rf ../work
    load=$(cut -d' ' -f1-3 /proc/loadavg); t0=$(date +%s)
    # shellcheck disable=SC2046
    "$BIN" $(flags "$cfg") --workload "$WL" --records 1000000 --value-size 1000 \
      --threads 8 --ops "$ops" --seed "$seed" --settle-after-run \
      --dir ../work --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
    rc=$?
    [ "$rc" = 0 ] || { failed=$((failed + 1)); echo "run $name failed: rc $rc"; tail -n 20 "$OUT/logs/$name.log"; }
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$seed" "$cfg" "$pos" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
  done
done
rm -rf ../work
echo "failed runs: $failed"
exit "$failed"
