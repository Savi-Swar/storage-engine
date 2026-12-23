#!/usr/bin/env bash
# Pick study, explore (unscored): 1,000,000-operation YCSB runs of this
# engine with the pick trace on (`--trace-picks`), the same flags as the
# amp-20 scored jobs (results/amp-20/2026-12-23-scored/job.sh) minus
# RocksDB. One job per workload; 4 configurations x 3 seeds, in cyclic
# order. Each run writes its own row JSON as soon as it ends.
set -u
OUT=${OUT:?the folder to keep results in}
WL=${WL:?a or f}
case $WL in a | f) ;; *) echo "WL must be a or f"; exit 102 ;; esac
mkdir -p "$OUT/rows" "$OUT/logs"
git rev-parse HEAD > "$OUT/commit.txt"
{
  echo "== lscpu"; lscpu
  echo "== nproc"; nproc
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
  echo "== rustc"; rustc -V
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"
export CARGO_TARGET_DIR=$PWD/../tgt
export RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
cargo build --release --bin ycsb > "$OUT/logs/build.log" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/logs/build.log"; exit 100; }
cargo test --release --test pick_trace > "$OUT/logs/tests.log" 2>&1 \
  || { echo "pick_trace tests failed"; tail -n 40 "$OUT/logs/tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/tests.log"
BIN=$CARGO_TARGET_DIR/release/ycsb
CONFIGS=("lsm-1-rr" "lsm-1-min" "lsm-4-rr" "lsm-4-min")
flags() {
  case $1 in
    lsm-1-rr) echo "--compaction-threads 1 --compaction-pick rr" ;;
    lsm-1-min) echo "--compaction-threads 1 --compaction-pick min" ;;
    lsm-4-rr) echo "--compaction-threads 4 --compaction-pick rr" ;;
    lsm-4-min) echo "--compaction-threads 4 --compaction-pick min" ;;
  esac
}
printf 'seed\tconfig\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for seed in 1 2 3; do
  for pos in 0 1 2 3; do
    cfg=${CONFIGS[$(((seed - 1 + pos) % 4))]}
    name=$seed-$cfg
    rm -rf ../work
    load=$(cut -d' ' -f1-3 /proc/loadavg); t0=$(date +%s)
    echo "== $name load $load"
    "$BIN" --engine lsm $(flags "$cfg") --trace-picks --workload "$WL" --records 1000000 \
      --value-size 1000 --threads 8 --ops 1000000 --seed "$seed" --settle-after-run \
      --dir ../work --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
    rc=$?
    [ "$rc" = 0 ] || { failed=$((failed + 1)); echo "run $name failed: rc $rc"; tail -n 20 "$OUT/logs/$name.log"; }
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$seed" "$cfg" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
  done
done
rm -rf ../work
echo "failed runs: $failed"
exit "$failed"
