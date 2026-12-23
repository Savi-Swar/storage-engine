#!/usr/bin/env bash
# Pick study v2 pilot (unscored, base arm only): the noise of v2's design
# before its prediction is frozen. Per seed and 4-thread configuration:
# load and settle once (option off), then 3 base runs, each on a fresh
# copy of that database (ycsb --existing), so the counters and trace
# cover the run phase and its settle only. No run uses
# --score-less-in-flight.
set -u
OUT=${OUT:?}; WL=${WL:?}; SEEDS=${SEEDS:-1 2 3 4}
mkdir -p "$OUT/rows" "$OUT/logs"
git rev-parse HEAD > "$OUT/commit.txt"
{ lscpu; nproc; free -m; df -h . | tail -n 1; rustc -V; } > "$OUT/machine.txt" 2>&1
grep -E 'Model name' "$OUT/machine.txt"
export CARGO_TARGET_DIR=$PWD/../tgt
export RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
cargo build --release --bin ycsb > "$OUT/logs/build.log" 2>&1 || { tail -30 "$OUT/logs/build.log"; exit 100; }
BIN=$CARGO_TARGET_DIR/release/ycsb
COMMON="--engine lsm --compaction-threads 4 --records 1000000 --value-size 1000 --threads 8 --ops 1000000"
printf 'seed\tconfig\tstep\trc\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for seed in $SEEDS; do
  for pick in rr min; do
    rm -rf ../loaded ../work; mkdir -p ../loaded ../work
    t0=$(date +%s); l=$(cut -d' ' -f1-3 /proc/loadavg)
    "$BIN" $COMMON --compaction-pick $pick --workload load --seed $seed --keep --dir ../loaded \
      --json "$OUT/rows/load-$seed-$pick.json" > "$OUT/logs/load-$seed-$pick.log" 2>&1
    rc=$?; [ $rc = 0 ] || failed=$((failed + 1))
    printf '%s\t%s\tload\t%s\t%s\t%s\n' $seed lsm-4-$pick $rc $(($(date +%s) - t0)) "$l" >> "$OUT/runs.tsv"
    for i in 1 2 3; do
      rm -rf ../work/lsm-$WL; cp -a ../loaded/lsm-load ../work/lsm-$WL
      t0=$(date +%s); l=$(cut -d' ' -f1-3 /proc/loadavg)
      "$BIN" $COMMON --compaction-pick $pick --existing --trace-picks --settle-after-run \
        --workload $WL --seed $seed --dir ../work --json "$OUT/rows/$seed-lsm-4-$pick-base$i.json" \
        > "$OUT/logs/$seed-$pick-$i.log" 2>&1
      rc=$?; [ $rc = 0 ] || { failed=$((failed + 1)); tail -20 "$OUT/logs/$seed-$pick-$i.log"; }
      printf '%s\t%s\tbase%s\t%s\t%s\t%s\n' $seed lsm-4-$pick $i $rc $(($(date +%s) - t0)) "$l" >> "$OUT/runs.tsv"
    done
  done
done
rm -rf ../loaded ../work
cat "$OUT/runs.tsv"
echo "failed: $failed"; exit $failed
