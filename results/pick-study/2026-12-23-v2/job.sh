#!/usr/bin/env bash
# Pick study v2, scored job (prediction.md in this directory). One job =
# one job index IDX (1 to 24, also the seed). For each workload (a, f)
# and 4-thread configuration (lsm-4-rr, lsm-4-min): load and settle one
# database (the option off), then 4 runs at 1,000,000 operations, each on
# a fresh copy of it (ycsb --existing), base arm (levels scored whole)
# and change (--score-less-in-flight) in the order ABBA (odd IDX) or BAAB
# (even IDX). The pick trace is on in every run; each run writes its row
# as soon as it ends.
#
# Results go to $OUT, which offload sets to the folder it uploads: never
# set OUT in the dispatch command.
set -u
OUT=${OUT:?the folder to keep results in: offload sets it}
IDX=${IDX:?job index 1 to 24}
case $IDX in [1-9] | 1[0-9] | 2[0-4]) ;; *) echo "IDX must be 1 to 24"; exit 102 ;; esac
mkdir -p "$OUT/rows" "$OUT/logs"
# The engine source must be the frozen one (dcdfeff), by tree hash.
want="6fe32a7358e75336c447fd1c8e82b486e39507fd 002587fa6f8684305c41fec6006c1431bcd93d2d 567a064269f97cf25aefa669697bd922c71fe541"
have="$(git rev-parse HEAD:src) $(git rev-parse HEAD:Cargo.toml) $(git rev-parse HEAD:Cargo.lock)"
[ "$have" = "$want" ] || { echo "engine source is not dcdfeff's: $have"; exit 103; }
{ git rev-parse HEAD; echo "IDX=$IDX"; } > "$OUT/commit.txt"
{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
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
{ cargo test --release --test pick_trace && cargo test --release --bin ycsb; } > "$OUT/logs/tests.log" 2>&1 \
  || { echo "tests failed"; tail -n 40 "$OUT/logs/tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/tests.log"
BIN=$CARGO_TARGET_DIR/release/ycsb
COMMON="--engine lsm --compaction-threads 4 --records 1000000 --value-size 1000 --threads 8 --ops 1000000 --seed $IDX"
if [ $((IDX % 2)) = 1 ]; then WLS=(a f); CFGS=(rr min); ARMS=(base less less base)
else WLS=(f a); CFGS=(min rr); ARMS=(less base base less); fi
printf 'pos\tworkload\tconfig\tstep\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0; pos=0
for wl in "${WLS[@]}"; do
  for pick in "${CFGS[@]}"; do
    rm -rf ../loaded ../work; mkdir -p ../loaded ../work
    load=$(cut -d' ' -f1-3 /proc/loadavg); t0=$(date +%s)
    "$BIN" $COMMON --compaction-pick "$pick" --workload load --keep --dir ../loaded \
      --json "$OUT/rows/load-$wl-$pick.json" > "$OUT/logs/load-$wl-$pick.log" 2>&1
    rc=$?
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' - "$wl" "lsm-4-$pick" load "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
    if [ "$rc" != 0 ]; then failed=$((failed + 4)); echo "load $wl $pick failed: rc $rc"; continue; fi
    for arm in "${ARMS[@]}"; do
      pos=$((pos + 1))
      name=$pos-$wl-lsm-4-$pick-$arm
      extra=""; [ "$arm" = less ] && extra="--score-less-in-flight"
      rm -rf "../work/lsm-$wl"; cp -a ../loaded/lsm-load "../work/lsm-$wl"
      load=$(cut -d' ' -f1-3 /proc/loadavg); t0=$(date +%s)
      echo "== $name load $load"
      "$BIN" $COMMON --compaction-pick "$pick" $extra --existing --trace-picks --settle-after-run \
        --workload "$wl" --dir ../work --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
      rc=$?
      [ "$rc" = 0 ] || { failed=$((failed + 1)); echo "run $name failed: rc $rc"; tail -n 20 "$OUT/logs/$name.log"; }
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$pos" "$wl" "lsm-4-$pick" "$arm" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
    done
  done
done
rm -rf ../loaded ../work
echo "failed runs: $failed"
exit "$failed"
