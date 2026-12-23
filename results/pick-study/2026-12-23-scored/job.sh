#!/usr/bin/env bash
# Pick study, scored job (prediction.md in this directory). One job = one
# workload (WL) and one job index (IDX, also the seed): the two 4-thread
# configurations, each run 4 times at 1,000,000 operations, the base arm
# (levels scored whole) and the change (--score-less-in-flight) in the
# order ABBA (odd IDX) or BAAB (even IDX). The pick trace is on in every
# run. Each run writes its row JSON as soon as it ends.
#
# SMOKE=1 runs the same plumbing at 20,000 records and operations (rows
# under smoke/, never scored).
set -u
OUT=${OUT:?the folder to keep results in}
WL=${WL:?a or f}
IDX=${IDX:?job index 1 to 6}
case $WL in a | f) ;; *) echo "WL must be a or f"; exit 102 ;; esac
case $IDX in 1 | 2 | 3 | 4 | 5 | 6) ;; *) echo "IDX must be 1 to 6"; exit 102 ;; esac
RECORDS=1000000; OPS=1000000
if [ "${SMOKE:-0}" = 1 ]; then RECORDS=20000; OPS=20000; fi
mkdir -p "$OUT/rows" "$OUT/logs"
# The engine source must be the frozen one (485325e), by tree hash.
want="adca7ddf092febc4cccb65fa4bb9fe2274b6b0d3 002587fa6f8684305c41fec6006c1431bcd93d2d 567a064269f97cf25aefa669697bd922c71fe541"
have="$(git rev-parse HEAD:src) $(git rev-parse HEAD:Cargo.toml) $(git rev-parse HEAD:Cargo.lock)"
[ "$have" = "$want" ] || { echo "engine source is not 485325e's: $have"; exit 103; }
{ git rev-parse HEAD; echo "WL=$WL IDX=$IDX RECORDS=$RECORDS OPS=$OPS SMOKE=${SMOKE:-0}"; } > "$OUT/commit.txt"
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
cargo test --release --test pick_trace > "$OUT/logs/tests.log" 2>&1 \
  || { echo "pick_trace tests failed"; tail -n 40 "$OUT/logs/tests.log"; exit 101; }
grep -E '^test result' "$OUT/logs/tests.log"
BIN=$CARGO_TARGET_DIR/release/ycsb
if [ $((IDX % 2)) = 1 ]; then CFGS=(rr min); ARMS=(base less less base); else CFGS=(min rr); ARMS=(less base base less); fi
printf 'pos\tconfig\tarm\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0; pos=0
for pick in "${CFGS[@]}"; do
  for arm in "${ARMS[@]}"; do
    pos=$((pos + 1))
    name=$pos-lsm-4-$pick-$arm
    extra=""; [ "$arm" = less ] && extra="--score-less-in-flight"
    rm -rf ../work
    load=$(cut -d' ' -f1-3 /proc/loadavg); t0=$(date +%s)
    echo "== $name load $load"
    "$BIN" --engine lsm --compaction-threads 4 --compaction-pick "$pick" $extra --trace-picks \
      --workload "$WL" --records "$RECORDS" --value-size 1000 --threads 8 --ops "$OPS" \
      --seed "$IDX" --settle-after-run --dir ../work --json "$OUT/rows/$name.json" \
      > "$OUT/logs/$name.log" 2>&1
    rc=$?
    [ "$rc" = 0 ] || { failed=$((failed + 1)); echo "run $name failed: rc $rc"; tail -n 20 "$OUT/logs/$name.log"; }
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$pos" "lsm-4-$pick" "$arm" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
  done
done
rm -rf ../work
echo "failed runs: $failed"
exit "$failed"
