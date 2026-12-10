#!/usr/bin/env bash
set -u
S=/private/tmp/claude-501/s/623662082720/scratchpad
O=$S/laptop-ab; mkdir -p $O $S/bin-before $S/bin-after
(cd $S/wtskew && CARGO_TARGET_DIR=$S/target-skew cargo build -q --release --bin rkv --bin tpcc) || exit 1
cp $S/target-skew/release/rkv $S/target-skew/release/tpcc $S/bin-after/
(cd $S/wtbefore && CARGO_TARGET_DIR=$S/target-before cargo build -q --release --bin rkv --bin tpcc) || exit 1
cp $S/target-before/release/rkv $S/target-before/release/tpcc $S/bin-before/
echo "before $(git -C $S/wtbefore rev-parse HEAD) after $(git -C $S/wtskew rev-parse HEAD)" > $O/ab-commits.txt
run() { # side terminals rep secs
  out=$O/$1-t$2-r$3; mkdir -p $out; rm -rf $S/tpcc-work
  { date -u +%FT%TZ; uptime; ps -Ao pid,pcpu,rss,comm -r | head -11; pmset -g batt | head -1; } > $out/before.txt
  echo "== $1 t$2 r$3 $(uptime | sed 's/.*averages: //')"
  $S/bin-$1/tpcc --nodes 5 --warehouses 10 --terminals $2 --warmup 10 --duration $4 --seed 1 --dir $S/tpcc-work --out $out > $out/log.txt 2>&1 || { echo "$1 t$2 r$3 failed"; tail -5 $out/log.txt; }
  { date -u +%FT%TZ; uptime; ps -Ao pid,pcpu,rss,comm -r | head -11; } > $out/after.txt
  grep -h '"tpmc_equivalent"' $out/[0-9]*.json | head -1
}
run before 1 1 30; run after 1 1 30; run after 1 2 30; run before 1 2 30
run after 32 1 60; run before 32 1 60; run before 32 2 60; run after 32 2 60
rm -rf $S/tpcc-work
