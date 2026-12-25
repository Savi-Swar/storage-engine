#!/bin/bash
# Unscored diagnostic: TPC-C on the laptop, fsync on, with and without --shared-flush (same binaries).
set -u
S=$1; BIN=$2; OUT=$S/diag1
echo "== start $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg) $(pmset -g batt | head -1)"
run() { # tag flags...
  local tag=$1; shift
  rm -rf $S/work
  timeout 900 $BIN/tpcc --nodes 5 --warehouses 10 --terminals 32 --warmup 10 --duration 30 --seed 1 --dir $S/work --out $OUT/$tag "$@" > $OUT/$tag.log 2>&1
  echo "== $tag rc $? $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg) $(pmset -g batt | head -1 | cut -c1-40)"
}
run base-a
run shared-a --shared-flush
run shared-b --shared-flush
run base-b
rm -rf $S/work
