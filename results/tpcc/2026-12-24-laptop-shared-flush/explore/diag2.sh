#!/bin/bash
# Unscored diagnostic 2: TPC-C on the laptop, fsync on. One build with
# --features negative-controls; RKV_BREAK=raft-sync-commit-index restores
# the sync after a commit-index-only hard state (main's behaviour).
set -u
S=$1; BIN=$2; OUT=$S/diag2
echo "== start $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg) $(pmset -g batt | head -1)"
run() { # tag break flags...
  local tag=$1 brk=$2; shift 2
  rm -rf "${S:?}/work"
  if [ "$brk" = 1 ]; then
    RKV_BREAK=raft-sync-commit-index timeout 900 $BIN/tpcc --nodes 5 --warehouses 10 --terminals 32 --warmup 10 --duration 30 --seed 1 --dir $S/work --out $OUT/$tag "$@" > $OUT/$tag.log 2>&1
  else
    timeout 900 $BIN/tpcc --nodes 5 --warehouses 10 --terminals 32 --warmup 10 --duration 30 --seed 1 --dir $S/work --out $OUT/$tag "$@" > $OUT/$tag.log 2>&1
  fi
  echo "== $tag rc $? $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg) $(pmset -g batt | head -1 | cut -c1-40)"
}
run base-1 1
run shared-1 1 --shared-flush
run nocommit-1 0
run both-1 0 --shared-flush
run both-2 0 --shared-flush
run nocommit-2 0
run shared-2 1 --shared-flush
run base-2 1
rm -rf "${S:?}/work"
for f in $(find $OUT -name '*.json' | sort); do python3 -I -c "
import json,sys; r=json.load(open(sys.argv[1])); print(sys.argv[1].split('diag2/')[1].split('/')[0], 'tpmC', round(r['tpmc_equivalent']), 'flushes/s', round(r.get('shared_flushes_in_window',0)/r['duration_secs']), 'tx/s', round(r['transactions_per_sec'],1), 'errors', len(r.get('workload_errors',[])))" "$f"; done
