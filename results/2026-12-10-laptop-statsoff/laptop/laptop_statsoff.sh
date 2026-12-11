#!/bin/zsh
# Step 4: YCSB A-F, lsm vs RocksDB statistics on vs off, laptop, under one HARD lock.
# Usage: laptop_statsoff.sh <bin> <outdir>   (run directly, not through guarded: guarded forces taskpolicy -b under a lock)
set -u
BIN=$1; OUT=$2; S=/private/tmp/claude-501/s/623662082720/scratchpad; DATA=$S/ycsbdata
LOCK=~/Projects/.bench-lock; ME=storage-engine
mkdir -p $OUT; LOG=$OUT/env.log; : > $LOG
log() { print -r -- "$(date -u +%H:%M:%SZ) $*" | tee -a $LOG; }
snap() { log "== $1"; { pmset -g batt | head -1; print "cpubusy $(~/Projects/bin/cpubusy)"; sysctl -n vm.loadavg vm.swapusage; memory_pressure -Q | tail -1; top -l 1 | grep PhysMem; print "-- top 10 by cpu"; ps -Ao pid,pcpu,rss,comm -r | head -11; print "-- rss over 1 GB"; ps -Ao pid,pcpu,rss,comm | awk 'NR>1 && $3>1048576'; } >> $LOG 2>&1; }
if [[ -s $LOCK ]]; then log "lock held: $(cat $LOCK)"; exit 75; fi
pmset -g batt | head -1 | grep -q "AC Power" || { log "not on AC"; exit 75; }
print "$ME $(date -u +%Y-%m-%dT%H:%M:%SZ) HARD ycsb laptop A-F lsm/rocksdb stats on/off x6 rounds (~25 min)" > $LOCK
trap '[[ "$(cut -d" " -f1 $LOCK 2>/dev/null)" == $ME ]] && rm -f $LOCK; log "lock released"' EXIT INT TERM
log "lock taken: $(cat $LOCK)"
t0=$SECONDS; b=99
while (( SECONDS - t0 < 180 )); do b=$(~/Projects/bin/cpubusy); (( b <= 1.5 )) && break; sleep 5; done
gate=$(( b <= 1.5 ? 1 : 0 )); log "quiet gate: cpubusy $b after $((SECONDS - t0)) s, met=$gate"
snap before
perms=("lsm on off" "lsm off on" "on lsm off" "on off lsm" "off lsm on" "off on lsm")
for rd in 1 2 3 4 5 6; do
  for wl in a b c d e f; do
    for arm in ${=perms[$rd]}; do
      src=$(pmset -g batt | head -1 | grep -o "'.*'"); cb=$(~/Projects/bin/cpubusy)
      if [[ $arm == lsm ]]; then args=(--engine lsm); else args=(--engine rocksdb --rocksdb-stats $arm); fi
      rm -rf $DATA
      log "run rd=$rd wl=$wl arm=$arm power=$src cpubusy=$cb"
      $BIN ${args[@]} --workload $wl --records 1000000 --ops 1000000 --threads 8 --seed $rd --dir $DATA --json $OUT/ycsb.jsonl > $OUT/last.txt 2>&1 || { log "rc=$? on rd=$rd wl=$wl arm=$arm"; cat $OUT/last.txt >> $LOG; }
    done
  done
done
rm -rf $DATA
snap after
log "done, $(wc -l < $OUT/ycsb.jsonl) rows"
