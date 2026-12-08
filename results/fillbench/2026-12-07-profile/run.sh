#!/bin/bash
# Profile + A/B of fillseq 100 B, 8M records, 8 threads: before PR 57 (b = 5ab14eb) vs main (a = 5df677f).
# Runs under ~/Projects/bin/guarded (no HARD lock). Records machine state per run.
set -u
S=/private/tmp/claude-501/s/623662082720/scratchpad
D=$S/filldata-prof
OUT=$1; mkdir -p $OUT
SHA_b=$(git -C $S/wtprof-b rev-parse HEAD); SHA_a=$(git -C $S/wtprof-a rev-parse HEAD)
sha() { if [ $1 = a ]; then echo $SHA_a; else echo $SHA_b; fi; }
state() { # $1 tag $2 phase(before|after)
  python3 -I - "$1" "$2" >> $OUT/state.jsonl <<'PY'
import json, subprocess, sys, time
sh = lambda c: subprocess.run(c, shell=True, capture_output=True, text=True).stdout.strip()
pg = int(sh("sysctl -n hw.pagesize"))
comp = sh("vm_stat | awk '/occupied by compressor/ {gsub(\"\\\\.\",\"\",$5); print $5}'")
print(json.dumps({"tag": sys.argv[1], "phase": sys.argv[2], "t": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
  "load1": float(sh("sysctl -n vm.loadavg").strip("{} ").split()[0]),
  "compressor_mb": int(comp) * pg // 2**20 if comp.isdigit() else None,
  "free_pct": sh("memory_pressure | awk -F': ' '/free percentage/ {print $2}'"),
  "swap": sh("sysctl -n vm.swapusage"),
  "on_ac": "AC Power" in sh("pmset -g batt | head -1"),
  "busy": [l for l in sh("ps -A -o %cpu=,rss=,comm= -r | head -8").splitlines() if float(l.split()[0]) > 50 or int(l.split()[1]) > 1048576]}))
PY
}
cool() { for i in $(seq 1 18); do l=$(sysctl -n vm.loadavg | awk '{print $2}'); awk -v l=$l 'BEGIN{exit !(l<=3.0)}' && return; sleep 5; done; }
run() { # $1 bin(a|b) $2 engine $3 profiled(0|1) $4 tag
  local bin=$1 eng=$2 prof=$3 tag=$4
  rm -rf $D; mkdir -p $D; cool; state $tag before
  echo "== $(date -u +%H:%M:%SZ) $tag ($bin $(sha $bin | cut -c1-7) $eng profiled=$prof)"
  local js=$OUT/ab.jsonl; [ $prof = 1 ] && js=$OUT/prof.jsonl
  BENCH_COMMIT=$(sha $bin) $S/target-wtprof-$bin/release/ycsb --engine $eng --workload fillseq --records 8000000 \
    --value-size 100 --threads 8 --seed 1 --dir $D --json $js > $OUT/$tag.log 2>&1 &
  local pid=$!
  if [ $prof = 1 ]; then sleep 3; sample $pid 12 1 -mayDie -file $OUT/$tag.sample.txt > /dev/null 2>&1; fi
  wait $pid; local rc=$?
  state $tag after
  echo "   rc=$rc $(grep -h 'writes/s' $OUT/$tag.log | head -1)"
  [ $rc = 0 ] || exit 4
}
echo "== start $(date -u +%H:%M:%SZ)"
# Phase P: profiled, 2 reps, order reversed on rep 2.
run b lsm 1 p1-b-lsm; run a lsm 1 p1-a-lsm; run a rocksdb 1 p1-a-rocksdb; run b rocksdb 1 p1-b-rocksdb
run b rocksdb 1 p2-b-rocksdb; run a rocksdb 1 p2-a-rocksdb; run a lsm 1 p2-a-lsm; run b lsm 1 p2-b-lsm
# Phase AB: unprofiled, 6 reps, b/a order alternates; RocksDB as the machine-drift control.
for r in 1 2 3 4 5 6; do
  if [ $((r % 2)) = 1 ]; then run b lsm 0 ab$r-b-lsm; run a lsm 0 ab$r-a-lsm; run a rocksdb 0 ab$r-a-rocksdb
  else run a rocksdb 0 ab$r-a-rocksdb; run a lsm 0 ab$r-a-lsm; run b lsm 0 ab$r-b-lsm; fi
done
rm -rf $D
echo "== done $(date -u +%H:%M:%SZ)"
