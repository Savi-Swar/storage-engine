#!/bin/bash
# Diagnostic: do the compaction threads go quiet some time after the splits, and does a Raft round get fast then?
set -u
S=${S:?set S to a scratch directory holding spin-bin/{before,after}/ or slot-bin/oracle/}; B=$S/slot-bin/oracle; OUT=$S/tpcc-diag2; mkdir -p $OUT
echo "== start $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg)"
rm -rf $S/tpcc-work3
$B/tpcc --nodes 5 --warehouses 10 --terminals 1 --warmup 150 --duration 20 --seed 1 --no-sync --dir $S/tpcc-work3 --out $OUT/t1 > $OUT/t1.log 2>&1 &
tp=$!
for _ in $(seq 1 90); do n=$(pgrep -P $tp | wc -l | tr -d ' '); [ "$n" -ge 5 ] && break; sleep 1; done
t0=$(date +%s)
for at in 20 60 100 140 155; do
  while [ $(( $(date +%s) - t0 )) -lt $at ]; do sleep 1; done
  pid=$(pgrep -P $tp | head -1)
  [ -n "$pid" ] && sample $pid 3 1 -file $OUT/node1.at$at.txt > /dev/null 2>&1
  echo "== sampled at +$at s $(date -u +%H:%M:%SZ) dir $(du -sk $S/tpcc-work3 2>/dev/null | cut -f1) KB files $(find $S/tpcc-work3 -name '*.sst' 2>/dev/null | wc -l | tr -d ' ')"
done
wait $tp; echo "== t1 rc $? $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg)"
rm -rf $S/tpcc-work3
