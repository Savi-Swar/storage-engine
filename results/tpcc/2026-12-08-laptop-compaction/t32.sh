#!/bin/bash
# Diagnostic, not a timing run: where does a Raft round's time go on this laptop with fsync off?
set -u
S=${S:?set S to a scratch directory holding spin-bin/{before,after}/ or slot-bin/oracle/}; B=$S/slot-bin/oracle; OUT=$S/tpcc-diag; mkdir -p $OUT
echo "== start $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg)"
rm -rf $S/tpcc-work2
$B/tpcc --nodes 5 --warehouses 10 --terminals 1 --warmup 5 --duration 20 --seed 1 --no-sync --dir $S/tpcc-work2 --out $OUT/t1 > $OUT/t1.log 2>&1
echo "== t1 rc $? $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg)"
rm -rf $S/tpcc-work2
$B/tpcc --nodes 5 --warehouses 10 --terminals 32 --warmup 5 --duration 40 --seed 1 --no-sync --dir $S/tpcc-work2 --out $OUT/t32 > $OUT/t32.log 2>&1 &
tp=$!
# Wait for the load to finish and the run to be under way, then sample two nodes.
for _ in $(seq 1 60); do n=$(pgrep -P $tp | wc -l | tr -d ' '); [ "$n" -ge 5 ] && break; sleep 1; done
sleep 30
i=0
for pid in $(pgrep -P $tp | head -2); do
  i=$((i+1))
  ps -p $pid -o pid=,nice=,pri=,%cpu=,rss=,command= | cut -c1-200 > $OUT/node$i.ps.txt
  sample $pid 8 1 -file $OUT/node$i.sample.txt > /dev/null 2>&1 &
done
ps -M -p $(pgrep -P $tp | head -1) > $OUT/node1.threads.txt 2>&1
wait $tp; echo "== t32 rc $? $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg)"
wait
rm -rf $S/tpcc-work2
