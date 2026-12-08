#!/bin/bash
# Diagnostic, not a timing run: TPC-C on the laptop, fsync off, before (main 7d67f59) and after (834deca).
set -u
S=${S:?set S to a scratch directory holding spin-bin/{before,after}/ or slot-bin/oracle/}; OUT=$S/tpcc-diag3; mkdir -p $OUT
echo "== start $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg) $(pmset -g batt | head -1)"
run() { # side terminals duration
  rm -rf $S/tpcc-work4
  $S/spin-bin/$1/tpcc --nodes 5 --warehouses 10 --terminals $2 --warmup 10 --duration $3 --seed 1 --no-sync --dir $S/tpcc-work4 --out $OUT/$1-t$2 > $OUT/$1-t$2.log 2>&1 &
  tp=$!
  for _ in $(seq 1 90); do n=$(pgrep -P $tp | wc -l | tr -d ' '); [ "$n" -ge 5 ] && break; sleep 1; done
  sleep 25
  pid=$(pgrep -P $tp | head -1)
  [ -n "$pid" ] && sample $pid 3 1 -file $OUT/$1-t$2.sample.txt > /dev/null 2>&1
  wait $tp
  echo "== $1 t$2 rc $? $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg) tables $(find $S/tpcc-work4 -name '*.sst' | wc -l | tr -d ' ') highest $(find $S/tpcc-work4 -name '*.sst' | sed 's/.*\///; s/\.sst//' | sort -n | tail -1)"
}
run before 1 30
run after 1 30
run before 32 60
run after 32 60
run after 32 60
run before 32 60
rm -rf $S/tpcc-work4
