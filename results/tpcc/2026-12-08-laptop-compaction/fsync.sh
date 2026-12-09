#!/bin/bash
# Diagnostic, not a timing run: TPC-C on the laptop with fsync ON, before (main 7d67f59) and after (834deca).
set -u
S=${S:?set S to a scratch directory holding spin-bin/{before,after}/ or slot-bin/oracle/}; OUT=$S/tpcc-diag4; mkdir -p $OUT
while pgrep -f tpcc-diag3.sh > /dev/null; do sleep 5; done
echo "== start $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg) $(pmset -g batt | head -1)"
run() { # side terminals duration tag
  rm -rf $S/tpcc-work5
  $S/spin-bin/$1/tpcc --nodes 5 --warehouses 10 --terminals $2 --warmup 10 --duration $3 --seed 1 --dir $S/tpcc-work5 --out $OUT/$1-t$2-$4 > $OUT/$1-t$2-$4.log 2>&1
  echo "== $1 t$2 $4 rc $? $(date -u +%H:%M:%SZ) load $(sysctl -n vm.loadavg) $(pmset -g batt | head -1 | cut -c1-40) tables $(find $S/tpcc-work5 -name '*.sst' | wc -l | tr -d ' ') highest $(find $S/tpcc-work5 -name '*.sst' | sed 's/.*\///; s/\.sst//' | sort -n | tail -1)"
}
run before 32 60 a
run after 32 60 a
run after 32 60 b
run before 32 60 b
run after 1 30 a
run before 1 30 a
rm -rf $S/tpcc-work5
