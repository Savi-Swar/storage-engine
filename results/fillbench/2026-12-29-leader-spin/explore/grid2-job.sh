#!/bin/bash
# Unscored exploration: spin knobs on the try branch, fillrandom 8M x 100 B, 8 threads (row cell), plus a flat perf of base.
set -u
OUT=${OUT:?}; mkdir -p "$OUT"
lscpu | grep -E 'Model name' | tee "$OUT/cpu.txt"; nproc
sudo apt-get -qq install -y linux-tools-common linux-tools-$(uname -r) >/dev/null 2>&1
sudo sysctl -q kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
CARGO_TARGET_DIR=$PWD/../tk cargo build --release --bin ycsb > "$OUT/build.log" 2>&1 || { tail -30 "$OUT/build.log"; exit 100; }
B=$PWD/../tk/release/ycsb
run() { # name F L
  rm -rf d; LSM_PAUSES=$2 LSM_LEADER_PAUSES=$3 timeout 600 $B --engine lsm --workload fillrandom --records 8000000 --value-size 100 --threads 8 --seed 1 --dir d --json "$OUT/$1.json" > "$OUT/$1.log" 2>&1
  echo "$1 F=$2 L=$3 rc=$? $(grep -m1 -o '[0-9]* writes/s' "$OUT/$1.log")" | tee -a "$OUT/summary.txt"
}
V="base:0:0 lmax:0:4294967295 f128lmax:128:4294967295 f512lmax:512:4294967295 f4096lmax:4096:4294967295"
for r in 1 2 3; do
  list=$V; [ $r = 2 ] && list=$(echo $V | tr ' ' '\n' | tac | tr '\n' ' ')
  for v in $list; do IFS=: read n f l <<< "$v"; run "r$r-$n" $f $l; done
done
rm -rf d
cat "$OUT/summary.txt"
