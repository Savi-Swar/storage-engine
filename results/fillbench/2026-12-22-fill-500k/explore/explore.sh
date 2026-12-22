#!/bin/bash
# EXPLORATORY, not scored: where fillrandom 100 B spends a 4-vCPU runner on
# main, before the 500k writes/s prediction is written. Run through offload
# from the repo root with $OUT set.
set -u
OUT=${OUT:?}
mkdir -p "$OUT/rows" "$OUT/logs"
{
  echo "== lscpu"; lscpu
  echo "== nproc"; nproc
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"
git rev-parse HEAD > "$OUT/commit.txt"

sudo apt-get update -q > "$OUT/logs/apt.log" 2>&1
sudo apt-get install -yq "linux-tools-$(uname -r)" linux-tools-common >> "$OUT/logs/apt.log" 2>&1 \
  || sudo apt-get install -yq linux-tools-azure linux-tools-common >> "$OUT/logs/apt.log" 2>&1
perf --version || echo "no perf"
sudo sysctl -w kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0 > /dev/null
(cargo install inferno --locked > "$OUT/logs/inferno.log" 2>&1 || echo "inferno install failed") &
IPID=$!

T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --bin ycsb > "$OUT/logs/build.log" 2>&1 || { tail -30 "$OUT/logs/build.log"; exit 100; }
RUSTFLAGS="-C force-frame-pointers=yes" CARGO_TARGET_DIR=$PWD/../tgtfp cargo build --release --bin ycsb > "$OUT/logs/build-fp.log" 2>&1 || { tail -30 "$OUT/logs/build-fp.log"; exit 100; }
wait $IPID
Y=$T/release/ycsb
YFP=$PWD/../tgtfp/release/ycsb

cpu() { awk '/^cpu /{print $2+$3, $4, $5, $6, $7+$8, $9}' /proc/stat; }  # user sys idle iowait irq steal
run() { # name, then ycsb args
  local name=$1; shift
  rm -rf d
  local c0 c1 t0
  c0=$(cpu); t0=$(date +%s.%N)
  /usr/bin/time -f "%U %S %e %P" -o "$OUT/logs/$name.time" "$Y" --engine lsm --seed 1 --dir d --json "$OUT/rows/$name.json" "$@" > "$OUT/logs/$name.log" 2>&1
  local rc=$?
  c1=$(cpu)
  echo "$name rc=$rc cpu0=[$c0] cpu1=[$c1] time=[$(cat "$OUT/logs/$name.time")] $(grep -h -m1 'writes/s' "$OUT/logs/$name.log")" | tee -a "$OUT/runs.txt"
}
R="--workload fillrandom --records 8000000 --value-size 100"
for i in 1 2 3; do run "plain-$i" $R --threads 8; done
for i in 1 2; do run "timed-$i" $R --threads 8 --time-write-path; done
for i in 1 2; do run "nocomp-$i" $R --threads 8 --no-compaction; done
run "thr4" $R --threads 4
run "thr16" $R --threads 16
run "ct2" $R --threads 8 --compaction-threads 2
run "seq" --workload fillseq --records 8000000 --value-size 100 --threads 8

# Profile: every CPU, 8 s, from 4 s into a frame-pointer build's run.
rm -rf d
"$YFP" --engine lsm --seed 1 --dir d --json "$OUT/rows/prof.json" $R --threads 8 > "$OUT/logs/prof.log" 2>&1 &
P=$!
sleep 4
perf record -a -g -F 499 -o perf.data -- sleep 8 2> "$OUT/logs/perf-record.txt"
wait $P; echo "prof rc=$? $(grep -h -m1 'writes/s' "$OUT/logs/prof.log")" | tee -a "$OUT/runs.txt"
perf report -i perf.data --no-children --sort comm --stdio > "$OUT/by-thread.txt" 2>/dev/null
perf report -i perf.data --no-children --sort comm,symbol --stdio 2>/dev/null | head -n 200 > "$OUT/by-symbol.txt"
perf report -i perf.data --children --sort symbol --stdio 2>/dev/null | grep -E '^ +[0-9]' | head -n 120 > "$OUT/children.txt"
if command -v inferno-collapse-perf > /dev/null || [ -x ~/.cargo/bin/inferno-collapse-perf ]; then
  perf script -i perf.data 2>/dev/null | ~/.cargo/bin/inferno-collapse-perf | gzip > "$OUT/stacks.folded.gz"
fi
rm -rf d perf.data
echo done
