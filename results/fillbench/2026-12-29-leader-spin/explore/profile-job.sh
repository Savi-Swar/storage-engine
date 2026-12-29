#!/bin/bash
# Profile main's fillrandom (8M x 100 B, 8 threads) on a 4-vCPU runner: perf record with frame pointers.
set -u
OUT=${OUT:?}; mkdir -p "$OUT"
lscpu | grep -E 'Model name|^CPU\(s\)' | tee "$OUT/cpu.txt"
sudo apt-get -qq install -y linux-tools-common linux-tools-$(uname -r) >/dev/null 2>&1 || sudo apt-get -qq install -y linux-tools-generic >/dev/null 2>&1
PERF=$(command -v perf || ls /usr/lib/linux-tools/*/perf 2>/dev/null | head -1); echo "perf=$PERF"
sudo sysctl -q kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
RUSTFLAGS="-C force-frame-pointers=yes" CARGO_PROFILE_RELEASE_DEBUG=1 CARGO_TARGET_DIR=$PWD/../tp cargo build --release --bin ycsb > "$OUT/build.log" 2>&1 || { tail -30 "$OUT/build.log"; exit 100; }
B=$PWD/../tp/release/ycsb
for r in 1 2; do
  D=$(mktemp -d); $B --engine lsm --workload fillrandom --records 8000000 --value-size 100 --threads 8 --seed 1 --dir "$D" > "$OUT/plain$r.log" 2>&1; echo "plain$r rc=$?"; grep -iE 'ops/s|writes/s|throughput' "$OUT/plain$r.log" | head -3; rm -rf "$D"
done
D=$(mktemp -d)
$PERF record -F 999 -g --call-graph fp -o "$OUT/perf.data" -- $B --engine lsm --workload fillrandom --records 8000000 --value-size 100 --threads 8 --seed 1 --dir "$D" > "$OUT/perf-run.log" 2>&1; echo "perf rc=$?"; rm -rf "$D"
$PERF report -i "$OUT/perf.data" --no-children --sort symbol --stdio 2>/dev/null | grep -v '^$' | head -80 > "$OUT/self.txt"
$PERF report -i "$OUT/perf.data" --children --sort symbol --stdio -g none 2>/dev/null | grep -v '^$' | head -80 > "$OUT/children.txt"
$PERF report -i "$OUT/perf.data" --no-children --sort comm,dso --stdio 2>/dev/null | grep -v '^#' | grep -v '^$' | head -30 > "$OUT/comm.txt"
rm -f "$OUT/perf.data"
head -45 "$OUT/self.txt"; echo ===; head -30 "$OUT/comm.txt"
