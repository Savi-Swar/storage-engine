#!/usr/bin/env bash
# Full YCSB comparison: workloads A-F x {lsm, rocksdb} x RUNS runs each from a
# fresh load, plus the load-throughput and 1M-row-scan target checks. Writes
# JSON lines to results/<date>/ycsb.jsonl and regenerates the README table.
#
# Usage: scripts/bench.sh [RUNS] [RECORDS] [OPS] [THREADS]
set -euo pipefail
cd "$(dirname "$0")/.."

RUNS="${1:-3}"
RECORDS="${2:-1000000}"
OPS="${3:-1000000}"
THREADS="${4:-8}"
DATE="$(date +%Y-%m-%d)"
OUT="results/$DATE"
mkdir -p "$OUT"
JSON="$OUT/ycsb.jsonl"
: > "$JSON"

cargo build --release --features rocksdb-bench 2>&1 | tail -1
BIN=target/release/ycsb

echo "== machine ==" | tee "$OUT/machine.txt"
{ sysctl -n machdep.cpu.brand_string; sysctl -n hw.ncpu hw.memsize; sw_vers -productVersion; rustc --version; } | tee -a "$OUT/machine.txt"

for run in $(seq 0 $((RUNS - 1))); do
  for wl in a b c d e f; do
    for engine in lsm rocksdb; do
      "$BIN" --engine "$engine" --workload "$wl" --records "$RECORDS" --ops "$OPS" \
        --threads "$THREADS" --seed "$((run + 1))" --json "$JSON"
    done
  done
done

# Roadmap targets: write throughput (load phase, 1000 B and 100 B values) and
# a full ordered scan of 1M rows.
for engine in lsm rocksdb; do
  "$BIN" --engine "$engine" --workload load --records "$RECORDS" --value-size 1000 --threads "$THREADS" --json "$JSON"
  "$BIN" --engine "$engine" --workload load --records "$RECORDS" --value-size 100 --threads "$THREADS" --json "$JSON"
  "$BIN" --engine "$engine" --workload scan1m --records 1000000 --json "$JSON"
done

python3 -I scripts/report.py "$JSON" --readme README.md | tee "$OUT/summary.md"
echo "results in $OUT"
