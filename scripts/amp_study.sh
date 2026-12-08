#!/usr/bin/env bash
# The compaction study: YCSB workloads on this engine with 1 or 4
# compaction threads and round-robin or min-overlap file picking, and on
# RocksDB, each from a fresh load. Appends one JSON line per run to
# <out>/ycsb.jsonl. The configurations run in a different order each round,
# so a drift of the machine does not land on one of them.
#
# usage: scripts/amp_study.sh <ycsb built with --features rocksdb-bench> <out dir> <runs> <workload>...
set -euo pipefail
BIN=$1 OUT=$2 RUNS=$3
shift 3
WORKLOADS=("$@")
mkdir -p "$OUT"
CONFIGS=("lsm 1 rr" "lsm 1 min" "lsm 4 rr" "lsm 4 min" "rocksdb")
n=${#CONFIGS[@]}
for run in $(seq 1 "$RUNS"); do
  for wl in "${WORKLOADS[@]}"; do
    for i in $(seq 0 $((n - 1))); do
      read -r engine threads pick <<<"${CONFIGS[$(((i + run - 1) % n))]}"
      extra=()
      if [ "$engine" = lsm ]; then
        extra=(--compaction-threads "$threads" --compaction-pick "$pick")
      fi
      echo "== run $run workload $wl $engine ${threads:-} ${pick:-} load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null || sysctl -n vm.loadavg)"
      "$BIN" --engine "$engine" --workload "$wl" ${extra[@]+"${extra[@]}"} --seed "$run" \
        --dir "$OUT/work" --json "$OUT/ycsb.jsonl"
    done
  done
done
rm -rf "$OUT/work"
