#!/usr/bin/env bash
# The compaction study: YCSB workloads on this engine with 1 or 4
# compaction threads and round-robin or min-overlap file picking, and on
# RocksDB, each from a fresh load. Appends one JSON line per run to
# <out>/ycsb.jsonl. The configurations run in a different order each round,
# so a drift of the machine does not land on one of them.
#
# usage: scripts/amp_study.sh <ycsb built with --features rocksdb-bench> <out dir> <runs> <workload>...
#
# BASE_BIN=<ycsb of another commit> makes it a paired study: every run of
# this engine is done with both binaries back to back, alternating which
# goes first, and the base's lines go to <out>/base/ycsb.jsonl. Two commits
# measured in separate jobs land on machines whose disks differ, and that
# changes how far compaction falls behind; pairing puts both on one machine
# minutes apart. RocksDB is the same in both, so its line is copied.
#
# AMP_OPS=<n> sets the operations of the run phase (the harness's default
# is 1,000,000, which at 250k ops/s is a 4-second run: the space
# amplification read at its end then depends on whether one compaction
# happened to finish).
#
# AMP_ROCKSDB_STATS="<level>..." runs RocksDB once per level of its
# statistics (`--rocksdb-stats`: on, counters, off), each as its own
# configuration. The default is "off": statistics made RocksDB 2x to 3.6x
# slower on a Linux runner (results/fillbench/2026-12-10-rocksdb-runner/),
# and its byte count then comes from the operating system. Before Dec 10
# every study ran RocksDB with statistics on.
#
# AMP_ARGS="<flag>..." adds harness flags to every run, for example
# "--settle-after-run" to measure the run phase again after compaction has
# settled (run.after_settle in each line).
set -euo pipefail
BIN=$1 OUT=$2 RUNS=$3
shift 3
WORKLOADS=("$@")
BASE_BIN=${BASE_BIN:-}
AMP_OPS=${AMP_OPS:-}
AMP_ROCKSDB_STATS=${AMP_ROCKSDB_STATS:-off}
read -r -a AMP_ARGS_A <<<"${AMP_ARGS:-}"
mkdir -p "$OUT"
[ -z "$BASE_BIN" ] || mkdir -p "$OUT/base"
one() { # binary, jsonl, label; reads engine, wl, run, extra
  echo "== run $run workload $wl $3 $engine ${threads:-} ${pick:-} load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null || sysctl -n vm.loadavg)"
  "$1" --engine "$engine" --workload "$wl" ${extra[@]+"${extra[@]}"} --seed "$run" \
    ${AMP_OPS:+--ops "$AMP_OPS"} ${AMP_ARGS_A[@]+"${AMP_ARGS_A[@]}"} \
    --dir "$OUT/work" --json "$2"
}
CONFIGS=("lsm 1 rr" "lsm 1 min" "lsm 4 rr" "lsm 4 min")
for level in $AMP_ROCKSDB_STATS; do CONFIGS+=("rocksdb $level"); done
n=${#CONFIGS[@]}
for run in $(seq 1 "$RUNS"); do
  for wl in "${WORKLOADS[@]}"; do
    for i in $(seq 0 $((n - 1))); do
      read -r engine threads pick <<<"${CONFIGS[$(((i + run - 1) % n))]}"
      extra=()
      if [ "$engine" = lsm ]; then
        extra=(--compaction-threads "$threads" --compaction-pick "$pick")
      else
        extra=(--rocksdb-stats "$threads")
      fi
      if [ -z "$BASE_BIN" ]; then
        one "$BIN" "$OUT/ycsb.jsonl" head
      elif [ "$engine" != lsm ]; then
        one "$BIN" "$OUT/ycsb.jsonl" both
        tail -n 1 "$OUT/ycsb.jsonl" >>"$OUT/base/ycsb.jsonl"
      elif [ $(((run + i) % 2)) -eq 0 ]; then
        one "$BIN" "$OUT/ycsb.jsonl" head
        one "$BASE_BIN" "$OUT/base/ycsb.jsonl" base
      else
        one "$BASE_BIN" "$OUT/base/ycsb.jsonl" base
        one "$BIN" "$OUT/ycsb.jsonl" head
      fi
    done
  done
done
rm -rf "$OUT/work"
