#!/bin/bash
# EXPLORATORY, not scored (harness v3: workers follow leader changes; a
# cut-short leg drains 10 s in the background; unanswered puts are read back):
# replicated write throughput on one 4-vCPU runner,
# 3 rkv nodes, 1 -> 3 -> 6 -> 12 shards (docs/cluster-throughput.md). No fsync
# (--no-sync), 100 B values, pipelined puts. Two rounds, the second in
# reverse order; two runs with the Raft log fsynced for reference. Every run's
# JSON line goes to $OUT/runs.jsonl and to $OUT/rows/<name>.json. Run through
# offload from the repo root with $OUT set.
set -u
OUT=${OUT:?}
mkdir -p "$OUT/rows" "$OUT/logs"
{ echo "== lscpu"; lscpu; echo "== nproc"; nproc; echo "== memory"; free -m; } > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"
git rev-parse HEAD > "$OUT/commit.txt"
cargo build --release --bin clusterload --bin rkv > "$OUT/logs/build.log" 2>&1 || { tail -30 "$OUT/logs/build.log"; exit 100; }
B=target/release

run() { # name, clusterload args...
  local name=$1; shift
  rm -rf cl-data
  timeout 400 "$B/clusterload" --rkv "$B/rkv" --dir cl-data --label "$name" --secs 10 --warmup 2 \
    --base-port 24000 --out "$OUT/runs.jsonl" "$@" > "$OUT/rows/$name.json" 2> "$OUT/logs/$name.err"
  local rc=$?
  echo "$name rc=$rc $* :: $(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(round(d["ok_per_sec"]), d["window_kinds"], "reroutes", d["reroutes"], "stalls", d["stalls"], "unanswered", d["unanswered"], d["unanswered_readback"], "late", d["late_kinds"], d["late_max_ms"], "terms", d["terms_before"], d["terms_after"], "cpu", d["cpu_ticks"], d["errors"][:1])' "$OUT/rows/$name.json" 2>&1)" | tee -a "$OUT/runs.txt"
}
CONFIGS=()
for s in 1 3 6 12; do
  CONFIGS+=("s$s-c1-d64 --shards $s --conns 1 --depth 64")
  CONFIGS+=("s$s-c1-d512 --shards $s --conns 1 --depth 512")
  CONFIGS+=("s$s-c4-d64 --shards $s --conns 4 --depth 64")
done
# Election timeout 50 ticks (500 ms) instead of rkv's 15: is leader churn
# under a saturated CPU what limits throughput?
for s in 1 3 12; do
  CONFIGS+=("s$s-c4-d64-e50 --shards $s --conns 4 --depth 64 --election-tick 50")
done
n=${#CONFIGS[@]}
for round in 1 2; do
  for ((k = 0; k < n; k++)); do
    if [ $round = 1 ]; then i=$k; else i=$((n - 1 - k)); fi
    set -- ${CONFIGS[$i]}
    name=$1; shift
    run "$name-r$round" "$@"
  done
done
run "sync-s1-c1-d64" --shards 1 --conns 1 --depth 64 --sync
run "sync-s3-c1-d64" --shards 3 --conns 1 --depth 64 --sync
rm -rf cl-data
echo done
