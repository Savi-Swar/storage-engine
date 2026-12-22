#!/bin/bash
# EXPLORATORY, not scored: where the concurrent-insert build (ee31970, the
# first attempt's C) spends a 4-vCPU runner, and which knobs move it, before
# a second 500k prediction is written. Run through offload at ee31970 from
# the repo root with $OUT set. Patches ycsb in the runner's checkout only:
# env LSM_SPIN_US / LSM_IMM override handoff_spin / max_immutable_memtables.
set -u
OUT=${OUT:?}
mkdir -p "$OUT/rows" "$OUT/logs"
{
  echo "== lscpu"; lscpu
  echo "== nproc"; nproc
  echo "== memory"; free -m
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"
git rev-parse HEAD > "$OUT/commit.txt"

python3 -I - <<'PY' || exit 99
p = "src/bin/ycsb.rs"
t = open(p).read()
old = "        opts.l0_stop_trigger = usize::MAX;\n    }\n    opts\n}\n"
new = ("        opts.l0_stop_trigger = usize::MAX;\n    }\n"
       "    if let Ok(v) = std::env::var(\"LSM_SPIN_US\") {\n"
       "        opts.handoff_spin = std::time::Duration::from_micros(v.parse().unwrap());\n    }\n"
       "    if let Ok(v) = std::env::var(\"LSM_IMM\") {\n"
       "        opts.max_immutable_memtables = v.parse().unwrap();\n    }\n"
       "    opts\n}\n")
assert t.count(old) == 1, "patch anchor"
open(p, "w").write(t.replace(old, new))
PY
git diff --stat > "$OUT/patch.txt"; git diff >> "$OUT/patch.txt"

sudo apt-get update -q > "$OUT/logs/apt.log" 2>&1
sudo apt-get install -yq "linux-tools-$(uname -r)" linux-tools-common >> "$OUT/logs/apt.log" 2>&1 \
  || sudo apt-get install -yq linux-tools-azure linux-tools-common >> "$OUT/logs/apt.log" 2>&1
perf --version || echo "no perf"
sudo sysctl -w kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0 > /dev/null

T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --bin ycsb > "$OUT/logs/build.log" 2>&1 || { tail -30 "$OUT/logs/build.log"; exit 100; }
RUSTFLAGS="-C force-frame-pointers=yes" CARGO_TARGET_DIR=$PWD/../tgtfp cargo build --release --bin ycsb > "$OUT/logs/build-fp.log" 2>&1 || { tail -30 "$OUT/logs/build-fp.log"; exit 100; }
Y=$T/release/ycsb
YFP=$PWD/../tgtfp/release/ycsb

run() { # name, env assignments..., --, ycsb args
  local name=$1; shift
  local envs=()
  while [ "$1" != "--" ]; do envs+=("$1"); shift; done; shift
  rm -rf d
  env "${envs[@]}" timeout 900 "$Y" --engine lsm --seed 1 --dir d --json "$OUT/rows/$name.json" "$@" > "$OUT/logs/$name.log" 2>&1
  echo "$name rc=$? ${envs[*]} $* :: $(grep -h -m1 'writes/s' "$OUT/logs/$name.log")" | tee -a "$OUT/runs.txt"
}
R="--workload fillrandom --records 8000000 --value-size 100"
run c-1 -- $R --threads 8
run spin0-1 LSM_SPIN_US=0 -- $R --threads 8
run spin200 LSM_SPIN_US=200 -- $R --threads 8
run imm4 LSM_IMM=4 -- $R --threads 8
run ct2 -- $R --threads 8 --compaction-threads 2
run thr4 -- $R --threads 4
run nocomp -- $R --threads 8 --no-compaction
run c-2 -- $R --threads 8
run spin0-2 LSM_SPIN_US=0 -- $R --threads 8
run timed -- $R --threads 8 --time-write-path

prof() { # name, env...
  local name=$1; shift
  rm -rf d
  env "$@" "$YFP" --engine lsm --seed 1 --dir d --json "$OUT/rows/prof-$name.json" $R --threads 8 > "$OUT/logs/prof-$name.log" 2>&1 &
  local P=$!
  sleep 4
  perf record -a -g -F 499 -o perf.data -- sleep 8 2> "$OUT/logs/perf-record-$name.txt"
  wait $P; echo "prof-$name rc=$? $* :: $(grep -h -m1 'writes/s' "$OUT/logs/prof-$name.log")" | tee -a "$OUT/runs.txt"
  perf report -i perf.data --no-children --sort comm --stdio > "$OUT/by-thread-$name.txt" 2>/dev/null
  perf report -i perf.data --no-children --sort comm,symbol --stdio 2>/dev/null | head -n 200 > "$OUT/by-symbol-$name.txt"
  perf report -i perf.data --children --sort symbol --stdio 2>/dev/null | grep -E '^ +[0-9]' | head -n 120 > "$OUT/children-$name.txt"
  rm -f perf.data
}
prof c LSM_X=1
prof spin0 LSM_SPIN_US=0
rm -rf d
echo done
