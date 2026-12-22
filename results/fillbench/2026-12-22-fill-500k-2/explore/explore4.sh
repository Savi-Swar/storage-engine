#!/bin/bash
# EXPLORATORY, not scored: shorter follower spins on the concurrent-insert
# build (ee31970), so fewer threads compete for the 4 vCPUs while the leader
# keeps its 50 us lock spin. Env LSM_FSPIN_US overrides follower_spin (the
# handoff wait and wait_visible); LSM_VSPIN_US overrides wait_visible's alone.
# Patched in the runner's checkout only. Run through offload at ee31970.
set -u
OUT=${OUT:?}
mkdir -p "$OUT/rows" "$OUT/logs"
{ echo "== lscpu"; lscpu; echo "== nproc"; nproc; } > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"
git rev-parse HEAD > "$OUT/commit.txt"

python3 -I - <<'PY' || exit 99
p = "src/db.rs"
t = open(p).read()
reps = [
    ("            SyncPolicy::Never => self.opts.handoff_spin,\n        }\n    }\n",
     "            SyncPolicy::Never => env_us(\"LSM_FSPIN_US\").unwrap_or(self.opts.handoff_spin),\n        }\n    }\n"),
    ("        if rt::spin_until(self.follower_spin(), || {\n",
     "        if rt::spin_until(env_us(\"LSM_VSPIN_US\").unwrap_or(self.follower_spin()), || {\n"),
]
for a, b in reps:
    assert t.count(a) == 1, a[:50]
    t = t.replace(a, b)
t += """
fn env_us(name: &str) -> Option<Duration> {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).map(Duration::from_micros)
}
"""
open(p, "w").write(t)
PY
git diff > "$OUT/patch.txt"

T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --bin ycsb > "$OUT/logs/build.log" 2>&1 || { tail -30 "$OUT/logs/build.log"; exit 100; }
Y=$T/release/ycsb

run() { # name, env assignment or "-", extra ycsb args...
  local name=$1 e=$2; shift 2
  rm -rf d
  if [ "$e" = "-" ]; then e="LSM_NONE=1"; fi
  env "$e" timeout 900 "$Y" --engine lsm --seed 1 --dir d --json "$OUT/rows/$name.json" "$@" > "$OUT/logs/$name.log" 2>&1
  echo "$name rc=$? $e :: $(grep -h -m1 'writes/s' "$OUT/logs/$name.log")" | tee -a "$OUT/runs.txt"
}
R="--workload fillrandom --records 8000000 --value-size 100 --threads 8"
V=("base -" "f0 LSM_FSPIN_US=0" "f5 LSM_FSPIN_US=5" "f20 LSM_FSPIN_US=20" "v0 LSM_VSPIN_US=0")
for round in 1 2; do
  if [ $round = 1 ]; then idx="0 1 2 3 4"; else idx="4 3 2 1 0"; fi
  for i in $idx; do set -- ${V[$i]}; run "$1-r$round" "$2" $R; done
done
rm -rf d
echo done
