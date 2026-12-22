#!/bin/bash
# EXPLORATORY, not scored: a pause-instruction spin before the yield loop in
# rt::spin_until, on the concurrent-insert build (ee31970). Env LSM_PAUSE_NS
# sets the pause phase (0 = ee31970 as is; >= 50000 = no yields within the
# 50 us handoff budget). Patched in the runner's checkout only. Run through
# offload at ee31970 from the repo root with $OUT set.
set -u
OUT=${OUT:?}
mkdir -p "$OUT/rows" "$OUT/logs"
{ echo "== lscpu"; lscpu; echo "== nproc"; nproc; } > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"
git rev-parse HEAD > "$OUT/commit.txt"

python3 -I - <<'PY' || exit 99
p = "src/rt.rs"
t = open(p).read()
old = """    let t = Instant::now();
    loop {
        std::thread::yield_now();
        if ready() {
            return true;
        }
        if t.elapsed() >= budget {
            return false;
        }
    }
}
"""
new = """    let t = Instant::now();
    let pause = Duration::from_nanos(pause_ns()).min(budget);
    if !pause.is_zero() {
        let mut i = 0u32;
        loop {
            std::hint::spin_loop();
            if ready() {
                return true;
            }
            i = i.wrapping_add(1);
            if i % 32 == 0 && t.elapsed() >= pause {
                break;
            }
        }
        if t.elapsed() >= budget {
            return false;
        }
    }
    loop {
        std::thread::yield_now();
        if ready() {
            return true;
        }
        if t.elapsed() >= budget {
            return false;
        }
    }
}

fn pause_ns() -> u64 {
    static P: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *P.get_or_init(|| {
        std::env::var("LSM_PAUSE_NS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    })
}
"""
assert t.count(old) == 1, "patch anchor"
open(p, "w").write(t.replace(old, new))
PY
git diff > "$OUT/patch.txt"

sudo apt-get update -q > "$OUT/logs/apt.log" 2>&1
sudo apt-get install -yq "linux-tools-$(uname -r)" linux-tools-common >> "$OUT/logs/apt.log" 2>&1 \
  || sudo apt-get install -yq linux-tools-azure linux-tools-common >> "$OUT/logs/apt.log" 2>&1
sudo sysctl -w kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0 > /dev/null

T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --bin ycsb > "$OUT/logs/build.log" 2>&1 || { tail -30 "$OUT/logs/build.log"; exit 100; }
Y=$T/release/ycsb

run() { # name, pause_ns, extra ycsb args...
  local name=$1 p=$2; shift 2
  rm -rf d
  LSM_PAUSE_NS=$p timeout 900 "$Y" --engine lsm --seed 1 --dir d --json "$OUT/rows/$name.json" "$@" > "$OUT/logs/$name.log" 2>&1
  echo "$name rc=$? pause=$p $* :: $(grep -h -m1 'writes/s' "$OUT/logs/$name.log")" | tee -a "$OUT/runs.txt"
}
R="--workload fillrandom --records 8000000 --value-size 100 --threads 8"
for round in 1 2; do
  if [ $round = 1 ]; then order="0 1000 3000 10000 50000"; else order="50000 10000 3000 1000 0"; fi
  for p in $order; do run "p$p-r$round" $p $R; done
done
run "p3000-timed" 3000 $R --time-write-path
run "p0-timed" 0 $R --time-write-path

rm -rf d
LSM_PAUSE_NS=3000 "$Y" --engine lsm --seed 1 --dir d --json "$OUT/rows/prof-p3000.json" $R > "$OUT/logs/prof-p3000.log" 2>&1 &
P=$!
sleep 4
perf record -a -F 499 -o perf.data -- sleep 8 2> "$OUT/logs/perf-record.txt"
wait $P; echo "prof-p3000 rc=$? :: $(grep -h -m1 'writes/s' "$OUT/logs/prof-p3000.log")" | tee -a "$OUT/runs.txt"
perf report -i perf.data --no-children --sort comm,symbol --stdio 2>/dev/null | grep -E '^ +[0-9]' | head -n 60 > "$OUT/by-symbol-p3000.txt"
rm -rf d perf.data
echo done
