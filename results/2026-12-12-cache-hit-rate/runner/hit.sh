# Block cache hit rate on YCSB C and E (main + counters), and futex /
# sched_yield counts per operation on C for main, m and clock. Run by
# offload at this commit (main + counters). SMOKE=1 changes only the
# record and operation counts.
set -euo pipefail
echo "== machine"; lscpu | grep -E 'Model name|^CPU\(s\)|Hypervisor'; uname -r; echo "nproc $(nproc)"
N=1000000; NS=60000000; WIN=10
if [[ -n ${SMOKE:-} ]]; then N=100000; echo "SMOKE run: 100,000 records for part 1 and part 2 loads, otherwise the measured script; not a measurement"; fi
sudo apt-get install -y -qq bpfcc-tools > /dev/null 2>&1 || true
SC=$(command -v syscount-bpfcc || true); [ -n "$SC" ] || { echo "PIPELINE FAILED: no syscount-bpfcc"; exit 1; }
export CARGO_TARGET_DIR=$PWD/../tgt
cargo build --release --bin ycsb 2>&1 | tail -n 1
mkdir -p bin out; cp ../tgt/release/ycsb bin/ycsb-base
BASE=$(git rev-parse HEAD); echo "commit base $BASE"
M=6dd3704e2a919736272701fbc5a5222e21d4915e
CLOCK=404af071f19b275302600e87b560b3d2db6c33a8
for arm in m clock; do
  ref=$([[ $arm == m ]] && echo refs/heads/profile/try-stdmx2 || echo $CLOCK)
  for _ in 1 2 3; do git fetch -q --depth 1 origin $ref && break; sleep 20; done
  got=$(git rev-parse FETCH_HEAD); want=$([[ $arm == m ]] && echo $M || echo $CLOCK)
  [[ $got == "$want" ]] || { echo "$arm is $got, not $want"; exit 1; }
  git worktree add -q ../$arm FETCH_HEAD
  (cd ../$arm && cargo build --release --bin ycsb 2>&1 | tail -n 1)
  cp ../tgt/release/ycsb bin/ycsb-$arm
done
sha256sum bin/*
D=$PWD/../ycsbdata
hitline() {
  python3 -I -c "
import json, sys
r = json.loads(open(sys.argv[1]).read().splitlines()[-1])
a, b = r['load']['engine_stats_after_settle'], r['engine_stats']
h, m = b['block_cache_hits'] - a['block_cache_hits'], b['block_cache_misses'] - a['block_cache_misses']
op = 'scan' if r['workload'] == 'e' else 'read'
n = r['run']['per_op'][op]['count']
print(f\"HIT wl={r['workload']} seed={r['seed']} hits={h} misses={m} hit_rate={h / max(h + m, 1):.4f} lookups_per_{op}={(h + m) / n:.2f} misses_per_{op}={m / n:.3f} p99_{op}={r['run']['per_op'][op]['p99_us']}\")
" "$1"
}
# Part 1: hit rate on main, at the A/B's size, two rounds.
for rd in 1 2; do
  for wl in c e; do
    rm -rf "$D"
    BENCH_COMMIT=$BASE bin/ycsb-base --engine lsm --settle-l0-empty --workload $wl --records $N --ops $N --threads 8 --seed $rd \
      --dir "$D" --json out/hit.jsonl > out/last.txt 2>&1 || { echo "rc!=0 hit $wl $rd"; cat out/last.txt; exit 1; }
    tail -n 1 out/hit.jsonl > out/one.jsonl; hitline out/one.jsonl
    if [[ $rd == 1 && $wl == c ]]; then
      p99=$(python3 -I -c "import json,sys; print(json.loads(open(sys.argv[1]).read())['run']['per_op']['read']['p99_us'])" out/one.jsonl)
      cls=$(python3 -I -c "import sys; p=float(sys.argv[1]); print('tail' if p >= 80 else 'notail' if p < 40 else 'neither')" "$p99")
      echo "CLASS $cls: base C read p99 $p99 us in round 1"
    fi
  done
done
# Part 2: syscalls per operation on C, 10 s window starting 2 s after the
# client threads appear, per arm.
for arm in base m clock; do
  rm -rf "$D"
  bin/ycsb-$arm --engine lsm --settle-l0-empty --workload c --records $N --ops $NS --threads 8 --seed 7 \
    --dir "$D" --json out/sc-$arm.jsonl > out/sc-$arm.txt 2>&1 &
  pid=$!
  # Thread count at launch, as in the E profile's driver: the run phase
  # starts when the harness spawns its 8 client threads.
  n0=$(ls /proc/$pid/task | wc -l)
  # Load and settle first: wait for the 8 client threads of the run phase.
  until [ "$(ls /proc/$pid/task 2>/dev/null | wc -l)" -ge $((n0 + 8)) ]; do sleep 0.05; kill -0 $pid; done
  sleep 2
  w0=$(date +%s.%N)
  # shellcheck disable=SC2024  # the output files are ours; only syscount needs root
  sudo $SC -p $pid -d $WIN -T 30 > out/sc-$arm.counts 2> out/sc-$arm.err || echo "syscount rc=$?"
  w1=$(date +%s.%N)
  wait $pid || { echo "rc!=0 sc $arm"; cat out/sc-$arm.txt; exit 1; }
  python3 -I -c "
import json, re, sys
arm, w0, w1, win = sys.argv[1], float(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4])
r = json.loads(open(f'out/sc-{arm}.jsonl').read().splitlines()[-1])
# syscount traces for win seconds after its program compiles and attaches.
ops = r['run']['ops_per_sec'] * win
c = {}
for line in open(f'out/sc-{arm}.counts'):
    m = re.match(r'\s*(\w+)\s+(\d+)\s*$', line)
    if m: c[m[1]] = int(m[2])
assert c, 'no syscount lines'
tstart = w0 - 2  # the window starts 2 s after the run phase is seen
assert r['run']['secs'] >= (w1 - tstart) + 0.5, 'PIPELINE FAILED: run phase %.1f s shorter than the window' % r['run']['secs']
print(f\"SYSCALLS arm={arm} window_s={win:.1f} attach_s={w1 - w0 - win:.1f} ops_in_window={ops:.0f} futex_per_kop={1000 * c.get('futex', 0) / ops:.2f} sched_yield_per_kop={1000 * c.get('sched_yield', 0) / ops:.2f} p99_read={r['run']['per_op']['read']['p99_us']} run_secs={r['run']['secs']:.1f}\")
" $arm $w0 $w1 $WIN
  head -12 out/sc-$arm.counts
done
rm -rf "$D"
echo COMPLETE
