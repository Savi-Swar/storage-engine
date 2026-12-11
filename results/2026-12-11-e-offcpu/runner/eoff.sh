set -euo pipefail
echo "== machine"; lscpu | grep -E 'Model name|^CPU\(s\)|Hypervisor'; uname -r; echo "nproc $(nproc)"; free -g | head -2
R=$PWD/results/2026-12-11-e-offcpu/runner
export CARGO_TARGET_DIR=$PWD/../tgt
export RUSTFLAGS="-C force-frame-pointers=yes"
cargo build --release --bin ycsb 2>&1 | tail -n 1
mkdir -p ../bin/base ../bin/m; cp ../tgt/release/ycsb ../bin/base/ycsb
BASE=$(git rev-parse HEAD); echo "commit base $BASE"
M=6dd3704e2a919736272701fbc5a5222e21d4915e
git config --global --add safe.directory "*" || true
for t in 1 2 3; do git fetch -q --depth 1 origin refs/heads/profile/try-stdmx2 && break; echo "fetch try $t failed"; sleep 20; done
[ "$(git rev-parse FETCH_HEAD)" = "$M" ] || { echo "profile/try-stdmx2 is not $M: $(git rev-parse FETCH_HEAD)"; exit 1; }
git worktree add -q ../m FETCH_HEAD
(cd ../m && git log --oneline -1 && cargo build --release --bin ycsb 2>&1 | tail -n 1)
cp ../tgt/release/ycsb ../bin/m/ycsb
sha256sum ../bin/base/ycsb ../bin/m/ycsb
sudo apt-get update -qq > /dev/null 2>&1 || true
sudo apt-get install -y -qq bpfcc-tools "linux-headers-$(uname -r)" > /dev/null 2>&1 || echo "bpfcc install failed"
OFF=$(command -v offcputime-bpfcc || ls /usr/sbin/offcputime-bpfcc 2>/dev/null || true); echo "offcputime $OFF"
[ -n "$OFF" ] || { echo "PIPELINE FAILED: no offcputime-bpfcc"; exit 1; }
# offcputime prints Rust symbols mangled; rustfilt demangles them in place.
cargo install -q rustfilt --locked 2>&1 | tail -n 2 || true
command -v rustfilt > /dev/null || export PATH=$HOME/.cargo/bin:$PATH
command -v rustfilt > /dev/null || { echo "PIPELINE FAILED: no rustfilt"; exit 1; }
D=$PWD/../ycsbdata; O=$PWD/../out; mkdir -p $O
# The smoke run is this script with SMOKE=1, which changes the record count only.
RECORDS=1000000; COPS=3000000; EOPS=6000000; WIN=15
if [[ -n ${SMOKE:-} ]]; then RECORDS=100000; echo "SMOKE run: 100,000 records, otherwise the measured script; not a measurement"; fi
# One sample: unix time, steal jiffies, total jiffies, procs_running.
sample() { awk -v t="$(date +%s.%N)" '/^cpu /{s=$9; tot=0; for(i=2;i<=NF;i++) tot+=$i} /^procs_running/{r=$2} END{print t, s, tot, r}' /proc/stat; }
run() {  # $1 arm, $2 workload, $3 ops, $4 profile(0/1)
  local arm=$1 wl=$2 ops=$3 prof=$4 c=$BASE
  [[ $arm == m ]] && c=$M
  rm -rf "$D"
  BENCH_COMMIT=$c ../bin/$arm/ycsb --engine lsm --workload $wl --records $RECORDS --ops $ops --threads 8 --seed 7 \
    --settle-l0-empty --dir "$D" --json $O/$arm-$wl.jsonl > $O/$arm-$wl.stdout 2> $O/$arm-$wl.stderr &
  local pid=$!
  until grep -q '\] load:' $O/$arm-$wl.stderr 2>/dev/null; do sleep 0.05; kill -0 $pid; done
  local tload=$(date +%s.%N)
  ( while kill -0 $pid 2>/dev/null; do sample; sleep 0.1; done ) > $O/$arm-$wl.samples &
  local qpid=$!
  local w0=0 w1=0
  if [[ $prof == 1 ]]; then
    # The run phase starts when the harness spawns its 8 client threads:
    # wait for the thread count to rise by 8 over its post-load value.
    local n0=$(ls /proc/$pid/task | wc -l)
    until [ "$(ls /proc/$pid/task 2>/dev/null | wc -l)" -ge $((n0 + 8)) ]; do sleep 0.05; kill -0 $pid; done
    local trun=$(date +%s.%N)
    sleep 2
    w0=$(date +%s.%N)
    echo "window: run phase seen $(python3 -I -c "import sys; print('%.2f' % (float(sys.argv[1]) - float(sys.argv[2])))" $trun $tload) s after the load line; offcputime started 2 s later"
    sudo $OFF -U -f -p $pid $WIN > $O/$arm-$wl.folded 2> $O/$arm-$wl.off.err || echo "offcputime rc=$?"
    w1=$(date +%s.%N)
  fi
  wait $pid || { echo "$arm $wl rc!=0"; cat $O/$arm-$wl.stderr; exit 1; }
  local tend=$(date +%s.%N)
  wait $qpid || true
  local p99 tput l0 op=read
  [[ $wl == e ]] && op=scan
  read p99 tput l0 < <(python3 -I -c "import json,sys; r=json.loads(open(sys.argv[1]).readline()); print(r['run']['per_op'][sys.argv[2]]['p99_us'], r['run']['ops_per_sec'], r['load']['engine_stats_after_settle']['levels'][0][0])" $O/$arm-$wl.jsonl $op)
  # Run phase = from the load line plus the row's settle time, for the row's run seconds.
  local ph=$(python3 -I - $O/$arm-$wl.samples $O/$arm-$wl.jsonl $tload $tend $w0 $w1 <<'PY'
import json, sys
f, row, tload, tend, w0, w1 = sys.argv[1], sys.argv[2], *map(float, sys.argv[3:])
r = json.loads(open(row).readline())
start = tload + r["load"]["settle_secs"]
tend = start + r["run"]["secs"]
s = [list(map(float, l.split())) for l in open(f) if len(l.split()) == 4]
s = [x for x in s if start <= x[0] <= tend]
if len(s) < 2:
    print("phase_samples=%d steal_share=NA runq_mean=NA runq_max=NA window_inside=NA" % len(s))
else:
    steal = (s[-1][1] - s[0][1]) / max(s[-1][2] - s[0][2], 1)
    q = [x[3] for x in s]
    inside = "NA" if w0 == 0 else str(start <= w0 and w1 <= tend)
    print("phase_samples=%d steal_share=%.4f runq_mean=%.2f runq_max=%d window_inside=%s" % (len(s), steal, sum(q) / len(q), max(q), inside))
PY
)
  echo "RUN arm=$arm wl=$wl ops=$ops p99_${op}=$p99 ops_per_sec=$tput l0_after_settle=$l0 threads=8 nproc=$(nproc) $ph"
  if [[ $prof == 1 && $ph != *"window_inside=True"* ]]; then echo "PIPELINE FAILED: profile window not inside the run phase ($ph)"; exit 1; fi
  if [[ $ph == *"steal_share=NA"* ]]; then echo "PIPELINE FAILED: no run-phase samples for $arm $wl"; exit 1; fi
  echo "== row $arm $wl"; cat $O/$arm-$wl.jsonl
  if [[ $prof == 1 ]]; then
    echo "== offcputime stderr $arm $wl (head)"; head -5 $O/$arm-$wl.off.err || true
    echo "== folded lines $arm $wl: $(wc -l < $O/$arm-$wl.folded)"
    rustfilt < $O/$arm-$wl.folded > $O/$arm-$wl.dem
    echo "== sample stacks $arm $wl (demangled, first 3, cut)"; sort -t' ' -k2 -rn $O/$arm-$wl.dem 2>/dev/null | head -3 | cut -c1-700 || true
    python3 -I $R/offbuckets.py $arm 0 < $O/$arm-$wl.dem | tee $O/$arm-$wl.off.json | sed 's/^/OFFBUCKETS /'
    python3 -I -c "
import json, sys
d = json.load(open(sys.argv[1]))
t = d['client_offcpu_us']; un = d['buckets_us'].get('not_unwound', 0)
ok = t > 0 and (t - un) >= 0.8 * t and len([s for s, c in d['top_stacks'] if s != '(none)']) > 0
print(('PIPELINE ok' if ok else 'PIPELINE EMPTY'), d['arm'], 'client_offcpu_us', t, 'unwound share %.3f' % ((t - un) / max(t, 1)))
sys.exit(0 if ok else 1)
" $O/$arm-$wl.off.json || { echo "PIPELINE FAILED for $arm $wl"; exit 1; }
  fi
}
run base c $COPS 0
p99=$(python3 -I -c "import json,sys; print(json.loads(open(sys.argv[1]).readline())['run']['per_op']['read']['p99_us'])" $O/base-c.jsonl)
cls=$(python3 -I -c "import sys; p=float(sys.argv[1]); print('tail' if p >= 80 else 'notail' if p < 40 else 'neither')" "$p99")
echo "CLASS $cls: base C read p99 $p99 us"
run m c $COPS 0
run base e $EOPS 1
run m e $EOPS 1
rm -rf "$D"
echo "COMPLETE"
