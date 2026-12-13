# Dose run (prediction.md and its addendum): main against four arms that
# all put the table cache on std's Mutex and split the block cache, still
# on parking_lot, into 16 (s16, the table-cache run's candidate), 32 (s32),
# 48 (s48) or 64 (s64) shards at the harness's 256 MiB, and against RocksDB
# through the same harness (rocks: main plus --settle-l0-empty for RocksDB,
# statistics off). YCSB A to F at 8 client threads, 8 rounds, then two
# profile passes (C, then E) per arm of this engine. Every arm is built
# from its own commit, fetched by SHA. SMOKE=1 changes only the record and
# operation counts and the E window's length, and lets a non-tail runner
# finish.
set -euo pipefail
echo "== machine"; lscpu | grep -E 'Model name|^CPU\(s\)|Hypervisor'; uname -r; echo "nproc $(nproc)"; free -g | head -2
N=1000000
WINE=6
if [[ -n ${SMOKE:-} ]]; then N=100000; WINE=1; echo "SMOKE run: $N records and operations, E window ${WINE}s, otherwise the measured script; not a measurement"; fi
BASE=fffa32f4a9722ae163b953f02d114216a36f37f0
S16=f9a8045187f14a9ffb53a129fc297d1cf4cd82fe
S32=44df4b7a2e3cad89305a8af25891f39ce5022af0
S48=6a034ad23136015ae0829a7f404560d3c1c964cc
S64=2840c71e6e13e34db931caa3b98d0ac090860257
ROCKS=7c115a3eb91f14c5e72ab804ac94004caa6a93bb
ARMS="base s16 s32 s48 s64 rocks"
LSM_ARMS="base s16 s32 s48 s64"
commit_of() {
  case $1 in
    base) echo "$BASE" ;; s16) echo "$S16" ;; s32) echo "$S32" ;; s48) echo "$S48" ;;
    s64) echo "$S64" ;; rocks) echo "$ROCKS" ;;
    *) echo "PIPELINE FAILED: no commit for $1" >&2; return 1 ;;
  esac
}
# Block-cache shards of each arm at the harness's --cache-mib 256, for
# shards.py; the table cache has 16 in every arm.
shards_of() {
  case $1 in
    base) echo 16 ;; s16) echo 16 ;; s32) echo 32 ;; s48) echo 48 ;; s64) echo 64 ;;
    *) echo "PIPELINE FAILED: no shard count for $1" >&2; return 1 ;;
  esac
}
# The engine flags of each arm: RocksDB with its statistics off.
engine_of() {
  case $1 in
    rocks) echo "--engine rocksdb --rocksdb-stats off" ;;
    base | s16 | s32 | s48 | s64) echo "--engine lsm" ;;
    *) echo "PIPELINE FAILED: no engine for $1" >&2; return 1 ;;
  esac
}
export CARGO_TARGET_DIR=$PWD/../tgt
mkdir -p bin out
for arm in $ARMS; do
  c=$(commit_of "$arm")
  for _ in 1 2 3; do git fetch -q --depth 1 origin "$c" && break; echo "fetch $arm failed"; sleep 20; done
  [ "$(git rev-parse FETCH_HEAD)" = "$c" ] || { echo "PIPELINE FAILED: $arm is $(git rev-parse FETCH_HEAD), not $c"; exit 1; }
  git worktree add -q "../arm-$arm" FETCH_HEAD
  (cd "../arm-$arm" && git log --oneline -1 && cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1)
  cp ../tgt/release/ycsb "bin/ycsb-$arm"
  echo "commit $arm $c"
done
sha256sum bin/ycsb-*
[ "$(sha256sum bin/ycsb-* | awk '{print $1}' | sort -u | wc -l)" = 6 ] || { echo "PIPELINE FAILED: two arms built the same binary"; exit 1; }
D=$PWD/../ycsbdata
# Each round runs the six arms in one of eight orders: four orders and
# their reverses, so each arm comes before each other arm in exactly 4 of
# the 8 rounds. Main is first in round 1, and C runs first in each round,
# so round 1 sets the class early.
orders=("" "base s16 s32 s48 s64 rocks" "rocks s64 s48 s32 s16 base" "s32 s48 s64 rocks base s16" "s16 base rocks s64 s48 s32" "s64 rocks base s16 s32 s48" "s48 s32 s16 base rocks s64" "rocks s48 s16 base s64 s32" "s32 s64 base s16 s48 rocks")
conds=(c e a b d f)
for rd in 1 2 3 4 5 6 7 8; do
  for wl in "${conds[@]}"; do
    for arm in ${orders[$rd]}; do
      rm -rf "$D"
      echo "== run rd=$rd wl=$wl th=8 arm=$arm $(date -u +%H:%M:%SZ) load $(cut -d' ' -f1 /proc/loadavg)" | tee -a out/order.txt
      c=$(commit_of "$arm"); e=$(engine_of "$arm")
      # shellcheck disable=SC2086  # the engine flags are words
      if ! BENCH_COMMIT=$c "bin/ycsb-$arm" $e --settle-l0-empty --workload "$wl" --records $N --ops $N --threads 8 --seed $rd \
          --dir "$D" --json "out/$arm.jsonl" > out/last.txt 2>&1; then
        echo "rc!=0 on rd=$rd wl=$wl arm=$arm"; cat out/last.txt; exit 1
      fi
      # Every arm starts its run phase with an empty L0, RocksDB included.
      tail -n 1 "out/$arm.jsonl" | python3 -I -c "import json,sys; d=json.loads(sys.stdin.read()); assert d['settle_l0_empty'] is True, d['engine']" \
        || { echo "PIPELINE FAILED: rd=$rd wl=$wl arm=$arm: L0 not emptied"; exit 1; }
    done
    if [[ $rd == 1 && $wl == c ]]; then
      # The class is main's round-1 C read p99 at 8 threads: the phenomenon
      # the candidates are meant to remove must be there to be removed.
      p99=$(tail -n 1 out/base.jsonl | python3 -I -c "import json,sys; d=json.loads(sys.stdin.read()); assert d['workload']=='c' and d['threads']==8; print(d['run']['per_op']['read']['p99_us'])")
      cls=$(python3 -I -c "import sys; p=float(sys.argv[1]); print('tail' if p >= 80 else 'notail' if p < 40 else 'neither')" "$p99")
      echo "CLASS $cls: base C read p99 $p99 us in round 1"
      if [[ -z ${SMOKE:-} && $cls != tail ]]; then
        echo "STOP: class $cls; only a tail dispatch is scored"; for arm in $ARMS; do echo "== raw $arm"; cat "out/$arm.jsonl"; done; exit 0
      fi
    fi
  done
done
# Profile passes, after the timed rounds so the probes touch no timed run.
# Per pass, 8 client threads, the window placed in the run phase by
# scripts/profile/runphase.*:
# - every contended acquisition of a parking_lot RawMutex (lock_slow) or a
#   std futex Mutex (lock_contended), timed from entry to return, keyed by
#   the caller it returns to, and the long ones also by the lock's address
#   (one lock per shard);
# - every time a client thread is switched out while still runnable (a
#   yield inside sched_yield, or a preemption), with how long it stays off
#   the CPU;
# - every wake-up of a thread of the harness that slept, with how long it
#   then waits for a CPU, split by whether it slept inside DbInner::write
#   (group commit and the writer lock) or anywhere else. The marker is a
#   uprobe on the harness's <LsmStore as Store>::put, which wraps Db::put
#   and DbInner::write (inlined on Linux) and stays a symbol because the
#   harness calls it through dyn Store.
# C: 30,000,000 operations, 10 traced seconds. E: 1,000,000 operations, the
# timed rounds' count (no memtable flush in those runs), WINE traced seconds.
sudo apt-get install -y -qq bpftrace > /dev/null 2>&1 || echo "bpftrace install failed"
BT=$(command -v bpftrace || true); [ -n "$BT" ] || { echo "PIPELINE FAILED: no bpftrace"; exit 1; }
"$BT" --version
# shellcheck source=../../../scripts/profile/runphase.sh
. scripts/profile/runphase.sh
# prof <arm> <workload> <operations> <window seconds> <label>
prof() {
  local arm=$1 wl=$2 ops=$3 win=$4 lab=$5 bin pl sd wr pid wflag="" kflag=""
  bin=$PWD/bin/ycsb-$arm
  pl=$(sudo "$BT" -l "uprobe:$bin:*8RawMutex9lock_slow" | head -n 1)
  sd=$(sudo "$BT" -l "uprobe:$bin:*5Mutex14lock_contended" | grep -i 'futex' | head -n 1 || true)
  wr=$(sudo "$BT" -l "uprobe:$bin:*8LsmStore*5Store3put" | head -n 1)
  [ -n "$pl" ] || { echo "PIPELINE FAILED: no parking_lot lock_slow in $arm"; exit 1; }
  if [[ $arm != base && -z $sd ]]; then echo "PIPELINE FAILED: no std futex Mutex::lock_contended in $arm"; exit 1; fi
  [ -n "$wr" ] || { echo "PIPELINE FAILED: no <LsmStore as Store>::put in $arm"; exit 1; }
  echo "probes $lab: $pl ${sd:-(no std futex Mutex::lock_contended)} $wr"
  if [[ $wl != c ]]; then wflag=--writes-ok; kflag=--writes; fi
  rm -rf "$D"
  "$bin" --engine lsm --settle-l0-empty --workload "$wl" --records $N --ops "$ops" --threads 8 --seed 9 \
    --dir "$D" --json "out/prof-$lab.jsonl" > "out/prof-$lab.txt" 2>&1 &
  pid=$!
  rp_wait_start $pid "out/prof-$lab.txt"
  sleep 2
  {
    echo "${pl} /pid == $pid/ { @t[tid] = nsecs; @ra[tid] = *uptr((uint64 *)reg(\"sp\")); @lk[tid] = arg0; }"
    echo "${pl/uprobe:/uretprobe:} /@t[tid]/ { \$d = (nsecs - @t[tid]) / 1000; @n[\"pl\", usym(@ra[tid])] = count(); @s[\"pl\", usym(@ra[tid])] = sum(\$d); @w[\"pl\", usym(@ra[tid])] = hist(\$d); @c[\"pl\", usym(@ra[tid]), @lk[tid]] = count(); if (\$d >= 32) { @g32[\"pl\", usym(@ra[tid]), @lk[tid]] = count(); } if (\$d >= 512) { @g512[\"pl\", usym(@ra[tid]), @lk[tid]] = count(); } delete(@t[tid]); delete(@ra[tid]); delete(@lk[tid]); }"
    if [ -n "$sd" ]; then
      echo "${sd} /pid == $pid/ { @u[tid] = nsecs; @rb[tid] = *uptr((uint64 *)reg(\"sp\")); @lb[tid] = arg0; }"
      echo "${sd/uprobe:/uretprobe:} /@u[tid]/ { \$d = (nsecs - @u[tid]) / 1000; @n[\"std\", usym(@rb[tid])] = count(); @s[\"std\", usym(@rb[tid])] = sum(\$d); @w[\"std\", usym(@rb[tid])] = hist(\$d); @c[\"std\", usym(@rb[tid]), @lb[tid]] = count(); if (\$d >= 32) { @g32[\"std\", usym(@rb[tid]), @lb[tid]] = count(); } if (\$d >= 512) { @g512[\"std\", usym(@rb[tid]), @lb[tid]] = count(); } delete(@u[tid]); delete(@rb[tid]); delete(@lb[tid]); }"
    fi
    # Switched out while runnable: no sleep bits in prev_state (a preempted
    # task reports TASK_REPORT_MAX, 0x100, or 0). Inside sched_yield it is a
    # yield (parking_lot's SpinWait), otherwise a preemption.
    echo "tracepoint:syscalls:sys_enter_sched_yield /pid == $pid/ { @iy[tid] = 1; }"
    echo "tracepoint:syscalls:sys_exit_sched_yield /pid == $pid/ { delete(@iy[tid]); }"
    echo "tracepoint:sched:sched_switch /pid == $pid && (args.prev_state & 0xff) == 0/ { @pre[args.prev_pid] = nsecs; @ky[args.prev_pid] = @iy[args.prev_pid]; }"
    echo "tracepoint:sched:sched_switch /@pre[args.next_pid]/ { \$o = (nsecs - @pre[args.next_pid]) / 1000; if (@ky[args.next_pid]) { @yn = count(); if (\$o >= 32) { @y32 = count(); } if (\$o >= 512) { @y512 = count(); } } else { @pn = count(); if (\$o >= 32) { @p32 = count(); } if (\$o >= 512) { @p512 = count(); } } delete(@pre[args.next_pid]); delete(@ky[args.next_pid]); }"
    # Wake-to-run: a thread of the harness (seen switching out) that is
    # woken, until it is switched in; inside the write path or not.
    echo "${wr} /pid == $pid/ { @inw[tid] = 1; @wo = count(); }"
    echo "${wr/uprobe:/uretprobe:} /pid == $pid/ { delete(@inw[tid]); }"
    echo "tracepoint:sched:sched_switch /pid == $pid/ { @mine[tid] = 1; }"
    echo "tracepoint:sched:sched_wakeup /@mine[args.pid]/ { @wk[args.pid] = nsecs; @kw[args.pid] = @inw[args.pid]; }"
    echo "tracepoint:sched:sched_switch /@wk[args.next_pid]/ { \$l = (nsecs - @wk[args.next_pid]) / 1000; if (@kw[args.next_pid]) { @wwn = count(); @wwt = sum(\$l); if (\$l >= 32) { @ww32 = count(); } if (\$l >= 512) { @ww512 = count(); } } else { @wxn = count(); @wxt = sum(\$l); if (\$l >= 32) { @wx32 = count(); } if (\$l >= 512) { @wx512 = count(); } } delete(@wk[args.next_pid]); delete(@kw[args.next_pid]); }"
    rp_bt_lines $pid "$win"
    if [ -n "$sd" ]; then echo "END { clear(@t); clear(@ra); clear(@lk); clear(@u); clear(@rb); clear(@lb); clear(@pre); clear(@ky); clear(@iy); clear(@inw); clear(@mine); clear(@wk); clear(@kw); }"; else echo "END { clear(@t); clear(@ra); clear(@lk); clear(@pre); clear(@ky); clear(@iy); clear(@inw); clear(@mine); clear(@wk); clear(@kw); }"; fi
  } > "out/waits-$lab.bt"
  # shellcheck disable=SC2024  # the output files are ours; only bpftrace needs root
  sudo "$BT" -p $pid "out/waits-$lab.bt" > "out/waits-$lab.out" 2> "out/waits-$lab.err" || echo "bpftrace rc=$? for $lab"
  wait $pid || { echo "rc!=0 prof $lab"; cat "out/prof-$lab.txt"; exit 1; }
  head -n 3 "out/waits-$lab.err"
  # shellcheck disable=SC2086  # an empty flag must vanish
  python3 -I scripts/profile/runphase.py "$lab" "out/prof-$lab.jsonl" "$RP_TLOAD" "out/waits-$lab.out" $wflag > "out/ops-$lab.txt"
  python3 -I -c "import json,sys; r=json.loads(open(sys.argv[1]).read().splitlines()[-1]); po=r['run']['per_op']; print('PROF arm=%s %s run_secs=%.1f' % (sys.argv[2], ' '.join('p99_%s=%s' % (k, v['p99_us']) for k, v in sorted(po.items())), r['run']['secs']))" "out/prof-$lab.jsonl" "$lab"
  ops=$(cat "out/ops-$lab.txt")
  # shellcheck disable=SC2086
  python3 -I scripts/profile/waits.py "$lab" "out/waits-$lab.out" "$ops" $wflag
  python3 -I scripts/profile/shards.py "$lab" "out/waits-$lab.out" "$ops" "$(shards_of "$arm")" 16
  python3 -I scripts/profile/offcpu.py "$lab" "out/waits-$lab.out" "$ops" 8 "$(nproc)"
  # shellcheck disable=SC2086
  python3 -I scripts/profile/wake.py "$lab" "out/waits-$lab.out" "$ops" $kflag
}
LABS=""
for arm in $LSM_ARMS; do
  prof "$arm" c 30000000 10 "$arm"
  prof "$arm" e 1000000 "$WINE" "${arm}_e"
  LABS="$LABS $arm ${arm}_e"
done
rm -rf "$D"
echo "== rows"; wc -l out/*.jsonl
echo "== order"; cat out/order.txt
for arm in $ARMS; do echo "== raw $arm"; cat "out/$arm.jsonl"; done
for lab in $LABS; do echo "== waits $lab"; cat "out/waits-$lab.out"; done
echo "COMPLETE"
