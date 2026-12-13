# Merge run: main against two candidates that both put the table cache on
# std's Mutex and split the block cache into more shards, keeping
# parking_lot on it: s64 (64 shards at the harness's 256 MiB) and s256
# (256 shards). YCSB A to F at 8 client threads, 8 rounds, then a profile
# pass per arm. Every arm is built from its own commit, fetched by SHA.
# SMOKE=1 changes only the record and operation counts and lets a non-tail
# runner finish.
set -euo pipefail
echo "== machine"; lscpu | grep -E 'Model name|^CPU\(s\)|Hypervisor'; uname -r; echo "nproc $(nproc)"; free -g | head -2
N=1000000
if [[ -n ${SMOKE:-} ]]; then N=100000; echo "SMOKE run: $N records and operations, otherwise the measured script; not a measurement"; fi
BASE=fffa32f4a9722ae163b953f02d114216a36f37f0
S64=2840c71e6e13e34db931caa3b98d0ac090860257
S256=4f94350673f1c3b3971d4011fa0bd402df4cb947
ARMS="base s64 s256"
commit_of() {
  case $1 in
    base) echo "$BASE" ;; s64) echo "$S64" ;; s256) echo "$S256" ;;
    *) echo "PIPELINE FAILED: no commit for $1" >&2; return 1 ;;
  esac
}
# Block-cache shards of each arm at the harness's --cache-mib 256, for
# shards.py; the table cache has 16 in every arm.
shards_of() {
  case $1 in
    base) echo 16 ;; s64) echo 64 ;; s256) echo 256 ;;
    *) echo "PIPELINE FAILED: no shard count for $1" >&2; return 1 ;;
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
[ "$(sha256sum bin/ycsb-* | awk '{print $1}' | sort -u | wc -l)" = 3 ] || { echo "PIPELINE FAILED: two arms built the same binary"; exit 1; }
D=$PWD/../ycsbdata
# Each round runs the three arms in one of six orders; over the 8 rounds
# each arm comes before each other arm in exactly 4. Main is first in
# round 1, and C runs first in each round, so round 1 sets the class early.
orders=("" "base s64 s256" "s256 s64 base" "base s256 s64" "s64 s256 base" "s64 base s256" "s256 base s64" "base s64 s256" "s256 s64 base")
conds=(c e a b d f)
for rd in 1 2 3 4 5 6 7 8; do
  for wl in "${conds[@]}"; do
    for arm in ${orders[$rd]}; do
      rm -rf "$D"
      echo "== run rd=$rd wl=$wl th=8 arm=$arm $(date -u +%H:%M:%SZ) load $(cut -d' ' -f1 /proc/loadavg)" | tee -a out/order.txt
      c=$(commit_of "$arm")
      if ! BENCH_COMMIT=$c "bin/ycsb-$arm" --engine lsm --settle-l0-empty --workload "$wl" --records $N --ops $N --threads 8 --seed $rd \
          --dir "$D" --json "out/$arm.jsonl" > out/last.txt 2>&1; then
        echo "rc!=0 on rd=$rd wl=$wl arm=$arm"; cat out/last.txt; exit 1
      fi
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
# Profile pass, after the timed rounds so the probes touch no timed run:
# every contended acquisition of a parking_lot RawMutex (lock_slow) or a std
# futex Mutex (lock_contended), timed from entry to return and keyed by the
# caller it returns to, and the long ones also by the lock's address (one
# lock per shard); and every time a client thread is switched out while
# still runnable (a yield inside sched_yield, or a preemption), with how
# long it stays off the CPU. 10 seconds of one long
# C run at 8 threads per arm, placed in the run phase by
# scripts/profile/runphase.*.
sudo apt-get install -y -qq bpftrace > /dev/null 2>&1 || echo "bpftrace install failed"
BT=$(command -v bpftrace || true); [ -n "$BT" ] || { echo "PIPELINE FAILED: no bpftrace"; exit 1; }
"$BT" --version
PN=30000000; WIN=10
# shellcheck source=../../../scripts/profile/runphase.sh
. scripts/profile/runphase.sh
for arm in $ARMS; do
  bin=$PWD/bin/ycsb-$arm
  pl=$(sudo "$BT" -l "uprobe:$bin:*8RawMutex9lock_slow" | head -n 1)
  sd=$(sudo "$BT" -l "uprobe:$bin:*5Mutex14lock_contended" | grep -i 'futex' | head -n 1 || true)
  [ -n "$pl" ] || { echo "PIPELINE FAILED: no parking_lot lock_slow in $arm"; exit 1; }
  if [[ $arm != base && -z $sd ]]; then echo "PIPELINE FAILED: no std futex Mutex::lock_contended in $arm"; exit 1; fi
  echo "probes $arm: $pl ${sd:-(no std futex Mutex::lock_contended)}"
  rm -rf "$D"
  "$bin" --engine lsm --settle-l0-empty --workload c --records $N --ops $PN --threads 8 --seed 9 \
    --dir "$D" --json "out/prof-$arm.jsonl" > "out/prof-$arm.txt" 2>&1 &
  pid=$!
  rp_wait_start $pid "out/prof-$arm.txt"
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
    rp_bt_lines $pid $WIN
    if [ -n "$sd" ]; then echo "END { clear(@t); clear(@ra); clear(@lk); clear(@u); clear(@rb); clear(@lb); clear(@pre); clear(@ky); clear(@iy); }"; else echo "END { clear(@t); clear(@ra); clear(@lk); clear(@pre); clear(@ky); clear(@iy); }"; fi
  } > "out/waits-$arm.bt"
  # shellcheck disable=SC2024  # the output files are ours; only bpftrace needs root
  sudo "$BT" -p $pid "out/waits-$arm.bt" > "out/waits-$arm.out" 2> "out/waits-$arm.err" || echo "bpftrace rc=$? for $arm"
  wait $pid || { echo "rc!=0 prof $arm"; cat "out/prof-$arm.txt"; exit 1; }
  head -n 3 "out/waits-$arm.err"
  python3 -I scripts/profile/runphase.py "$arm" "out/prof-$arm.jsonl" "$RP_TLOAD" "out/waits-$arm.out" > "out/ops-$arm.txt"
  python3 -I -c "import json,sys; r=json.loads(open(sys.argv[1]).read().splitlines()[-1]); print('PROF arm=%s p99_read=%s run_secs=%.1f' % (sys.argv[2], r['run']['per_op']['read']['p99_us'], r['run']['secs']))" "out/prof-$arm.jsonl" "$arm"
  ops=$(cat "out/ops-$arm.txt")
  python3 -I scripts/profile/waits.py "$arm" "out/waits-$arm.out" "$ops"
  python3 -I scripts/profile/shards.py "$arm" "out/waits-$arm.out" "$ops" "$(shards_of "$arm")" 16
  python3 -I scripts/profile/offcpu.py "$arm" "out/waits-$arm.out" "$ops" 8 "$(nproc)"
done
rm -rf "$D"
echo "== rows"; wc -l out/*.jsonl
echo "== order"; cat out/order.txt
for arm in $ARMS; do echo "== raw $arm"; cat "out/$arm.jsonl"; done
for arm in $ARMS; do echo "== waits $arm"; cat "out/waits-$arm.out"; done
echo "COMPLETE"
