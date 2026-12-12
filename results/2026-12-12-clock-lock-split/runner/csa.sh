# Which lock carries the CLOCK arm's C tail: a 2x2 of std's Mutex against
# parking_lot's on the CLOCK cache's rings (the block cache's insert path)
# and on the sharded LRU (the table cache), plus main as the tail gate.
# YCSB C at 8 and 4 client threads and E at 8. Run by offload at the
# prediction's commit (the csm arm); the others are fetched and checked by
# SHA. SMOKE=1 changes only the record and operation counts.
set -euo pipefail
echo "== machine"; lscpu | grep -E 'Model name|^CPU\(s\)|Hypervisor'; uname -r; echo "nproc $(nproc)"; free -g | head -2
N=1000000
if [[ -n ${SMOKE:-} ]]; then N=100000; echo "SMOKE run: $N records and operations, otherwise the measured script; not a measurement"; fi
export CARGO_TARGET_DIR=$PWD/../tgt
cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1
mkdir -p bin out; cp ../tgt/release/ycsb bin/ycsb-csm
CSM=$(git rev-parse HEAD); echo "commit csm $CSM"
BASE=96ba51e9f0f5f1d07729d5deb9c487aab4e1238a
CLOCK=404af071f19b275302600e87b560b3d2db6c33a8
CTC=fa6349caecd26f51b1a95a4f4dcccc498797fb37
CBOTH=110feaa4044778a115fbfe9de2db286ccfbae6f1
commit_of() {
  case $1 in
    base) echo "$BASE" ;; clock) echo "$CLOCK" ;; csm) echo "$CSM" ;; ctc) echo "$CTC" ;; cboth) echo "$CBOTH" ;;
    *) echo "PIPELINE FAILED: no commit for $1" >&2; return 1 ;;
  esac
}
fetch_arm() { # name ref sha
  local _
  for _ in 1 2 3; do git fetch -q --depth 1 origin "$2" && break; echo "fetch $2 failed"; sleep 20; done
  [ "$(git rev-parse FETCH_HEAD)" = "$3" ] || { echo "PIPELINE FAILED: $2 is $(git rev-parse FETCH_HEAD), not $3"; exit 1; }
  git worktree add -q "../$1" FETCH_HEAD
  (cd "../$1" && git log --oneline -1 && cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1)
  cp ../tgt/release/ycsb "bin/ycsb-$1"
}
fetch_arm base "$BASE" "$BASE"  # main at the prediction, by SHA
fetch_arm clock refs/heads/profile/try-clock "$CLOCK"
fetch_arm ctc refs/heads/profile/try-clock-tcstd "$CTC"
fetch_arm cboth refs/heads/profile/try-clock-bothstd "$CBOTH"
sha256sum bin/ycsb-*
[ "$(sha256sum bin/ycsb-* | awk '{print $1}' | sort -u | wc -l)" = 5 ] || { echo "PIPELINE FAILED: two arms built the same binary"; exit 1; }
D=$PWD/../ycsbdata
# main first in every round (the gate and a reference, not scored against);
# the four CLOCK variants in a Williams square, repeated, so each pair runs
# in each order in 4 of the 8 rounds.
perms=("" "clock csm cboth ctc" "csm ctc clock cboth" "ctc cboth csm clock" "cboth clock ctc csm")
perms+=("${perms[@]:1}")
conds=(c:8 c:4 e:8)
for rd in 1 2 3 4 5 6 7 8; do
  for cond in "${conds[@]}"; do
    wl=${cond%%:*}; th=${cond##*:}
    for arm in base ${perms[$rd]}; do
      rm -rf "$D"
      echo "== run rd=$rd wl=$wl th=$th arm=$arm $(date -u +%H:%M:%SZ) load $(cut -d' ' -f1 /proc/loadavg)" | tee -a out/order.txt
      c=$(commit_of "$arm")
      if ! BENCH_COMMIT=$c "bin/ycsb-$arm" --engine lsm --settle-l0-empty --workload "$wl" --records $N --ops $N --threads "$th" --seed $rd \
          --dir "$D" --json "out/$arm.jsonl" > out/last.txt 2>&1; then
        echo "rc!=0 on rd=$rd wl=$wl th=$th arm=$arm"; cat out/last.txt; exit 1
      fi
    done
    if [[ $rd == 1 && $cond == c:8 ]]; then
      # GATE names the arm whose round-1 C read p99 at 8 threads sets the
      # class: main by the prediction, clock in the dispatches its addendum adds.
      p99=$(tail -n 1 "out/${GATE:-base}.jsonl" | python3 -I -c "import json,sys; d=json.loads(sys.stdin.read()); assert d['workload']=='c' and d['threads']==8; print(d['run']['per_op']['read']['p99_us'])")
      cls=$(python3 -I -c "import sys; p=float(sys.argv[1]); print('tail' if p >= 80 else 'notail' if p < 40 else 'neither')" "$p99")
      echo "CLASS $cls: ${GATE:-base} C read p99 $p99 us in round 1"
      if [[ -z ${SMOKE:-} && $cls != tail ]]; then
        echo "STOP: class $cls; only a tail dispatch is scored"; for arm in base clock csm ctc cboth; do echo "== raw $arm"; cat "out/$arm.jsonl"; done; exit 0
      fi
    fi
  done
done
# Profile pass, after the timed rounds so the probes touch no timed run:
# every contended acquisition of a parking_lot RawMutex (lock_slow) or a std
# futex Mutex (lock_contended), timed from entry to return and keyed by the
# caller it returns to, during 10 seconds of one long C run at 8 threads
# per arm. Durations are the measure; counts are context.
sudo apt-get install -y -qq bpftrace > /dev/null 2>&1 || echo "bpftrace install failed"
BT=$(command -v bpftrace || true); [ -n "$BT" ] || { echo "PIPELINE FAILED: no bpftrace"; exit 1; }
"$BT" --version
PN=30000000; WIN=10
for arm in base clock csm ctc cboth; do
  bin=$PWD/bin/ycsb-$arm
  pl=$(sudo "$BT" -l "uprobe:$bin:*8RawMutex9lock_slow" | head -n 1)
  sd=$(sudo "$BT" -l "uprobe:$bin:*5Mutex14lock_contended" | grep -i 'futex' | head -n 1 || true)
  [ -n "$pl" ] || { echo "PIPELINE FAILED: no parking_lot lock_slow in $arm"; exit 1; }
  echo "probes $arm: $pl ${sd:-(no std futex Mutex::lock_contended)}"
  {
    echo "${pl}{ @t[tid] = nsecs; @ra[tid] = *uptr((uint64 *)reg(\"sp\")); }"
    echo "${pl/uprobe:/uretprobe:} /@t[tid]/ { \$d = (nsecs - @t[tid]) / 1000; @n[\"pl\", usym(@ra[tid])] = count(); @s[\"pl\", usym(@ra[tid])] = sum(\$d); @w[\"pl\", usym(@ra[tid])] = hist(\$d); delete(@t[tid]); delete(@ra[tid]); }"
    if [ -n "$sd" ]; then
      echo "${sd}{ @u[tid] = nsecs; @rb[tid] = *uptr((uint64 *)reg(\"sp\")); }"
      echo "${sd/uprobe:/uretprobe:} /@u[tid]/ { \$d = (nsecs - @u[tid]) / 1000; @n[\"std\", usym(@rb[tid])] = count(); @s[\"std\", usym(@rb[tid])] = sum(\$d); @w[\"std\", usym(@rb[tid])] = hist(\$d); delete(@u[tid]); delete(@rb[tid]); }"
    fi
    echo "interval:s:$WIN { clear(@t); clear(@ra); clear(@u); clear(@rb); exit(); }"
  } > "out/waits-$arm.bt"
  rm -rf "$D"
  "$bin" --engine lsm --settle-l0-empty --workload c --records $N --ops $PN --threads 8 --seed 9 \
    --dir "$D" --json "out/prof-$arm.jsonl" > "out/prof-$arm.txt" 2>&1 &
  pid=$!
  # The load also runs on 8 threads: wait for its end (the harness prints
  # "] load:"), then for 8 more threads, the run phase's clients.
  until grep -q '\] load:' "out/prof-$arm.txt" 2>/dev/null; do sleep 0.05; kill -0 $pid; done
  tload=$(date +%s.%N)
  n0=$(ls /proc/$pid/task | wc -l)
  until [ "$(ls /proc/$pid/task 2>/dev/null | wc -l)" -ge $((n0 + 8)) ]; do sleep 0.05; kill -0 $pid; done
  tstart=$(date +%s.%N); sleep 2
  echo "window $arm: run phase seen $(python3 -I -c "import sys; print('%.2f' % (float(sys.argv[1]) - float(sys.argv[2])))" "$tstart" "$tload") s after the load line; bpftrace started 2 s later"
  # shellcheck disable=SC2024  # the output files are ours; only bpftrace needs root
  sudo "$BT" -p $pid "out/waits-$arm.bt" > "out/waits-$arm.out" 2> "out/waits-$arm.err" || echo "bpftrace rc=$? for $arm"
  w1=$(date +%s.%N)
  wait $pid || { echo "rc!=0 prof $arm"; cat "out/prof-$arm.txt"; exit 1; }
  head -n 3 "out/waits-$arm.err"
  python3 -I -c "
import json, sys
r = json.loads(open(sys.argv[1]).read().splitlines()[-1])
tstart, w1 = float(sys.argv[2]), float(sys.argv[3])
assert r['run']['secs'] >= (w1 - tstart) + 0.5, 'PIPELINE FAILED: run phase %.1f s shorter than the window' % r['run']['secs']
print('%.0f' % (r['run']['ops_per_sec'] * float(sys.argv[4])))
print('PROF arm=%s p99_read=%s run_secs=%.1f window_end_after_start_s=%.1f' % (sys.argv[5], r['run']['per_op']['read']['p99_us'], r['run']['secs'], w1 - tstart), file=sys.stderr)
" "out/prof-$arm.jsonl" "$tstart" "$w1" "$WIN" "$arm" > "out/ops-$arm.txt"
  python3 -I results/2026-12-12-clock-lock-split/runner/waits.py "$arm" "out/waits-$arm.out" "$(cat "out/ops-$arm.txt")"
done
rm -rf "$D"
echo "== rows"; wc -l out/*.jsonl
echo "== order"; cat out/order.txt
for arm in base clock csm ctc cboth; do echo "== raw $arm"; cat "out/$arm.jsonl"; done
for arm in base clock csm ctc cboth; do echo "== waits $arm"; cat "out/waits-$arm.out"; done
echo "COMPLETE"
