# Merge run: main against the candidate (std's Mutex on the table cache
# only), YCSB A to F at 8 client threads, 8 rounds, then a profile pass.
# Run by offload at the prediction's commit; the candidate binary is built
# there and must match the candidate commit's code; main is fetched by SHA.
# SMOKE=1 changes only the record and operation counts and lets a non-tail
# runner finish.
set -euo pipefail
echo "== machine"; lscpu | grep -E 'Model name|^CPU\(s\)|Hypervisor'; uname -r; echo "nproc $(nproc)"; free -g | head -2
N=1000000
if [[ -n ${SMOKE:-} ]]; then N=100000; echo "SMOKE run: $N records and operations, otherwise the measured script; not a measurement"; fi
BASE=75bf01f53229c1fba27870df2e9886f20aad7368
CAND=b7ed538bdf7edae3a7998c88b090d6c10972d305
commit_of() {
  case $1 in
    base) echo "$BASE" ;; cand) echo "$CAND" ;;
    *) echo "PIPELINE FAILED: no commit for $1" >&2; return 1 ;;
  esac
}
# The candidate is built from this checkout, whose engine code must be the
# candidate commit's: results commits on top change no source.
git cat-file -e "$CAND^{commit}" 2>/dev/null || git fetch -q --depth 1 origin "$CAND"
git diff --quiet "$CAND" HEAD -- src Cargo.toml Cargo.lock build.rs || { echo "PIPELINE FAILED: HEAD's engine code is not the candidate's"; exit 1; }
export CARGO_TARGET_DIR=$PWD/../tgt
cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1
mkdir -p bin out; cp ../tgt/release/ycsb bin/ycsb-cand
echo "commit cand $CAND (built at $(git rev-parse HEAD))"
for _ in 1 2 3; do git fetch -q --depth 1 origin "$BASE" && break; echo "fetch base failed"; sleep 20; done
[ "$(git rev-parse FETCH_HEAD)" = "$BASE" ] || { echo "PIPELINE FAILED: base is $(git rev-parse FETCH_HEAD), not $BASE"; exit 1; }
git worktree add -q ../base FETCH_HEAD
(cd ../base && git log --oneline -1 && cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1)
cp ../tgt/release/ycsb bin/ycsb-base
sha256sum bin/ycsb-*
[ "$(sha256sum bin/ycsb-* | awk '{print $1}' | sort -u | wc -l)" = 2 ] || { echo "PIPELINE FAILED: both arms built the same binary"; exit 1; }
D=$PWD/../ycsbdata
# ABBA by round: main first in rounds 1, 4, 5 and 8, the candidate first in
# 2, 3, 6 and 7. C first in each round, so round 1 sets the class early.
orders=("" "base cand" "cand base" "cand base" "base cand" "base cand" "cand base" "cand base" "base cand")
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
      # the candidate is meant to remove must be there to be removed.
      p99=$(tail -n 1 out/base.jsonl | python3 -I -c "import json,sys; d=json.loads(sys.stdin.read()); assert d['workload']=='c' and d['threads']==8; print(d['run']['per_op']['read']['p99_us'])")
      cls=$(python3 -I -c "import sys; p=float(sys.argv[1]); print('tail' if p >= 80 else 'notail' if p < 40 else 'neither')" "$p99")
      echo "CLASS $cls: base C read p99 $p99 us in round 1"
      if [[ -z ${SMOKE:-} && $cls != tail ]]; then
        echo "STOP: class $cls; only a tail dispatch is scored"; for arm in base cand; do echo "== raw $arm"; cat "out/$arm.jsonl"; done; exit 0
      fi
    fi
  done
done
# Profile pass, after the timed rounds so the probes touch no timed run:
# every contended acquisition of a parking_lot RawMutex (lock_slow) or a std
# futex Mutex (lock_contended), timed from entry to return and keyed by the
# caller it returns to, during 10 seconds of one long C run at 8 threads
# per arm, placed in the run phase by scripts/profile/runphase.*.
sudo apt-get install -y -qq bpftrace > /dev/null 2>&1 || echo "bpftrace install failed"
BT=$(command -v bpftrace || true); [ -n "$BT" ] || { echo "PIPELINE FAILED: no bpftrace"; exit 1; }
"$BT" --version
PN=30000000; WIN=10
# shellcheck source=../../../scripts/profile/runphase.sh
. scripts/profile/runphase.sh
for arm in base cand; do
  bin=$PWD/bin/ycsb-$arm
  pl=$(sudo "$BT" -l "uprobe:$bin:*8RawMutex9lock_slow" | head -n 1)
  sd=$(sudo "$BT" -l "uprobe:$bin:*5Mutex14lock_contended" | grep -i 'futex' | head -n 1 || true)
  [ -n "$pl" ] || { echo "PIPELINE FAILED: no parking_lot lock_slow in $arm"; exit 1; }
  if [[ $arm == cand && -z $sd ]]; then echo "PIPELINE FAILED: no std futex Mutex::lock_contended in cand"; exit 1; fi
  echo "probes $arm: $pl ${sd:-(no std futex Mutex::lock_contended)}"
  rm -rf "$D"
  "$bin" --engine lsm --settle-l0-empty --workload c --records $N --ops $PN --threads 8 --seed 9 \
    --dir "$D" --json "out/prof-$arm.jsonl" > "out/prof-$arm.txt" 2>&1 &
  pid=$!
  rp_wait $pid "out/prof-$arm.txt" 8
  sleep 2
  {
    echo "${pl} /pid == $pid/ { @t[tid] = nsecs; @ra[tid] = *uptr((uint64 *)reg(\"sp\")); }"
    echo "${pl/uprobe:/uretprobe:} /@t[tid]/ { \$d = (nsecs - @t[tid]) / 1000; @n[\"pl\", usym(@ra[tid])] = count(); @s[\"pl\", usym(@ra[tid])] = sum(\$d); @w[\"pl\", usym(@ra[tid])] = hist(\$d); delete(@t[tid]); delete(@ra[tid]); }"
    if [ -n "$sd" ]; then
      echo "${sd} /pid == $pid/ { @u[tid] = nsecs; @rb[tid] = *uptr((uint64 *)reg(\"sp\")); }"
      echo "${sd/uprobe:/uretprobe:} /@u[tid]/ { \$d = (nsecs - @u[tid]) / 1000; @n[\"std\", usym(@rb[tid])] = count(); @s[\"std\", usym(@rb[tid])] = sum(\$d); @w[\"std\", usym(@rb[tid])] = hist(\$d); delete(@u[tid]); delete(@rb[tid]); }"
    fi
    rp_bt_lines $pid $WIN
    if [ -n "$sd" ]; then echo "END { clear(@t); clear(@ra); clear(@u); clear(@rb); }"; else echo "END { clear(@t); clear(@ra); }"; fi
  } > "out/waits-$arm.bt"
  # shellcheck disable=SC2024  # the output files are ours; only bpftrace needs root
  sudo "$BT" -p $pid "out/waits-$arm.bt" > "out/waits-$arm.out" 2> "out/waits-$arm.err" || echo "bpftrace rc=$? for $arm"
  wait $pid || { echo "rc!=0 prof $arm"; cat "out/prof-$arm.txt"; exit 1; }
  head -n 3 "out/waits-$arm.err"
  python3 -I scripts/profile/runphase.py "$arm" "out/prof-$arm.jsonl" "$RP_TLOAD" "out/waits-$arm.out" > "out/ops-$arm.txt"
  python3 -I -c "import json,sys; r=json.loads(open(sys.argv[1]).read().splitlines()[-1]); print('PROF arm=%s p99_read=%s run_secs=%.1f' % (sys.argv[2], r['run']['per_op']['read']['p99_us'], r['run']['secs']))" "out/prof-$arm.jsonl" "$arm"
  python3 -I scripts/profile/waits.py "$arm" "out/waits-$arm.out" "$(cat "out/ops-$arm.txt")"
done
rm -rf "$D"
echo "== rows"; wc -l out/*.jsonl
echo "== order"; cat out/order.txt
for arm in base cand; do echo "== raw $arm"; cat "out/$arm.jsonl"; done
for arm in base cand; do echo "== waits $arm"; cat "out/waits-$arm.out"; done
echo "COMPLETE"
