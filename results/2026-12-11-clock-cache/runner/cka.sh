# CLOCK block cache against main and RocksDB, YCSB A to F at 8 client
# threads plus C and E at 4. Run by offload at the prediction's commit (the
# clock arm); main is fetched by its SHA. SMOKE=1 changes only the record
# and operation counts.
set -euo pipefail
echo "== machine"; lscpu | grep -E 'Model name|^CPU\(s\)|Hypervisor'; uname -r; echo "nproc $(nproc)"; free -g | head -2
N=1000000
if [[ -n ${SMOKE:-} ]]; then N=100000; echo "SMOKE run: $N records and operations, otherwise the measured script; not a measurement"; fi
echo "NEED=${NEED:-tail notail}"
export CARGO_TARGET_DIR=$PWD/../tgt
cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1
mkdir -p bin out; cp ../tgt/release/ycsb bin/ycsb-clock
CLOCK=$(git rev-parse HEAD); echo "commit clock $CLOCK"
BASE=11ff9927d394828cf2ce9dd8e996277a638e6815
for t in 1 2 3; do git fetch -q --depth 1 origin $BASE && break; echo "fetch try $t failed"; sleep 20; done
git worktree add -q ../base $BASE
(cd ../base && git log --oneline -1 && cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1)
cp ../tgt/release/ycsb bin/ycsb-base
sha256sum bin/ycsb-clock bin/ycsb-base
if cmp -s bin/ycsb-clock bin/ycsb-base; then echo "the two binaries are identical"; exit 1; fi
D=$PWD/../ycsbdata
perms=("" "clock base rocks" "clock rocks base" "base clock rocks" "base rocks clock" "rocks clock base" "rocks base clock")
# Condition = workload and client threads.
conds=(a:8 b:8 c:8 c:4 d:8 e:8 e:4 f:8)
for rd in 1 2 3 4 5 6; do
  for cond in "${conds[@]}"; do
    wl=${cond%%:*}; th=${cond##*:}
    for arm in ${perms[$rd]}; do
      rm -rf "$D"
      case $arm in
        clock) cmd=(bin/ycsb-clock --engine lsm --settle-l0-empty); c=$CLOCK ;;
        base) cmd=(bin/ycsb-base --engine lsm --settle-l0-empty); c=$BASE ;;
        rocks) cmd=(bin/ycsb-base --engine rocksdb --rocksdb-stats off); c=$BASE ;;
      esac
      echo "== run rd=$rd wl=$wl th=$th arm=$arm $(date -u +%H:%M:%SZ) load $(cut -d' ' -f1 /proc/loadavg)" | tee -a out/order.txt
      if ! BENCH_COMMIT=$c "${cmd[@]}" --workload $wl --records $N --ops $N --threads $th --seed $rd \
          --dir "$D" --json out/$arm.jsonl > out/last.txt 2>&1; then
        echo "rc!=0 on rd=$rd wl=$wl th=$th arm=$arm"; cat out/last.txt; exit 1
      fi
    done
    if [[ $rd == 1 && $cond == c:8 ]]; then
      p99=$(tail -n 1 out/base.jsonl | python3 -I -c "import json,sys; d=json.loads(sys.stdin.read()); assert d['workload']=='c' and d['threads']==8; print(d['run']['per_op']['read']['p99_us'])")
      cls=$(python3 -I -c "import sys; p=float(sys.argv[1]); print('tail' if p >= 80 else 'notail' if p < 40 else 'neither')" "$p99")
      echo "CLASS $cls: base C read p99 $p99 us in round 1"
      if [[ -z ${SMOKE:-} && " ${NEED:-tail notail} " != *" $cls "* ]]; then
        echo "STOP: class $cls not needed (NEED=${NEED:-})"; for arm in clock base rocks; do echo "== raw $arm"; cat out/$arm.jsonl; done; exit 0
      fi
    fi
  done
done
rm -rf "$D"
echo "== rows"; wc -l out/*.jsonl
echo "== order"; cat out/order.txt
for arm in clock base rocks; do echo "== raw $arm"; cat out/$arm.jsonl; done
echo "COMPLETE"
