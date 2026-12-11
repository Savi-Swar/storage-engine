set -euo pipefail
echo "== machine"; lscpu | grep -E 'Model name|^CPU\(s\)|Hypervisor'; uname -r; nproc; free -g | head -2
echo "NEED=$NEED"
export CARGO_TARGET_DIR=$PWD/../tgt
cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1
mkdir -p bin out; cp ../tgt/release/ycsb bin/ycsb-base
BASE=$(git rev-parse HEAD); echo "commit base $BASE"
M=5c9bf23bcf43c2fe061ef83eabc56df156b4850b
for t in 1 2 3; do git fetch -q --depth 1 origin refs/heads/profile/try-stdmx && break; echo "fetch try $t failed"; sleep 20; done
[ "$(git rev-parse FETCH_HEAD)" = "$M" ] || { echo "profile/try-stdmx is not $M: $(git rev-parse FETCH_HEAD)"; exit 1; }
git worktree add -q ../m FETCH_HEAD
(cd ../m && git log --oneline -1 && cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1)
cp ../tgt/release/ycsb bin/ycsb-m
sha256sum bin/ycsb-m bin/ycsb-base
if cmp -s bin/ycsb-m bin/ycsb-base; then echo "the two binaries are identical"; exit 1; fi
D=$PWD/../ycsbdata
perms=("" "m base rocks" "m rocks base" "base m rocks" "base rocks m" "rocks m base" "rocks base m")
for rd in 1 2 3 4 5 6; do
  for wl in a b c d e f; do
    for arm in ${perms[$rd]}; do
      rm -rf "$D"
      case $arm in
        m) cmd=(bin/ycsb-m --engine lsm); c=$M ;;
        base) cmd=(bin/ycsb-base --engine lsm); c=$BASE ;;
        rocks) cmd=(bin/ycsb-base --engine rocksdb --rocksdb-stats off); c=$BASE ;;
      esac
      echo "== run rd=$rd wl=$wl arm=$arm $(date -u +%H:%M:%SZ) load $(cut -d' ' -f1 /proc/loadavg)" | tee -a out/order.txt
      if ! BENCH_COMMIT=$c "${cmd[@]}" --workload $wl --records 1000000 --ops 1000000 --threads 8 --seed $rd \
          --dir "$D" --json out/$arm.jsonl > out/last.txt 2>&1; then
        echo "rc!=0 on rd=$rd wl=$wl arm=$arm"; cat out/last.txt; exit 1
      fi
    done
    if [[ $rd == 1 && $wl == c ]]; then
      p99=$(tail -n 1 out/base.jsonl | python3 -I -c "import json,sys; d=json.loads(sys.stdin.read()); assert d['workload']=='c'; print(d['run']['per_op']['read']['p99_us'])")
      cls=$(python3 -I -c "import sys; p=float(sys.argv[1]); print('tail' if p >= 80 else 'notail' if p < 40 else 'neither')" "$p99")
      echo "CLASS $cls: base C read p99 $p99 us in round 1"
      if [[ " $NEED " != *" $cls "* ]]; then echo "STOP: class $cls not needed (NEED=$NEED)"; for arm in m base rocks; do echo "== raw $arm"; cat out/$arm.jsonl; done; exit 0; fi
    fi
  done
done
rm -rf "$D"
echo "== rows"; wc -l out/*.jsonl
echo "== order"; cat out/order.txt
for arm in m base rocks; do echo "== raw $arm"; cat out/$arm.jsonl; done
echo "COMPLETE"
