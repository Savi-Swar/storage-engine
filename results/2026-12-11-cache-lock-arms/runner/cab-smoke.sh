export SMOKE=1 RECORDS=100000 OPS=1000000 ROUNDS=1
echo "SMOKE run: ungated, not a measurement"
set -euo pipefail
echo "== machine"; lscpu | grep -E 'Model name|^CPU\(s\)|Hypervisor'; uname -r; nproc; free -g | head -2
export CARGO_TARGET_DIR=$PWD/../tgt
ROOT=$PWD; BIN=$PWD/../bin; mkdir -p $BIN
cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1
mkdir -p $BIN/base; cp ../tgt/release/ycsb $BIN/base/ycsb
BASE=$(git rev-parse HEAD); echo "commit base $BASE"
declare -A SHA=([a]=20b91c0b9d12076eeac7821eeebc1f05094ba682 [m]=5c9bf23bcf43c2fe061ef83eabc56df156b4850b [b]=efe7f39a42391284c11d146e94380d3ce86361f1)
declare -A BR=([a]=profile/try-shards [m]=profile/try-stdmx [b]=profile/try-lazy)
for arm in a m b; do
  for t in 1 2 3; do git fetch -q --depth 1 origin "refs/heads/${BR[$arm]}" && break; echo "fetch $arm try $t failed"; sleep 20; done
  [ "$(git rev-parse FETCH_HEAD)" = "${SHA[$arm]}" ] || { echo "${BR[$arm]} is not ${SHA[$arm]}: $(git rev-parse FETCH_HEAD)"; exit 1; }
  git worktree add -q ../arm-$arm FETCH_HEAD
  (cd ../arm-$arm && git log --oneline -1 && cargo build --release --features rocksdb-bench --bin ycsb 2>&1 | tail -n 1)
  mkdir -p $BIN/$arm; cp ../tgt/release/ycsb $BIN/$arm/ycsb
done
sha256sum $BIN/*/ycsb
sudo apt-get update -qq > /dev/null 2>&1 || true
sudo apt-get install -y -qq "linux-tools-$(uname -r)" linux-tools-common > /dev/null 2>&1 || sudo apt-get install -y -qq linux-tools-generic linux-tools-common > /dev/null 2>&1 || echo "perf tools install failed"
PERF="sudo $(command -v perf || ls /usr/lib/linux-tools/*/perf | head -1)"; $PERF --version
sudo sysctl -q kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
D=$PWD/../ycsbdata; O=$PWD/../out; mkdir -p $O
RECORDS=${RECORDS:-1000000}; OPS=${OPS:-1000000}; ROUNDS=${ROUNDS:-10}
fwd=(base a m b rocks); rev=(rocks b m a base)
for rd in $(seq 1 $ROUNDS); do
  if (( rd <= 5 )); then src=("${fwd[@]}"); k=$((rd-1)); else src=("${rev[@]}"); k=$((rd-6)); fi
  order=(); for i in 0 1 2 3 4; do order+=("${src[$(( (i+k) % 5 ))]}"); done
  echo "== round $rd order ${order[*]}"
  for arm in "${order[@]}"; do
    rm -rf "$D"
    case $arm in
      rocks) cmd=($BIN/base/ycsb --engine rocksdb --rocksdb-stats off); c=$BASE ;;
      base) cmd=($BIN/base/ycsb --engine lsm); c=$BASE ;;
      *) cmd=($BIN/$arm/ycsb --engine lsm); c=${SHA[$arm]} ;;
    esac
    BENCH_COMMIT=$c "${cmd[@]}" --workload c --records $RECORDS --ops $OPS --threads 8 --seed $rd \
      --dir "$D" --json $O/$arm.jsonl > $O/last.stdout 2> $O/last.stderr &
    pid=$!
    until grep -q '\] load:' $O/last.stderr 2>/dev/null; do sleep 0.05; kill -0 $pid; done
    $PERF stat -x, -e syscalls:sys_enter_sched_yield -e sched:sched_switch -e syscalls:sys_enter_futex -p $pid -o $O/stat.txt > /dev/null 2>&1 &
    ppid=$!
    wait $pid || { echo "rc!=0 rd=$rd arm=$arm"; cat $O/last.stderr; exit 1; }
    sleep 0.2; sudo kill -INT $ppid 2>/dev/null || true; wait $ppid || true
    y=$(awk -F, '/sched_yield/{print $1}' $O/stat.txt); s=$(awk -F, '/sched_switch/{print $1}' $O/stat.txt); fx=$(awk -F, '/sys_enter_futex/{print $1}' $O/stat.txt)
    p99=$(tail -n 1 $O/$arm.jsonl | python3 -I -c "import json,sys; print(json.loads(sys.stdin.read())['run']['per_op']['read']['p99_us'])")
    echo "COUNT rd=$rd arm=$arm yields=${y:-NA} switches=${s:-NA} futex=${fx:-NA} p99=$p99 $(date -u +%H:%M:%SZ) load $(cut -d' ' -f1 /proc/loadavg)" | tee -a $O/counts.txt
    if [[ $rd == 1 && $arm == base && -z ${SMOKE:-} ]]; then
      if python3 -I -c "import sys; sys.exit(0 if float(sys.argv[1]) >= 80 else 1)" "$p99"; then echo "GATE pass: base C read p99 $p99 us"; else echo "GATE fail: base C read p99 $p99 us (below 80 us)"; exit 0; fi
    fi
  done
done
rm -rf "$D"
echo "== rows"; wc -l $O/*.jsonl
for arm in base a m b rocks; do echo "== raw $arm"; cat $O/$arm.jsonl; done
n=$(cat $O/*.jsonl | wc -l); [ "$n" = 5 ] || { echo "PIPELINE FAILED: $n rows, want 5"; exit 1; }
grep -q "^COUNT rd=1 arm=base yields=[1-9]" $O/counts.txt || { echo "PIPELINE FAILED: no sched_yield count for base"; exit 1; }
grep -q "^COUNT rd=1 arm=m .*futex=[1-9]" $O/counts.txt || { echo "PIPELINE FAILED: no futex count for m"; exit 1; }
[ "$(grep -c 'yields=[0-9][0-9]* switches=[0-9][0-9]* futex=[0-9]' $O/counts.txt)" = 5 ] || { echo "PIPELINE FAILED: a count is missing"; exit 1; }
echo "PIPELINE ok: 5 rows, all counts present, base yields > 0, m futex > 0"
