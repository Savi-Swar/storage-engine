#!/bin/bash
# The inline-key change, A/B on one runner: B is the engine before it
# (BASE below), C the commit checked out. Run from the repository root on a
# Linux runner (through ~/Projects/bin/offload), with $OUT the folder the
# runner uploads. prediction.md in this directory says what is run and why.
#
# Every run's output is kept in $OUT whether it passed or not; runs.tsv has
# every run's exit code. Exit codes: 100 a build failed, 101 C's tests
# failed, 102 Miri found a problem in the memtable's tests, otherwise the
# number of runs that failed.
set -u
BASE=12e93e0823c395d1be2bd008e05ad0a6c8dfb730
ROUNDS_MEM=${ROUNDS_MEM:-10}
ROUNDS_FILL=${ROUNDS_FILL:-4}
RECORDS=${RECORDS:-4000000}
OUT=${OUT:?the folder to keep results in}
mkdir -p "$OUT/mem" "$OUT/rows" "$OUT/logs"

{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== clocksource"; cat /sys/devices/system/clocksource/clocksource0/current_clocksource
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)|Hypervisor|Thread|Core|L3' "$OUT/machine.txt"

export BENCH_COMMIT; BENCH_COMMIT=$(git rev-parse HEAD)
echo "C $BENCH_COMMIT, B $BASE"
[ "$BENCH_COMMIT" != "$BASE" ] || { echo "C is B"; exit 100; }
T=$PWD/../tgt
git worktree add -q --detach ../base "$BASE" || exit 100
(cd ../base && CARGO_TARGET_DIR=$T/b cargo build --release --bin membench --bin ycsb) > "$OUT/logs/build-b.txt" 2>&1 \
  || { echo "B's build failed"; tail -n 30 "$OUT/logs/build-b.txt"; exit 100; }
CARGO_TARGET_DIR=$T/c cargo build --release --bin membench --bin ycsb > "$OUT/logs/build-c.txt" 2>&1 \
  || { echo "C's build failed"; tail -n 30 "$OUT/logs/build-c.txt"; exit 100; }
# C's memtable and the two benches' tests.
{ CARGO_TARGET_DIR=$T/c cargo test --release --lib memtable \
  && CARGO_TARGET_DIR=$T/c cargo test --release --bin membench --bin ycsb; } > "$OUT/logs/tests-c.txt" 2>&1 \
  || { echo "C's tests failed"; tail -n 40 "$OUT/logs/tests-c.txt"; exit 101; }
grep -E '^test result' "$OUT/logs/tests-c.txt"
# The memtable's unsafe code under Miri.
{ rustup toolchain install nightly --profile minimal --component miri \
  && cargo +nightly miri setup \
  && CARGO_TARGET_DIR=$T/miri MIRIFLAGS=-Zmiri-disable-isolation cargo +nightly miri test --lib memtable::; } > "$OUT/logs/miri.txt" 2>&1 \
  || { echo "Miri failed"; tail -n 40 "$OUT/logs/miri.txt"; exit 102; }
grep -E '^test result' "$OUT/logs/miri.txt"

printf 'run\tround\tfirst\tbin\tcell\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
run() { # name round first bin cell command...
  local name=$1 rd=$2 first=$3 b=$4 c=$5; shift 5
  local load t0 rc
  load=$(cut -d' ' -f1-3 /proc/loadavg); t0=$(date +%s)
  "$@" > "$OUT/logs/$name.txt" 2>&1; rc=$?
  [ "$rc" -eq 0 ] || failed=$((failed + 1))
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$b" "$c" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
}
order() { if [ $(($1 % 2)) -eq 1 ]; then echo "b c"; else echo "c b"; fi; }

# membench: one round per binary per round, B first in odd rounds.
for rd in $(seq 1 "$ROUNDS_MEM"); do
  o=$(order "$rd"); first=${o%% *}
  for b in $o; do
    run "r$rd-$first-$b" "$rd" "$first" "$b" M "$T/$b/release/membench" --rounds 1 --json "$OUT/mem/r$rd-$first-$b.jsonl"
  done
done
echo "membench done, failed so far $failed"

# The fill, this engine only, the gap split's flags.
cell() { case $1 in R) echo "--workload fillrandom";; N) echo "--workload fillrandom --no-compaction";; S) echo "--workload fillseq";; esac; }
for rd in $(seq 1 "$ROUNDS_FILL"); do
  o=$(order "$rd"); first=${o%% *}
  for c in R N S; do
    for b in $o; do
      name="r$rd-$first-$b-$c"
      rm -rf d
      # shellcheck disable=SC2046
      run "$name" "$rd" "$first" "$b" "$c" "$T/$b/release/ycsb" --engine lsm $(cell "$c") --records "$RECORDS" \
        --value-size 100 --threads 8 --seed 1 --dir d --json "$OUT/rows/$name.json"
    done
  done
  echo "fill round $rd ($o) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg)"
done
rm -rf d
python3 -I scripts/inline_ab_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.txt" \
  || { echo "summary failed"; cat "$OUT/logs/summary.txt"; failed=$((failed + 1)); }
python3 -I scripts/inline_ab_table.py --text "$OUT" 2>&1 | head -n 40
echo "failed runs: $failed"
exit "$failed"
