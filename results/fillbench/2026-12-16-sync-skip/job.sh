#!/bin/bash
# Synced followers skip the handoff spin: one runner job (prediction.md).
# B is the engine at main (BASE), C the commit checked out, P the engine
# before the spin handoff (PRE). All three are built on the runner from
# C's harness (src/bin/ycsb.rs), so the engines are the only difference.
# Run from the repository root on a Linux runner (through
# ~/Projects/bin/offload), with $OUT the folder the runner uploads.
#
# Every run's row goes to $OUT/rows/<run>.json as the run finishes, its
# output to $OUT/logs/<run>.log and its exit code to $OUT/runs.tsv. The
# job's exit code is the number of runs that failed (100: build or the
# source check, 101: C's tests).
set -u
BASE=a886abb150f04c3241be19f9e79d575384b42292
PRE=542ae640f13f0ca2f2850f1941946e6ade7b46b8
OUT=${OUT:?the folder to keep results in}
mkdir -p "$OUT/rows" "$OUT/logs"

{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== memory"; free -m
  echo "== disk"; df -h . | tail -n 1
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)' "$OUT/machine.txt"

export BENCH_COMMIT; BENCH_COMMIT=$(git rev-parse HEAD)
echo "C $BENCH_COMMIT, B $BASE, P $PRE"
T=$PWD/../tgt
build_failed() { echo "build failed"; tail -n 30 "$OUT"/logs/build-*.log; exit 100; }
for x in b:$BASE p:$PRE; do
  rm -rf "../${x%%:*}"
  git worktree add -q --detach "../${x%%:*}" "${x#*:}" || build_failed
done
# The engines may differ; nothing else in src/ may, once B and P have
# C's harness.
git diff --name-only "$BASE" HEAD -- src > "$OUT/src-diff-b.txt"
git diff --name-only "$PRE" HEAD -- src > "$OUT/src-diff-p.txt"
cat "$OUT/src-diff-b.txt" "$OUT/src-diff-p.txt"
[ "$(sort "$OUT/src-diff-b.txt" | tr '\n' ' ')" = "src/db.rs " ] \
  || { echo "unexpected source difference from B"; exit 100; }
[ "$(sort "$OUT/src-diff-p.txt" | tr '\n' ' ')" = "src/bin/ycsb.rs src/db.rs src/rt.rs " ] \
  || { echo "unexpected source difference from P"; exit 100; }
for b in b p; do
  cp src/bin/ycsb.rs "../$b/src/bin/ycsb.rs"
  (cd "../$b" && CARGO_TARGET_DIR=$T/$b cargo build --release --bin ycsb) > "$OUT/logs/build-$b.log" 2>&1 || build_failed
done
CARGO_TARGET_DIR=$T/c cargo build --release --bin ycsb > "$OUT/logs/build-c.log" 2>&1 || build_failed
CARGO_TARGET_DIR=$T/c cargo test --release --lib -- handoff > "$OUT/logs/tests-c.log" 2>&1 \
  || { echo "C's tests failed"; tail -n 40 "$OUT/logs/tests-c.log"; exit 101; }
grep -E '^test result' "$OUT/logs/tests-c.log"

# Y: synced fillrandom, write path timed, as in the spin handoff's read
# and synced A/B. R and S: unsynced fillrandom and fillseq, as published.
cell() {
  case $1 in
    Y) echo "--workload fillrandom --sync --records 50000 --value-size 100 --time-write-path" ;;
    R) echo "--workload fillrandom" ;;
    S) echo "--workload fillseq" ;;
  esac
}

# One order of the three engines per round, every order once. B runs
# before C in rounds 1, 3 and 5, C before B in 2, 4 and 6; C before P in
# rounds 1, 2 and 6. R and S leave P out.
PERMS=(bcp cbp pbc pcb bpc cpb)
printf 'run\tround\tperm\tbin\tcell\trc\tstart\tsecs\tload_before\n' > "$OUT/runs.tsv"
failed=0
for rd in 1 2 3 4 5 6; do
  perm=${PERMS[$((rd - 1))]}
  for c in Y R S; do
    for b in $(echo "$perm" | fold -w 1); do
      [ "$c" != Y ] && [ "$b" = p ] && continue
      name="r$rd-$perm-$b-$c"
      rm -rf d
      load=$(cut -d' ' -f1-3 /proc/loadavg)
      t0=$(date +%s)
      # shellcheck disable=SC2046
      timeout 600 "$T/$b/release/ycsb" --engine lsm $(cell "$c") --threads 8 --seed 1 \
        --dir d --json "$OUT/rows/$name.json" > "$OUT/logs/$name.log" 2>&1
      rc=$?
      [ "$rc" -eq 0 ] || failed=$((failed + 1))
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$perm" "$b" "$c" "$rc" "$t0" "$(($(date +%s) - t0))" "$load" >> "$OUT/runs.tsv"
    done
  done
  echo "round $rd ($perm) done, failed so far $failed, load $(cut -d' ' -f1-3 /proc/loadavg)"
done
rm -rf d
python3 -I scripts/sync_skip_table.py "$OUT" > "$OUT/summary.json" 2> "$OUT/logs/summary.log" \
  || { echo "summary failed"; cat "$OUT/logs/summary.log"; failed=$((failed + 1)); }
python3 -I scripts/sync_skip_table.py --text "$OUT" 2>&1 | head -n 30
echo "failed runs: $failed"
exit "$failed"
