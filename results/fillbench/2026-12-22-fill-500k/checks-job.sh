#!/bin/bash
# Concurrent memtable inserts (Dec 22), gates G2 to G4 of prediction.md in
# this directory: Miri on the memtable's unit tests, the loom models (the
# concurrent insert, in-order publish, and the last writer of a group
# publishing it, each with a model that must be caught), and the stress
# test's negative control. Copied from the Dec 16 pipelined commit's
# checks job; only this header differs. Run from the repository root
# through ~/Projects/bin/offload, with $OUT the folder the runner uploads.
#
# Each step's output goes to $OUT/logs/<step>.log and its exit code to
# $OUT/steps.tsv as it finishes. The job's exit code is the number of
# steps that failed.
set -u
OUT=${OUT:?the folder to keep results in}
# Which checks this job runs, so each job stays near 10 minutes:
# STEPS="miri" on one runner, STEPS="loom nc" on another.
STEPS=${STEPS:-miri loom nc}
want() { case " $STEPS " in *" $1 "*) return 0;; *) return 1;; esac; }
mkdir -p "$OUT/logs"
{ echo "== lscpu"; lscpu; echo "== uname"; uname -a; echo "== nproc"; nproc; } > "$OUT/machine.txt" 2>&1
echo "commit $(git rev-parse HEAD)"
printf 'step\trc\tsecs\n' > "$OUT/steps.tsv"
failed=0
step() {
  local name=$1; shift
  local t0; t0=$(date +%s)
  timeout 1500 "$@" > "$OUT/logs/$name.log" 2>&1
  local rc=$?
  [ "$rc" -eq 0 ] || failed=$((failed + 1))
  printf '%s\t%s\t%s\n' "$name" "$rc" "$(($(date +%s) - t0))" >> "$OUT/steps.tsv"
  echo "$name rc=$rc"; grep -E '^test result' "$OUT/logs/$name.log" | tail -n 3
}
if want miri; then
step toolchain rustup toolchain install nightly --profile minimal --component miri
step miri-setup cargo +nightly miri setup
# Miri: undefined behaviour, data races and leaks in the skiplist's unsafe
# code, on its unit tests (single- and multi-threaded inserts and reads).
export MIRIFLAGS="-Zmiri-strict-provenance"
step miri cargo +nightly miri test --lib -- memtable::
fi
# loom: every interleaving (bounded preemptions) of concurrent inserts
# into the skiplist and of groups publishing visible_seq in order.
want loom && step loom env RUSTFLAGS="--cfg lsm_loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom cargo test --release --lib -- loom_
# The stress test's negative control (added after the prediction was
# pushed): with RKV_BREAK=publish-out-of-order a group publishes without
# waiting for earlier ones, and at least one of 10 runs of the test must
# fail. It is a race, so not every run sees it (3 of 5 on the Mac).
# Named stress_nc and run through `bash -c`: `step` wraps its command in
# timeout(1), which cannot run a shell function, and the Dec 16 job's
# function was called `nc`, so timeout ran the runner's netcat instead
# (usage message, exit 1, 0 s) and the control never ran (Dec 22 fix).
# shellcheck disable=SC2329 # run through step
stress_nc() {
  cargo build --release --features negative-controls --lib --tests --target-dir target/nc || return 2
  local caught=0
  for i in $(seq 1 10); do
    if RKV_BREAK=publish-out-of-order cargo test --release --features negative-controls --target-dir target/nc --lib -- \
      --exact db::pipelined_tests::pipelined_readers_never_see_a_gap_or_a_reorder > "$OUT/logs/stress-nc-$i.log" 2>&1; then
      echo "run $i: passed (not caught)"
    else
      echo "run $i: failed (caught): $(grep -o 'snapshot at [0-9]* holds [0-9]* records' "$OUT/logs/stress-nc-$i.log" | head -n 1)"
      caught=$((caught + 1))
    fi
  done
  echo "caught in $caught of 10 runs"
  [ "$caught" -ge 1 ]
}
export OUT
export -f stress_nc
want nc && step stress-negative-control bash -c stress_nc
echo "failed steps: $failed"
exit "$failed"
