#!/bin/bash
# Pipelined commit, correctness checks that need a Linux runner: Miri on
# the memtable's unit tests and the loom model of the concurrent insert
# and the in-order publish. Run from the repository root through
# ~/Projects/bin/offload, with $OUT the folder the runner uploads.
# prediction.md in this directory says what each check is for.
#
# Each step's output goes to $OUT/logs/<step>.log and its exit code to
# $OUT/steps.tsv as it finishes. The job's exit code is the number of
# steps that failed.
set -u
OUT=${OUT:?the folder to keep results in}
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
step toolchain rustup toolchain install nightly --profile minimal --component miri
step miri-setup cargo +nightly miri setup
# Miri: undefined behaviour, data races and leaks in the skiplist's unsafe
# code, on its unit tests (single- and multi-threaded inserts and reads).
export MIRIFLAGS="-Zmiri-strict-provenance"
step miri cargo +nightly miri test --lib -- memtable::
# loom: every interleaving (bounded preemptions) of concurrent inserts
# into the skiplist and of groups publishing visible_seq in order.
step loom env RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom cargo test --release --lib -- loom_
echo "failed steps: $failed"
exit "$failed"
