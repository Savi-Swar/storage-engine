#!/bin/bash
# The unscored dry run before the scored jobs of the 1000 B fills
# (prediction.md in this directory, "The dry run"). Carried in the offload
# command like job.sh, and run at the pinned commit under the same refusals
# and the same rustc.
#
# It runs Dec 16's harness from a copy that differs in four lines only, the
# record counts of the four cells divided by 100 (80,000 records of 100 B,
# 10,000 of 1000 B), with ROUNDS=2, into $OUT/dry. That proves the build,
# the bench's tests, the hardware CRC32C check, the row files of both run
# orders and the artifact layout in a few seconds of running. Its numbers
# are read by nobody.
#
# The harness ends by summarising its rows with scripts/h2h_table.py, which
# refuses any row that did not write the scored record counts. So the copy
# is expected to exit 1 with "summary failed" and no failed run: a dry
# result cannot be summarised as a scored one. The dry run passes when its
# one line reads
#   RESULT rc=1 rows=16 runs_failed=0 summary=refused
# and then exits 0.
set -u
PIN=306ff0617a03b187de0c60291451f6931022d04a
PREDICTION=f6b4b726f974bb970e80f6012489cceefd3b7533984757f598631c7dc53119de
OUT=${OUT:?the folder to keep results in}
echo "h2h-1000b dry pin $PIN prediction $PREDICTION"
head=$(git rev-parse HEAD) || { echo "refused: not a git checkout"; exit 97; }
[ "$head" = "$PIN" ] || { echo "refused: HEAD is $head, not $PIN"; exit 97; }
git diff --quiet HEAD -- || { echo "refused: tracked files differ from $PIN"; exit 97; }
rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 \
  || { echo "rustc 1.100.1 did not install"; exit 98; }
export RUSTUP_TOOLCHAIN=1.100.1
src=results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh
tmp=$(mktemp -d)
sed -e 's/--records 8000000 --value-size 100"/--records 80000 --value-size 100"/' \
    -e 's/--records 1000000 --value-size 1000"/--records 10000 --value-size 1000"/' \
    "$src" > "$tmp/job.sh"
# Exactly the four edits: one line per cell differs.
n=$(diff "$src" "$tmp/job.sh" | grep -c '^>')
[ "$n" = 4 ] || { echo "dry copy of $src has $n changed lines, not 4"; exit 103; }
d="$OUT/dry"
OUT="$d" ROUNDS=2 CELLS='S2 R2 S1 R1' bash "$tmp/job.sh"
rc=$?
rm -rf "$tmp"
rows=$(find "$d/rows" -name '*.json' 2>/dev/null | wc -l | tr -d ' ')
bad=$(awk -F'\t' 'NR > 1 && $6 != 0' "$d/runs.tsv" 2>/dev/null | wc -l | tr -d ' ')
if grep -q 'ValueError: a .. row ran fill' "$d/logs/summary.log" 2>/dev/null; then s=refused
elif python3 -I -c 'import json,sys; json.load(open(sys.argv[1]))' "$d/summary.json" 2>/dev/null; then s=ok
else s=missing; fi
echo "RESULT rc=$rc rows=$rows runs_failed=$bad summary=$s"
[ "$rc" = 1 ] && [ "$rows" = 16 ] && [ "$bad" = 0 ] && [ "$s" = refused ]
