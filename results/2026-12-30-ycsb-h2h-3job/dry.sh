#!/bin/bash
# The unscored dry run before the 18 scored jobs (prediction.md in this
# directory, "The dry run"). Carried in the offload command like job.sh,
# and run at the pinned commit under the same refusals and the same rustc.
#
# It runs Dec 30's dry script as committed at the pin
# (results/2026-12-30-ycsb-h2h-main/dry.sh), unchanged: each of the three
# Dec 16-17 job scripts once (W=A, W=B and C), from a copy that differs in
# two lines (2 rounds, and 1,000,000 operations for A and 2,000,000 for B
# and C), into $OUT/dry-A, $OUT/dry-B and $OUT/dry-C. It passes when all
# three lines read
#   RESULT W=<W> rc=0 rows=8 runs_failed=0 summary=ok
# Its numbers are read by nobody.
set -u
PIN=306ff0617a03b187de0c60291451f6931022d04a
PREDICTION=9eb5bb2bca352374903c4a6b01b8ed8525b3ae4cd22d7a8e349e2aaa77e1efae
OUT=${OUT:?the folder to keep results in}
echo "h2h-ycsb-3job dry pin $PIN prediction $PREDICTION"
head=$(git rev-parse HEAD) || { echo "refused: not a git checkout"; exit 97; }
[ "$head" = "$PIN" ] || { echo "refused: HEAD is $head, not $PIN"; exit 97; }
git diff --quiet HEAD -- || { echo "refused: tracked files differ from $PIN"; exit 97; }
rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 \
  || { echo "rustc 1.100.1 did not install"; exit 98; }
export RUSTUP_TOOLCHAIN=1.100.1
env -u W bash results/2026-12-30-ycsb-h2h-main/dry.sh
