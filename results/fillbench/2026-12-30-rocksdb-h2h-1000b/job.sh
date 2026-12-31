#!/bin/bash
# One scored job of the 1000 B fills against RocksDB on main 306ff06
# (prediction.md in this directory).
#
# This file is not at the pinned commit, so dispatch.sh carries it in the
# offload command (gzip + base64) and the runner runs it from /tmp at a
# checkout of the pinned commit. It adds nothing to the measurement:
#   - it refuses to run at any other commit, or on changed tracked files;
#   - it installs rustc 1.100.1, the compiler of Dec 16 and Dec 30;
#   - it runs Dec 16's harness as committed at the pin
#     (results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh), the Dec 30
#     command with CELLS='S2 R2 S1 R1' in place of CELLS='S1 R1'.
# Exit codes: 97 refused, 98 no toolchain, otherwise the harness's own (the
# number of failed runs; 100 build, 101 the bench's tests, 104 probe, 105
# RocksDB without hardware CRC32C).
set -u
PIN=306ff0617a03b187de0c60291451f6931022d04a
# sha256 of prediction.md above its last "## Outcome" line, printed into the
# offload log so the log shows which frozen text the job ran under
# (scripts/test_rocksdb_h2h_1000b_scorer.py pins it to the file).
PREDICTION=f6b4b726f974bb970e80f6012489cceefd3b7533984757f598631c7dc53119de
echo "h2h-1000b pin $PIN prediction $PREDICTION"
head=$(git rev-parse HEAD) || { echo "refused: not a git checkout"; exit 97; }
[ "$head" = "$PIN" ] || { echo "refused: HEAD is $head, not $PIN"; exit 97; }
git diff --quiet HEAD -- || { echo "refused: tracked files differ from $PIN"; exit 97; }
rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 \
  || { echo "rustc 1.100.1 did not install"; exit 98; }
export RUSTUP_TOOLCHAIN=1.100.1
CELLS='S2 R2 S1 R1' bash results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh
