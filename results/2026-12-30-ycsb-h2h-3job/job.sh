#!/bin/bash
# One scored job of YCSB A to F against RocksDB at threads = vCPUs, three
# jobs per workload, on main 306ff06 (prediction.md in this directory).
# W=A, B, C, D, E or F picks the workload.
#
# This file is not at the pinned commit, so dispatch.sh carries it in the
# offload command (gzip + base64) and the runner runs it from /tmp at a
# checkout of the pinned commit. It adds nothing to the measurement:
#   - it refuses to run at any other commit, or on changed tracked files;
#   - it installs rustc 1.100.1, the compiler of Dec 16, 17 and 30;
#   - it runs the Dec 16-17 job script of its workload as committed at the
#     pin, with Dec 30's command: W=A, E or F with
#     results/2026-12-17-aef-at-vcpus/job.sh, W=B or D with
#     results/2026-12-16-bd-at-vcpus/job.sh, and
#     results/2026-12-16-c-at-vcpus/job.sh (which takes no W) for C.
# Exit codes: 97 refused, 98 no toolchain, 102 unknown workload, otherwise
# the job script's own (the number of failed runs; 100 build, 101 the
# bench's tests, 104 probe, 105 RocksDB without hardware CRC32C, 106 not 4
# vCPUs, 107 disk).
set -u
PIN=306ff0617a03b187de0c60291451f6931022d04a
# sha256 of prediction.md above its last "## Outcome" line, printed into the
# offload log so the log shows which frozen text the job ran under
# (scripts/test_ycsb_h2h_3job_scorer.py pins it to the file).
PREDICTION=baa4752db882dbaab990a9b38d3270114f11a3392bd6877161d055b685636f9b
W=${W:?A, B, C, D, E or F}
echo "h2h-ycsb-3job pin $PIN prediction $PREDICTION W=$W"
head=$(git rev-parse HEAD) || { echo "refused: not a git checkout"; exit 97; }
[ "$head" = "$PIN" ] || { echo "refused: HEAD is $head, not $PIN"; exit 97; }
git diff --quiet HEAD -- || { echo "refused: tracked files differ from $PIN"; exit 97; }
case $W in A|B|C|D|E|F) ;; *) echo "W must be A, B, C, D, E or F"; exit 102 ;; esac
rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 \
  || { echo "rustc 1.100.1 did not install"; exit 98; }
export RUSTUP_TOOLCHAIN=1.100.1
case $W in
  A|E|F) W=$W bash results/2026-12-17-aef-at-vcpus/job.sh ;;
  B|D) W=$W bash results/2026-12-16-bd-at-vcpus/job.sh ;;
  C) env -u W bash results/2026-12-16-c-at-vcpus/job.sh ;;
esac
