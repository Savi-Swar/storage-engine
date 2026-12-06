#!/bin/bash
# The simulation must keep finding a bug this project has had: PR 19's
# snapshot install cut short by a crash, brought back by the
# negative-controls feature. Fails unless at least one seed fails.
#
# usage: scripts/sim-negative-control.sh <sim built with --features negative-controls> [A..B] [jobs]
set -u
bin=$1
seeds=${2:-1..201}
jobs=${3:-4}
out=$(RKV_BREAK=install-cut-short "$bin" --seeds "$seeds" --jobs "$jobs")
rc=$?
caught=$(printf '%s\n' "$out" | grep -c '"ok":false')
printf '%s\n' "$out" | grep '"ok":false' | head -n 3
echo "install-cut-short: $caught failing seeds in $seeds (sim exit $rc)"
if [ "$rc" -eq 0 ] || [ "$caught" -lt 1 ]; then
    echo "the simulation did not catch the negative control"
    exit 1
fi
