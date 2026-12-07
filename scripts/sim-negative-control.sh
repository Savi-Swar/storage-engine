#!/bin/bash
# The simulation must keep finding these bugs, three this project has had and
# one it could have, brought back by the negative-controls feature:
#   install-cut-short  PR 19's snapshot install cut short by a crash
#                      (cluster scenario);
#   apply-ignores-errors  a replica printing an engine write error during apply
#                      and going on, so it serves reads that miss the write
#                      (cluster scenario, with injected WAL write failures);
#   lost-wakeup        the engine notifying flush waiters without the lock
#                      they check under, which hung a macOS CI run on Dec 6
#                      (engine scenario; docs/flakes.md);
#   group-commit-lost-wakeup  a group-commit leader broadcasting to parked
#                      writers without the lock they check under
#                      (group-commit scenario; docs/fillbench.md).
# Fails unless each control makes at least one seed fail.
#
# usage: scripts/sim-negative-control.sh <sim built with --features negative-controls> [A..B] [jobs]
set -u
bin=$1
seeds=${2:-1..201}
jobs=${3:-4}
status=0
for control in "install-cut-short cluster" "apply-ignores-errors cluster" "lost-wakeup engine" "group-commit-lost-wakeup group-commit"; do
    set -- $control
    out=$(RKV_BREAK=$1 "$bin" --scenario "$2" --seeds "$seeds" --jobs "$jobs")
    rc=$?
    caught=$(printf '%s\n' "$out" | grep -c '"ok":false')
    printf '%s\n' "$out" | grep '"ok":false' | head -n 3
    echo "$1 ($2 scenario): $caught failing seeds in $seeds (sim exit $rc)"
    if [ "$rc" -eq 0 ] || [ "$caught" -lt 1 ]; then
        echo "the simulation did not catch the $1 negative control"
        status=1
    fi
done
exit $status
