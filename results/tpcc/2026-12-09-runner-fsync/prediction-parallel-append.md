# Prediction: a leader's appends sent before its own fsync (Dec 9)

Written before the A/B run, and pushed with the change (`f45f389` on
`claude/leader-parallel-append`) before the branch that runs it
(`profile/ab-parallel-append-sync`). It was written before the fsync-on
baseline (`prediction.md`, Actions run 48469969385) had finished, so it
does not use that run's numbers.

## The change

Before, a commit round was: the leader fsyncs, then sends, then a follower
fsyncs and answers. After, the leader sends first, so the two fsyncs
overlap and a round costs about one fsync plus the network. Every
timestamp (a log entry on shard 0), prewrite and commit is such a round.

## The run

`tpcc-ab.yml`'s steps on one 4-vCPU runner, with fsync ON (the only
change to the workflow on the profile branch): before is main `05ba4e5`,
after is `f45f389`; 5 nodes, 10 warehouses, seed 1, 10 s warmup, 60 s
measured; 32 terminals three times each, alternating which goes first,
and 1 terminal once each.

## Predictions

1. **32 terminals: the after median is 15% to 80% above the before
   median; point guess 40%,** and the slowest after run is above the
   fastest before run.
2. **1 terminal: 20% to 90% higher** (one run each, so direction only).
3. **The time per timestamp call falls by at least 25%** at 1 terminal,
   where nothing queues.
4. Every run passes the consistency check: no violation, no unknown
   outcome, no transaction given up.

If 1 fails with the ranges overlapping, the change is kept only if it
costs nothing (it removes no safety check) and the write-up says it did
not show.
