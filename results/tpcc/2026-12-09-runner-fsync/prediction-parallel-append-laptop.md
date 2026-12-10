# Prediction: the leader's parallel append on the laptop, fsync on (Dec 10)

Written after the runner A/B (Actions run 48471892388, `ab-48471892388/`)
showed no gain beyond noise there (32 terminals, medians 20,759 before
and 21,848 after, ranges overlapping; 1 terminal 4,309 and 4,858). That
runner's fsync takes 0.26 ms, so overlapping the leader's and a
follower's saves little. On the laptop a sync is `F_FULLFSYNC`, several
milliseconds, and 228 to 274 of them a second for the whole disk (Dec 8
probe). Committed and pushed before the runs below.

## The run

The laptop, fsync on, before = main `05ba4e5`, after = `a7b2fc1`, both
release builds; 5 nodes, 10 warehouses, seed 1, 10 s warmup. 1 terminal
for 30 s and 32 terminals for 60 s, two runs each, alternating which goes
first. Under the CPU guard; the load and the top processes are recorded
with each run. Not a quiet benchmark slot.

## Predictions

1. **1 terminal: after is at least 1.3x before,** and both after runs are
   above both before runs. With nothing queued, a commit round loses one
   of its two full syncs from the critical path.
2. **32 terminals: after is within 15% of before** (no gain beyond what
   two runs on a loaded laptop can show). There the disk's full syncs per
   second bound throughput, and the change does not reduce their number.
3. Every run passes the consistency check.
