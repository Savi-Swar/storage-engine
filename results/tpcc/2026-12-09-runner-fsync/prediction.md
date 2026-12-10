# Prediction: TPC-C with the Raft log fsynced, on a runner (Dec 9)

Written before the run, at main `eecc3d2`, and pushed on its own before the
branch that runs it (`profile/tpcc-sync-1`), so the remote shows the order.

## Why this run

The README's TPC-C row (377 tpmC-equivalent, about 27x short) is the Dec 4
laptop slot with fsync on, measured while split shards rewrote their files
without rest (`docs/tpcc.md`, "The split shards' endless compaction"). Since
that fix, fsync-off runs on a 4-vCPU runner reach 37,118 to 38,197, and
fsync-on runs on the laptop 626 to 669, limited there by macOS full syncs
(228 to 274 a second for the whole disk). No run has measured fsync on with
Linux `fsync`, which is the configuration the 10k target is meant for. This
run measures it, against fsync off on the same runner, before any change.

## The run

One 4-vCPU `ubuntu-latest` runner, main's code, `tpcc` as in `tpcc-ab.yml`:
5 nodes, 10 warehouses, seed 1, 10 s warmup, 60 s measured. Three
repetitions each of fsync on and off at 32 terminals, alternating, then one
each at 1 terminal. Before the runs, a probe times 4 KiB appends each
followed by `fsync` in the work directory, from 1 thread and from 5.

## Predictions

1. **fsync on, 32 terminals: median of 3 between 2,000 and 20,000
   tpmC-equivalent; point guess 6,000.** The chance the median reaches the
   10,000 target: about one in three.
2. **fsync on is at least 2x below fsync off:** every fsync-on run below
   half the slowest fsync-off run at 32 terminals.
3. **Where a New-Order's time goes changes:** with fsync on, timestamps,
   prewrite and commit together exceed 50% of a New-Order's client time (they
   were 19% with fsync off on Dec 8: 12.73 + 6.89 + 8.76 of 146.60 ms, before
   the compaction fix).
4. **The probe:** one thread completes between 200 and 5,000 fsyncs a
   second, and five threads together fewer than 5x one thread.
5. Every run passes the consistency check with no violation, no unknown
   outcome and no transaction given up. (A requirement, not a guess: a
   failure here stops the throughput work.)

If 1 lands at or above 10,000, the row changes from "not met" with the
runner configuration stated, and the laptop number stays beside it. If not,
the next work is what 3 points at.
