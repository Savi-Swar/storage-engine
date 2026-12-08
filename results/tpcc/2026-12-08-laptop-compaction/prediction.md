# Prediction: the split shards' endless compaction and TPC-C (written 2026-12-08 17:17Z, before any run with the fix)

Found on the laptop with fsync off: 4 of a node's 5 compaction threads busy about 80% of the time
for 155 s with one terminal and 180 MB of data, flush threads idle (a scratch diagnostic run, not kept). Cause read from
the code: `straddles()` takes a file's reserved keys (\x00\x00...) for another shard's keys in
every shard whose range does not start at the beginning. Fix: 834deca.

Runner A/B (tpcc-ab.yml, 4 vCPUs, 5 nodes, 10 warehouses, fsync off, before = main 7d67f59):

1. 32 terminals: tpmC up by 15% to 100% (median of 3 against median of 3, ranges apart). The 20
   compaction threads that never rest share 4 vCPUs with the servers; how much they take I have
   not measured there, hence the wide range.
2. 1 terminal: tpmC up by 10% or more.
3. No consistency violation, unknown outcome or workload error in any run.

Laptop (same command as the Dec 8 slot, fsync off, 32 terminals, 60 s, oracle build plus the fix):

4. tpmC at least 5 times the slot's 781 to 804 (so 4,000 or more; those two figures are from
   a slot whose files are not in this repository), since a timestamp call was
   about 200 ms against 1.4 ms on the runner and the stall is in appends waiting on full syncs.
5. A node's compaction threads idle after the load settles: less than 5% of samples in
   `compaction_loop`'s work.
6. fsync on: up too, by less (the Raft log's own full syncs remain). No number predicted.

Wrong if: the runner gain at 32 terminals is under 15% or the ranges overlap (then the endless
compaction costs little where a sync is cheap, and the fix is a laptop fix); or the laptop stays
under 4,000 (then something else also stalls appends).

## Outcome (added after the runs, 2026-12-08 17:58Z)

1. Held: 32 terminals 19,561 to 38,156 tpmC-equivalent (median of 3 each), +95%, ranges apart
   (`results/tpcc-profile/ab-48116440260/`). Inside the range, near its top.
2. Held: 1 terminal 5,297 to 17,740, 3.3x (one run each).
3. Held: no violation, unknown outcome or workload error in any of the 8 runner runs or the 12
   laptop runs.
4. Held: laptop 54,103 and 56,849 at 32 terminals with fsync off.
5. Held: compaction threads working in 0% of samples after, 80.0% before.
6. fsync on rose too, by less: 104 to 448 with one terminal, 368 and 580 against 626 and 669 at 32.
