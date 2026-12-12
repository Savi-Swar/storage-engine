# A CLOCK block cache whose hits take no lock, against main and RocksDB (prediction, Dec 11, before the run)

The E off-CPU profile (`results/2026-12-11-e-offcpu/`) put 79% to 92% of
main's scanning threads' off-CPU time under the block cache, and its
pre-registered rule names the next change: take the lock off the block
cache's hit path. This commit does that. `ClockCache` (`src/cache.rs`)
replaces the sharded LRU for data blocks only (the table cache keeps it):

- a hit is a lookup in a `papaya` hash map, whose reads take no lock
  (epoch-based reclamation), plus setting the entry's reference bit only
  if it is clear;
- inserts, removals and eviction take the shard's mutex, which guards a
  CLOCK ring of weak references (second chance: a set bit is cleared and
  the entry goes to the back; a clear bit is evicted);
- capacity, charge accounting, the 16 shards and the rule that the only
  entry is never evicted are as before.

The profile could not split the block cache's share between lock waits
and preemption, since 8 client threads on 4 vCPUs keep about half of all
thread time off CPU. So this run adds C and E at 4 client threads, one
per vCPU.

Arms: **clock** = this commit; **base** = main, 11ff992; **rocks** =
RocksDB through the same harness (base's binary, `--engine rocksdb`).
Every LSM run uses `--settle-l0-empty`. 1,000,000 records of 1,000 B and
1,000,000 operations per run, 8 conditions per round (A, B, C, D, E, F at
8 client threads; C and E at 4), 6 rounds; round r runs the arms of every
condition in the order used by the std Mutex run (each arm first in two
rounds and last in two), seed r. Script: `runner/cka.sh`.

Dispatches: one smoke run first, which is the same script with `SMOKE=1`
(100,000 records and operations; nothing else changes) and must end
COMPLETE. Then up to 4 dispatches, one in flight, until there is one
complete run on a tail runner (main's C read p99 at 8 threads 80 us or
more in round 1) and one on a no-tail runner (under 40 us); a dispatch of
a class already measured stops after round 1's C.

## Predicted (clock over base unless stated; median of 6 runs, and the same side in both run orders)

| measure                                         | tail runner      | no-tail runner   |
| ----------------------------------------------- | ---------------- | ---------------- |
| C read p99, 8 threads                           | 0.05x to 0.3x    | 0.5x to 1.1x     |
| C read p99, 8 threads, clock over RocksDB       | 1.1x or less     | 1.1x or less     |
| E scan p99, 8 threads                           | 0.5x to 1.1x     | 0.5x to 1.1x     |
| E insert p99, 8 threads                         | 0.5x to 1.25x    | 0.5x to 1.25x    |
| B and D read p99                                | 0.3x to 1.0x     | 0.7x to 1.1x     |
| A and F read p99                                | 0.5x to 1.1x     | 0.9x to 1.1x     |
| throughput, every condition                     | 0.9x to 1.2x     | 0.9x to 1.2x     |
| C read p99, 4 threads                           | 0.5x to 1.1x     | 0.5x to 1.1x     |
| E scan p99, 4 threads                           | 0.8x to 1.1x     | 0.8x to 1.1x     |
| main's C read p99, 4 threads, absolute          | under 40 us      | under 40 us      |

## Merge rule, fixed now

Clock merges if both hold:

1. On the tail runner, clock's C read p99 at 8 threads is at most 1.1x
   RocksDB's and at most 0.5x main's, in both run orders.
2. On both runners, no condition (the 4-thread ones included) has a
   scored p99 (reads; scans on E) or a throughput more than 10% worse than
   main's in both run orders, and E's insert p99 is not above 1.25x main's
   in both orders.

Otherwise it does not merge, and the outcome names the measure that
failed.

## Reading of the 4-thread conditions, fixed now

If main's C read p99 on the tail runner is under 40 us at 4 threads while
80 us or more at 8, the tail needs more runnable client threads than
vCPUs: waits on the shard lock grow when the thread holding it is
preempted (lock-holder preemption). If main keeps a C read p99 of 80 us or
more at 4 threads, preemption by other clients is not needed for the
tail, and the lock alone is the cause. Clock's ratio to main on E is
compared at 4 and 8 threads the same way: a gain at 8 threads that is
gone at 4 is attributed to preemption while the lock is held.
