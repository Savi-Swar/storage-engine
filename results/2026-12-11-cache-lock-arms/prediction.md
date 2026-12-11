# The caches' shard locks and C's read tail: three arms against main (prediction, Dec 11, before the run)

On the Xeon 6975P-C runners this engine's read p99 on YCSB C is 110 to 161
us against RocksDB's 11 us. Whole-stack profiles
(`results/2026-12-11-c-offcpu/`) put all of its readers' yields on the
two caches' shard mutexes: on main, 85% under the table cache and 14% under
the block cache (0.14 switch-outs per operation); with the table cache off
the read path, 94.5% under the block cache (0.028 per operation), and the
p99 did not move. The yields are `parking_lot`'s spin-wait, which calls
`sched_yield` up to seven times before it parks.

The model under test: with 8 client threads on 4 vCPUs a yield costs the
yielding read on the order of 100 us, so the read p99 is that cost as long
as more than about 1% of reads yield, however many do. A change moves the
p99 only if it brings the yields below about 1 per 100 operations.

Arms, each one change against main (969c3f0), the same `ShardedLru` code
serving both caches unless said:

- **a**: the block cache in 128 shards instead of 16 (the table cache stays
  at 16). Branch `profile/try-shards`, 20b91c0.
- **m**: `std::sync::Mutex` instead of `parking_lot`'s in every shard of both
  caches. On Linux it spins briefly and then sleeps on a futex, with no
  `sched_yield`. A test of the mechanism: same contention, different wait.
  Branch `profile/try-stdmx`, 5c9bf23.
- **b**: each shard behind a `parking_lot` `RwLock`; a hit takes it shared
  and moves the entry to the front only if it has aged out of the front
  quarter and `try_write` gets the lock at once. Inserts and removes take it
  exclusively. Readers do not yield on readers (`parking_lot` uses
  `spin_no_yield` there), only behind a writer. Branch `profile/try-lazy`,
  efe7f39.
- **base**: main. **rocks**: RocksDB with statistics off, same harness.

Setup: one GitHub runner, any model; five release binaries built as
shipped in the same job (rocks from base's binary, `--features
rocksdb-bench`). Workload C only, 1,000,000 records of 1,000 B, 1,000,000
operations, 8 client threads, every run from a fresh load. `perf stat`
attaches after the load and counts `sched_yield` system calls and
`sched_switch` events for the process during the run phase. 10 rounds:
rounds 1 to 5 run the arms in the five rotations of (base, a, m, b, rocks),
rounds 6 to 10 in the five rotations of the reverse, so each arm runs
before base in 5 rounds and after it in 5.

Gate on the phenomenon: the run counts only if base's read p99 in round 1
is 80 us or more; otherwise it stops after round 1, and the model and p99
are reported. At most 6 dispatches, one in flight, after one ungated smoke
run (any runner, 100,000 records) that must show a non-zero `sched_yield`
count for base and five rows per round.

Every ratio is a median over the arm's 10 runs over base's, also reported
for the 5 rounds where the arm ran first of the pair and the 5 where it ran
second. A difference counts only if both halves are on the same side of
1.0, and a gap under 10% is within the noise.

| measure                                                                                                      | predicted                |
| ------------------------------------------------------------------------------------------------------------ | ------------------------ |
| base: `sched_yield` calls per operation                                                                      | 0.1 or more              |
| a: yields per operation over base                                                                            | 0.7x to 1.0x             |
| a: read p99 over base                                                                                        | 0.9x to 1.1x (no change) |
| m: yields per operation                                                                                      | under 0.01               |
| m: read p99 over base                                                                                        | 0.2x to 0.6x             |
| m: throughput over base                                                                                      | 0.8x to 1.2x             |
| b: yields per operation                                                                                      | under 0.01               |
| b: read p99 over base                                                                                        | 0.3x to 0.7x             |
| b: throughput over base                                                                                      | 1.0x to 1.3x             |
| model: an arm's p99 is below 0.9x base's in both orders exactly when its yields per operation are under 0.01 | holds for all three arms |

Each arm over rocks (throughput and read p99) is reported as measured.

Decision, fixed now: an arm is a candidate if its read p99 is below 0.9x
base's in both orders and its throughput is not below 0.95x in both
orders. The best candidate (lowest p99) then gets its own prediction and a
YCSB A to F A/B against main before it merges. If no arm is a candidate,
the next step is the CLOCK cache (hits with no lock, an atomic reference
bit), with its own prediction. If the model fails (an arm under 0.01 yields
per operation with no p99 change, or the reverse), that is reported as the
main result and the next step is named from it.

## Addendum before any gated run (Dec 11): a contention count that m cannot remove

Arm m removes `sched_yield` by construction, so its yields per operation
will be near zero whether or not contention fell, and the model's test is
trivially met for m. So every run also counts `futex` system calls
(`syscalls:sys_enter_futex`, waits and wakes together) next to
`sched_yield` and `sched_switch`, all per operation over the run phase.
For m, the real test is: contention stays (its `sched_switch` per
operation is at least 0.01, and its `futex` calls per operation are at
least 0.01), while its read p99 falls. That would show the same contention
with a cheaper wait, so the yield itself is the cost.

| measure (added) | predicted |
| --- | --- |
| m: `futex` calls per operation | 0.01 or more |
| m: `sched_switch` per operation over base's | 0.3x to 1.5x |
| base: `futex` calls per operation | under 0.01 (`parking_lot` rarely parks after its yields) |

If m's p99 falls with its `sched_switch` and `futex` counts at or above
0.01 per operation, the model holds for m in the strong sense. If m's p99
does not fall, the model fails for m. The smoke run before the gated
runs now also requires a non-zero `futex` count for m. Smoke run
48807524367, dispatched at 0adbd84 before this addendum, counts only
`sched_yield` and `sched_switch`; it checks the build and row pipeline and
is not a measurement.
