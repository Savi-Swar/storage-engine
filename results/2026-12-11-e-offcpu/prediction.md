# Where E's scans and inserts wait under std's Mutex, and what switches C's tail on (prediction, Dec 11, before the run)

`std::sync::Mutex` in the cache shards (arm m) cut C's read p99 to 0.09x
main's but raised YCSB E's scan p99 2.5x to 2.8x and its insert p99 6.9x
to 7.7x, on both runner classes (`results/2026-12-11-std-mutex/`). This run
finds where E's client threads spend their time off CPU under m and under
main, before choosing the next change. It also logs what control
suggested for the open question of why main's C tail shows on some runs
and not others: two EPYC 7763 runs with the same post-load tree gave 135
and 22 us.

Arms: **base** = this commit (engine as on main, 98a3b62, which has
`--settle-l0-empty`); **m** = branch `profile/try-stdmx2`, 6dd3704, the
same one-file change as 5c9bf23 (byte-identical diff of `src/cache.rs`)
on top of 98a3b62. Both built with frame pointers (`RUSTFLAGS="-C
force-frame-pointers=yes"`), so they differ from the shipped build; this
is a profile, not a timing comparison.

Setup, per dispatch, any runner, 1,000,000 records of 1,000 B, 8 client
threads, every run from a fresh load with `--settle-l0-empty` (L0 empty
when the run phase starts):

1. base C, 1,000,000 operations, not profiled;
2. m C, the same;
3. base E, 3,000,000 operations, with `offcputime-bpfcc` (user stacks,
   folded, microseconds off CPU per stack) attached to the process for 15 seconds, starting 8 seconds after the load ends (past the settle and its L0 step); the script checks afterwards that the window lay inside the run phase and stops otherwise;
4. m E, the same.

For every run the script logs nproc and the client thread count, and samples `/proc/stat` every 100 ms (the `steal` column, all CPU time, and `procs_running`). The run phase is taken as starting at the end of the load plus the row's settle time and ending at the process exit; the steal share is the steal column's growth over that interval as a share of all CPU time, and the run queue is the mean of `procs_running` over its samples.

Each client-thread (comm `ycsb`) off-CPU stack is weighted by its off-CPU
time and put in one bucket by the first `lsm` frame, with the rule of
`results/2026-12-11-c-offcpu/runner/buckets.py`: the block cache's own
frame (`ShardedLru<(u64, u64)`), the table cache's (`open_table`), a
`RwLock` or other mutex below it, or an `lsm` frame with no lock; a stack
with no `lsm` frame is not unwound. Each stack is also put under the
harness operation it belongs to (`Store>::scan`, `Store>::put`,
`Store>::get`, or none).

Dispatches: one ungated smoke run first (100,000 records, E 1,000,000
operations, 5-second window), which must show, for each E arm, a non-empty
profile with at least 80% of the client off-CPU time reaching an `lsm`
frame, and a `steal` and a `procs_running` line for every run. Then up to
4 dispatches, one in flight, until there is at least one tail run (base's
C read p99 80 us or more) and one no-tail run (under 40 us); every
dispatch's E profile is kept. The E predictions are scored on the first
complete dispatch, the C ones over all of them.

| measure                                                          | predicted                                                   |
| ---------------------------------------------------------------- | ----------------------------------------------------------- |
| E, m: block cache share of client off-CPU time                   | 50% or more                                                 |
| E, m: share of client off-CPU time under scans                   | 60% or more                                                 |
| E, client off-CPU time per operation, m over base                | 1.5x or more                                                |
| E, off-CPU time under inserts per insert, m over base            | 3x or more                                                  |
| profile: client off-CPU time reaching an `lsm` frame, each E arm | 80% or more                                                 |
| C, base: mean `procs_running` in the run phase, every run        | 6 or more (8 busy clients on 4 vCPUs, in both classes)      |
| C, base: steal share in the run phase                            | 2% or more in every tail run, under 2% in every no-tail run |

Decision, fixed now. If m's client off-CPU time on E is at least half
under the block cache, the next change takes the lock off the block
cache's hit path (a CLOCK cache with lock-free hits, as RocksDB's
HyperClockCache does), with its own prediction. If not, the largest
bucket is named and the next suspect follows from it, prediction first.
If the steal prediction holds, the README's tail note says the tail
appears on runners with steal; if it fails, the switch stays unexplained
and is reported as such.

## Addendum after the first smoke run, before any measurement (Dec 11)

The first smoke run (offload 48842252441, Xeon 6975P-C, 100,000 records)
stopped with PIPELINE FAILED, as designed: base's E profile was empty.
E's run phase lasted 4.8 seconds there, and `offcputime-bpfcc` compiles
its program before it starts tracing, so the process had exited before
tracing began. The check that the window lay inside the run phase passed
wrongly, because it took the end of the run phase as the moment the
script got past `offcputime`, not the end of the run. The script now takes
the run phase's end from the row (start plus the run's own seconds), and
the smoke run's E runs are 6,000,000 operations long. The measured
dispatches are unchanged (3,000,000 operations of E at 1,000,000 records;
the 15-second window starts 8 seconds after the load). The smoke run's
log is in `smoke/`; it is not a measurement, and the predictions and
decision above are unchanged.

Second smoke run (offload 48843198587, Xeon 6975P-C): stopped with
PIPELINE FAILED on m's C run, which lasted 0.2 seconds at 100,000
records, too short for two samples at 100 ms. At 1,000,000 records a C
run of 1,000,000 operations lasts about a second, which would leave the
steal share resting on about ten samples. So C runs are now 3,000,000
operations, in the smoke run (6,000,000) and in the measured dispatches
(3,000,000), a change to the setup above made before any measurement.
Everything else is unchanged; that log is in `smoke/` too.

Third smoke run (offload 48844089020, Xeon 6975P-C): the C runs sampled
(34 and 37 run-phase samples) and base's E profile recorded 984 stacks,
but none reached an `lsm` frame, so it stopped with PIPELINE FAILED. The
likely cause is that `offcputime-bpfcc` prints Rust symbols mangled, so no
frame contains `lsm::`. The script now demangles the folded stacks with
`rustfilt` before bucketing and prints three sample stacks to the log.
The bucket rule and everything else are unchanged; that log is in
`smoke/`.

Fourth smoke run (offload 48845003433, Xeon 6975P-C): passed (both E
profiles unwound, 99.9% and 91.4% of client off-CPU time; every run had
run-phase samples). The first measured dispatch (offload 48846125653, AMD
EPYC 9V74, main's C read p99 40.6 us, so neither class) then stopped with
PIPELINE FAILED: base's 15-second E window did not lie inside the run
phase, which lasted about 39 seconds there; the fixed 8-second start did
not account for a longer settle or a slower program compile. It counts as
one of the 4 dispatches; its log is in `stopped/`. Before the next
dispatch: the window now starts 2 seconds after the run phase is seen to
begin (the harness spawns its 8 client threads then; the script waits for
the process's thread count to rise by 8), and E runs are 6,000,000
operations. Measures, buckets and decision are unchanged.

Before the next smoke run: the smoke run is now the measured script
(`runner/eoff.sh`) with `SMOKE=1`, which changes only the record count
(100,000 instead of 1,000,000); the operation counts and the 15-second
window are the same, and the same check that the window lies inside the
run phase applies. A smoke run started at eb1ef8c with a 5-second window
(offload 48847075227) was cancelled before it finished; it is neither a
measurement nor one of the 4 dispatches.
