# Read-heavy YCSB (B, C, D) against RocksDB with statistics off, on one Linux runner, with a profile (prediction, Dec 11, before the run)

The roadmap's year-end target is within 1.5x of RocksDB on every YCSB
workload. On the laptop with RocksDB's statistics off
(`results/2026-12-10-laptop-statsoff/`), this engine was 0.65x RocksDB's
throughput on C (RocksDB 1.54x faster), the one workload outside 1.5x; B
was 0.85x and D 0.86x. No runner has compared the two engines on B, C or D.
This run does that and profiles this engine on C, to pick what to change on
the read path.

Setup: one GitHub runner (x86, 4 vCPUs), one release binary built from this
commit with `--features rocksdb-bench` and line-table debug info (which does
not change the generated code). This engine with its defaults against
RocksDB with `--rocksdb-stats off`, workloads B, C, D, 1,000,000 records of
1,000 B, 1,000,000 operations, 8 client threads, both with a 256 MiB block
cache, every run from a fresh load. 6 rounds; odd rounds run this engine
first, even rounds RocksDB first. After the timed rounds, one more C run of
this engine under `perf record -g` (if `perf` installs on the runner), not
timed and not in the rows.

Every ratio is this engine's median over RocksDB's, over 6 runs, also
reported for the 3 rounds where this engine ran first and the 3 where it ran
second. A difference counts only if both halves are on the same side of 1.0,
and a gap under 10% is read as within the noise.

| measure                                                                                                                     | predicted      |
| --------------------------------------------------------------------------------------------------------------------------- | -------------- |
| this engine over RocksDB, throughput, C                                                                                     | 0.55x to 0.90x |
| the same, B                                                                                                                 | 0.60x to 1.00x |
| the same, D                                                                                                                 | 0.65x to 1.05x |
| this engine over RocksDB, read p99, B, C, D                                                                                 | 0.9x to 2.0x   |
| profile, C: share of samples in the block cache (lookup, locking, hashing) plus allocation and copying of blocks and values | 20% or more    |

What follows from it, fixed now: if C is below 0.67x in both orders here
(outside 1.5x), the gap is not the laptop's alone, and the next change goes
after the largest item in the profile, measured the same way against this
commit. If C is at or above 0.67x in both orders, the README's YCSB row says
that on this runner C is inside 1.5x, the laptop figure stays as measured,
and the profile still picks the next change.

## Addendum before the second run (Dec 11, after the first)

The first run's profile covered the load and the settle as well as the run
phase (a C run lasts about 1 second after 7 seconds of load and 4 to 6 of
settle), so it says nothing about C's reads; it is not used. The timed
rows showed this engine's read p99 at 40 to 138 us on B, C and D against
RocksDB's 9 to 12 us, with equal medians.

Second run, same runner type, this commit's binary: one C run of each
engine with 10,000,000 operations, `perf` attached only after the harness
prints the end of the load, recording CPU samples and `sched_switch`
events with call stacks; reports are read for the client threads (comm
`ycsb`; this engine's background threads have their own names) and, for
RocksDB, the same comm. Not timed for the comparison.

Hypothesis, stated before the run: this engine's client threads block on
the block cache's or table cache's shard mutexes (`lsm::cache`), whose
holder can be descheduled with 8 client threads on 4 vCPUs. Predicted: at
least half of this engine's client-thread `sched_switch` stacks in the run
phase go through a futex wait reached from `lsm::cache` or `lsm::db`, and
RocksDB's client threads switch out at most a third as often per
operation. If neither holds, the change is picked from the CPU profile
instead.
