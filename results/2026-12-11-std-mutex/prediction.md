# std's Mutex in the cache shards, YCSB A to F against main on two runner models (prediction, Dec 11, before the run)

On a Xeon 6975P-C runner, `std::sync::Mutex` in the block and table caches'
shards instead of `parking_lot`'s cut C's read p99 to 0.13x main's (17.8
against 138.4 us, 0.16x and 0.14x by run order;
`results/2026-12-11-cache-lock-arms/`). That run measured C only, on one
runner model. Before the change merges it has to hold up on every workload,
including A and F where writers take the locks too, and do no harm on a
runner model where main has no tail to fix.

Arms: **base** = this commit (engine as on main, 9e5d88b; the engine code is
unchanged since 969c3f0); **m** = branch `profile/try-stdmx`, 5c9bf23 (one
change against 969c3f0: `src/cache.rs`); **rocks** = RocksDB with
statistics off, from base's binary, for context. Release binaries built as
shipped (`--features rocksdb-bench`) in the same job.

Setup, as in `results/2026-12-11-pin-tables/`: one GitHub runner, 4 vCPUs.
Workloads A to F; 1,000,000 records of 1,000 B, 1,000,000 operations, 8
client threads, every run from a fresh load. 6 rounds; within a workload,
round r runs the three arms in the r-th of the six possible orders, so each
pair of arms runs in each order three times.

Two runs, on two runner models, each classified by base's C read p99 in
round 1:

- **tail**: 80 us or more (seen on the Xeon 6975P-C);
- **no tail**: under 40 us (seen on an AMD EPYC 9V74, 21 to 28 us).

A dispatch whose class is already measured, or whose round-1 base C p99 is
40 to 80 us, stops after round 1 and is reported. At most 6 dispatches, one
in flight. If either class is missing after 6, the result is reported as
incomplete and m does not merge on it.

Every ratio is m's median over its 6 runs over base's, also reported for
the 3 rounds where m ran first of the pair and the 3 where it ran second. A
difference counts only if both halves are on the same side of 1.0, and a
gap under 10% is within the noise. The scored latency is the p99 of each
workload's reads (E: scans); writes' p99 (A and B updates, D and E inserts,
F read-modify-writes) are reported too. Main's run-to-run spread, including
the two modes seen on C, is reported as measured; m is scored against it.

| measure (m over base)  | tail runner  | no-tail runner |
| ---------------------- | ------------ | -------------- |
| C read p99             | 0.1x to 0.4x | 0.9x to 1.1x   |
| B read p99             | 0.2x to 0.7x | 0.9x to 1.1x   |
| D read p99             | 0.3x to 0.9x | 0.9x to 1.1x   |
| A read p99             | 0.3x to 1.1x | 0.9x to 1.1x   |
| F read p99             | 0.3x to 1.1x | 0.9x to 1.1x   |
| E scan p99             | 0.7x to 1.1x | 0.9x to 1.1x   |
| throughput, A and F    | 0.9x to 1.1x | 0.9x to 1.1x   |
| throughput, B, C and D | 0.9x to 1.2x | 0.9x to 1.1x   |
| throughput, E          | 0.9x to 1.1x | 0.9x to 1.1x   |

Decision, fixed now. m merges if both hold:

1. on the tail runner, C's read p99 is below 0.9x base's in both orders;
2. on neither runner is any workload's throughput below 0.9x base's in both
   orders, or any workload's scored p99 above 1.1x base's in both orders.

If 1 fails, m does not merge and the C result of the cache-lock run is
reported as not reproduced. If 2 fails, m does not merge as is; the
regression is reported with its workload and runner, and the next step is
named from it, prediction first.

## Addendum while the first dispatch runs, before any of its output is read (Dec 11)

The cache-lock run's rows show that the LSM shape a load leaves behind
varies from run to run: the harness's settle step waits until no
compaction is pending, and three L0 files sit below the trigger, so a run
starts with no L0 files or with three, by timing. On C, main's p99 and
throughput differ by shape (138 to 144 us and 1,041 thousand operations a
second with none; 91 to 106 us and 808 thousand with three), and the arms
drew the shapes in different proportions, which moved pooled ratios.

Each row's `engine_stats.levels` records the L0 file count at the end of
the run, which on the read-only workload C is the post-load shape. The
predictions and the decision above stay as written, on pooled ratios.
Added, as a check that can only block a merge, never rescue one: for C,
m and base are also compared within each shape that has at least 2 runs
of each. If within such a shape m's median throughput is below 0.9x
base's, or its median read p99 above 1.1x base's, m does not merge on
this run, and the next step is a rerun with the post-load state fixed (a
full compaction before the run phase). The shape mix of every arm on every
workload is reported. A harness option that fixes the post-load state is
left for a later change.
