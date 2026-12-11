# Keeping a point read's open table with its file: A/B (prediction, Dec 11, before the run)

The run-phase profile of C (`results/2026-12-11-read-path-runner/`) put
`TableOpener::open_table` at 16.9% of this engine's readers' CPU (self): a
table cache shard mutex, an LRU relink and an `Arc<Table>` clone on every
probe of every read. 98.6% of the readers' switch-outs were `sched_yield`
from `parking_lot`'s spin-wait, and the read p99 was 31 to 138 us against
RocksDB's 9 to 12 us. Which mutex the readers yielded on could not be read
from the stacks. This change keeps the open table with its live file after
the first point read (as long as the version has no more files than
`max_open_files`), so later reads skip the table cache.

Setup: one GitHub runner (x86, 4 vCPUs). Two release binaries in the same
job, built with `--features rocksdb-bench`: base = main before the change
(aadf45a), head = this branch. Three arms: base, head, and RocksDB with
`--rocksdb-stats off`. Workloads A (writes, the control), B, C, D; 1,000,000
records of 1,000 B, 1,000,000 operations, 8 client threads, every run from
a fresh load. 6 rounds; within a workload, round r runs the three arms in
the r-th of the six possible orders, so each pair of arms runs in each
order three times.

Every ratio is a median over its arm's 6 runs, also reported for the 3
rounds where the numerator's arm ran first of the pair and the 3 where it
ran second. A difference counts only if both halves are on the same side
of 1.0, and a gap under 10% is read as within the noise.

| measure (head over base) | predicted                      |
| ------------------------ | ------------------------------ |
| read p99, C              | 0.3x to 0.8x                   |
| read p99, B and D        | 0.4x to 0.9x                   |
| throughput, C            | 1.05x to 1.30x                 |
| throughput, B and D      | 1.02x to 1.20x                 |
| throughput, A            | 0.95x to 1.05x (no difference) |

Head over RocksDB is reported by workload as measured (throughput and read
p99), with no prediction.

Decision, fixed now: the change merges if C's read p99 (head over base) is
below 0.9 in both orders and no workload's throughput is below 0.95 in
both orders. Otherwise the code stays on its branch, the result is
written up as negative, and the next candidate (the block cache's shard
mutex, `ShardedLru::get` at 7.2%) gets its own prediction.

## Addendum before a second run (Dec 11, after the first)

The first A/B (offload 48741750340) landed on an AMD EPYC 9V74 runner.
There this engine's read p99 on C was 21 to 28 us before the change, not
the 101 to 138 us measured on the Intel Xeon 6975P-C runners of the
read-path runs, so the decision's p99 test had no tail to remove. Its
outcome is written up as measured: by the rule above the change does not
merge on that run.

Second run, same script and arms, this branch's head (same engine code
as 644ddcd; only results files differ), on the runner model where the
tail was measured: the script exits before building unless `lscpu` reports
`Intel(R) Xeon(R) 6975P-C`, and is dispatched again until one does. The
runner model is the only condition; no run that reaches the timed loop is
discarded.

Predictions and the decision rule are the ones above, unchanged: the
change merges if C's read p99 (head over base) is below 0.9 in both
orders and no workload's throughput is below 0.95 in both orders.
