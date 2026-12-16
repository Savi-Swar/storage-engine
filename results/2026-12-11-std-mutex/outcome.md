# std's Mutex in the cache shards, YCSB A to F against main on two runner models (outcome)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2, while this engine's CRC32 used the CPU's instructions. On Dec 16, building both for x86-64-v3 with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the cells measured, each inside its job's noise. RocksDB's figures here are from the slower build, so the ratios to RocksDB may flatter this engine. Not rerun; see the [audit](../../docs/rocksdb-build-audit.md).

**By the rule fixed before the run, m does not merge.** Condition 1 held:
on the tail runner, C's read p99 fell to 0.09x main's (13.8 against 154.2
us; 0.11x and 0.08x by run order), the cache-lock run's result reproduced
on a second runner model. Condition 2 failed: on both runners, YCSB E's
scan p99 rose to 2.5x and 2.8x main's, in both orders and in every one of
m's 12 E runs. E's insert p99 rose further, 6.9x and 7.7x. Next, by the
same rule: find what E's scans and inserts wait on under m, prediction
first, before choosing a fix.

Provenance: prediction committed and pushed at 5193bd3 (15:41:23Z, Dec
11). Dispatch 1 was created at 15:41:34Z. While it ran, before any of its
output was read, the addendum at 829a924 (pushed 15:45:34Z) added one
check that can only block a merge (C within each L0 shape); no
pre-registered measure or criterion changed. Three dispatches, every log
here:

| offload run | runner model              | class (main's round-1 C read p99) | what happened                                             |
| ----------- | ------------------------- | --------------------------------- | --------------------------------------------------------- |
| 48816428905 | Intel Xeon Platinum 8573C | tail (147.5 us)                   | complete: `runner-tail/`                                  |
| 48825998686 | AMD EPYC 7763             | tail (135.2 us)                   | stopped after round 1 (tail already measured): `stopped/` |
| 48828042804 | AMD EPYC 7763             | no tail (21.9 us)                 | complete: `runner-notail/`                                |

`summary.json` comes from `analyse.py`, which checks each row's commit,
size and seed against the run's arm, and checks the round orders.

## Against the prediction (m over main, median of 6 runs; by order in brackets: m first, m second)

| measure            | tail runner: predicted | measured             | verdict       | no-tail runner: predicted | measured             | verdict       |
| ------------------ | ---------------------- | -------------------- | ------------- | ------------------------- | -------------------- | ------------- |
| C read p99         | 0.1x to 0.4x           | 0.09x (0.11x, 0.08x) | missed: below | 0.9x to 1.1x              | 0.69x (0.67x, 0.71x) | missed: below |
| B read p99         | 0.2x to 0.7x           | 0.69x (0.69x, 0.69x) | held          | 0.9x to 1.1x              | 0.85x (0.85x, 0.84x) | missed: below |
| D read p99         | 0.3x to 0.9x           | 0.78x (0.76x, 0.80x) | held          | 0.9x to 1.1x              | 0.89x (0.87x, 0.91x) | missed: below |
| A read p99         | 0.3x to 1.1x           | 0.96x (0.91x, 1.00x) | held          | 0.9x to 1.1x              | 0.97x (0.98x, 0.98x) | held          |
| F read p99         | 0.3x to 1.1x           | 0.94x (0.94x, 0.95x) | held          | 0.9x to 1.1x              | 0.94x (0.95x, 0.92x) | held          |
| E scan p99         | 0.7x to 1.1x           | 2.50x (2.50x, 2.50x) | missed: above | 0.9x to 1.1x              | 2.77x (2.77x, 2.78x) | missed: above |
| throughput A, F    | 0.9x to 1.1x           | 1.00x, 0.98x         | held          | 0.9x to 1.1x              | 1.00x, 0.99x         | held          |
| throughput B, C, D | 0.9x to 1.2x           | 0.99x, 0.96x, 0.99x  | held          | 0.9x to 1.1x              | 1.00x, 0.97x, 0.99x  | held          |
| throughput E       | 0.9x to 1.1x           | 0.97x                | held          | 0.9x to 1.1x              | 0.99x                | held          |

12 of 18 held. Write p99 (reported, not scored): A 0.99x and 0.99x; B
1.32x and 1.18x; D 1.18x and 1.12x; E inserts 6.86x and 7.68x; F
read-modify-writes 1.02x and 0.99x (tail, no tail), each of B, D and E
above 1.0 in both orders on both runners.

The addendum's check on C does not block. On the tail runner, the one
shape with 2 or more runs of each (no L0 files at the end of the run: m 3,
main 6) gives m 0.08x main's read p99 and 1.00x its throughput; m's other
three C runs ended with 1, 2 and 3 L0 files, a shape main never had. On
the no-tail runner every C run of both ended with 2 L0 files: 0.69x and
0.97x.

## What it says

- **The C result holds on another runner model,** a Xeon Platinum 8573C:
  13.8 against 154.2 us. There RocksDB's C read p99 was 14.7 us and its
  throughput 829 thousand operations a second, against m's 846 thousand,
  so m matched RocksDB on C. B and D's read p99 fell too (0.69x and 0.78x).
- **E is the cost.** Every m run on E had a scan p99 of 1,575 to 2,343 us,
  against main's 627 to 861 us, while m's median scan was faster (p50 46
  against 60 us on the tail runner). A faster median with a much longer tail is what an unfair lock can give: `std::sync::Mutex` makes no fairness guarantee, so a thread that keeps re-taking the lock can starve one already waiting, while `parking_lot`'s documented eventual fairness forces a hand-over to a waiter on average every 0.5 ms. That is a reading, not measured. Why E's inserts, which do
  not take a cache lock themselves, wait 1.2 to 2.4 ms under m is not
  known.
- **The tail is not a property of the runner model.** The two EPYC 7763
  dispatches gave main's C read p99 of 135.2 us and 21.9 us in round 1.
  Earlier runs had suggested the Xeon 6975P-C has the tail and the EPYC
  9V74 does not; this run shows the same model can go either way.
- **Off the tail runner m still helped reads,** C's read p99 0.69x, B
  0.85x, with no throughput difference beyond the noise, but E's scan p99
  rose 2.8x there as well.

## Limits

One complete run per class, each on one runner (Xeon Platinum 8573C, EPYC
7763; 4 vCPUs). The post-load state is not controlled: each row records
only the L0 file count at the end of its run, which on A, B, D, E and F
reflects the run's own writes too. The reading about lock fairness is not
measured; the next step is to measure it.
