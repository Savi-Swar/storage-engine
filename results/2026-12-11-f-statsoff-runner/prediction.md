# RocksDB on YCSB F with statistics on and off, on one Linux runner (prediction, Dec 11, before the run)

On the laptop (`results/2026-12-10-laptop-statsoff/`), RocksDB ran F 0.74x
as fast with its statistics off as with them on, in both run orders,
opposite to A to E there and to a Linux runner at 10,000,000 operations
(2.1x faster without them, run 48547698810). Three of its six
statistics-off F runs had worst-case latencies of 146 to 393 ms. RocksDB's
stall counter is a statistic, so those rows could not say whether the
writers stalled. This run asks whether F's reversal shows up on a Linux
runner with the laptop's parameters, and counts stalls in a way that does
not depend on statistics.

Setup: one GitHub runner (x86, 4 vCPUs), one release binary built from
this commit with `--features rocksdb-bench`. RocksDB only, `--rocksdb-stats
on` against `off`, workloads F and A (A as the control, where statistics
are known to cost a lot on Linux), 1,000,000 records of 1,000 B, 1,000,000
operations, 8 client threads, every run from a fresh load, `--keep` so the
database's `LOG` files can be read after each run. 10 rounds; within a
round, F then A; odd rounds run statistics on first, even rounds off
first, so each order runs 5 times per workload. After each run, the
script counts the `Stalling writes` and `Stopping writes` lines in the
database's `LOG` files (load and run phases together), which RocksDB
writes whatever the statistics level.

Every ratio is a median over 10 runs, also reported for the 5 rounds
where statistics off ran first and the 5 where it ran second. A
difference counts only if both halves are on the same side of 1.0, and a
gap under 10% is read as within the noise.

| measure                                                   | predicted                          |
| --------------------------------------------------------- | ---------------------------------- |
| statistics off over on, throughput, F                     | 1.3x to 3.0x (faster without them) |
| the same, A                                               | 1.5x to 4.0x                       |
| statistics off over on, read p99, F and A                 | 0.3x to 1.0x                       |
| `Stalling` plus `Stopping` lines a run, F, off against on | within 2x of each other, medians   |

What the README does with it, fixed now: the statistics note's F sentence
gets one more clause. If F's ratio is above 1.0 in both orders here, it
says the reversal did not show on a Linux runner with the same parameters
(so it is the laptop's, still not explained). If it is below 1.0 in both
orders, it says the reversal also showed on Linux. Otherwise it says the
runner did not separate them. The stall-line counts are reported in the
outcome either way.
