# A CLOCK block cache whose hits take no lock, against main and RocksDB (outcome)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2, while this engine's CRC32 used the CPU's instructions. On Dec 16, building both for x86-64-v3 with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the cells measured, each inside its job's noise. RocksDB's figures here are from the slower build, so the ratios to RocksDB may flatter this engine. Not rerun; see the [audit](../../docs/rocksdb-build-audit.md).

**Negative result. By the rule fixed before the run, clock does not
merge.** It failed both conditions on the tail runner: its C read p99 at
8 threads was 140.5 us against main's 130.7 (1.08x; 0.95x and 1.19x by
run order) and RocksDB's 10.4, so taking the lock off the block cache's
hit path left main's C tail in place. And it was worse than main on
nearly everything else: throughput 0.87x to 0.96x main's in every
condition on both runners, read and scan p99 1.18x to 2.10x main's in 14
of 16 conditions (the two others, both on the tail runner: C at 8 threads,
1.08x, and B, 0.82x). That cost shows on the no-tail runner too, where there
is no tail to remove, so it is the cost of the new cache itself (a
`papaya` lookup with its epoch pin and an `Arc` clone per hit), not of
the tail. That alone would keep clock out regardless of the tail.

Provenance: prediction and code pushed together at 404af07 (00:29:55Z,
Dec 12), before any run; no addendum. Main is 11ff992. The clock arm is kept on
branch `profile/try-clock` (404af07); this PR carries only the results.
Scored by `analyse.py`, which checks every row's commit, size, settle
flag and the round orders, and writes `summary.json`.

| offload run | runner model              | class (main's C read p99 at 8 threads, round 1) | what happened                             |
| ----------- | ------------------------- | ----------------------------------------------- | ----------------------------------------- |
| 48906184923 | Intel Xeon 6975P-C        | (smoke, 100,000 records)                        | COMPLETE: `smoke/`                        |
| 48907449078 | Intel Xeon 6975P-C        | tail (125.1 us)                                 | complete: `runner-tail/`                  |
| 48921846669 | Intel Xeon Platinum 8573C | tail (141.8 us)                                 | stopped after round 1's C (tail measured): `stopped/` |
| 48931452198 | AMD EPYC 7763             | no tail (20.8 us)                               | complete: `runner-notail/`                |

A fourth dispatch attempt got no run id from offload and never ran.

## Against the prediction (clock over main, median of 6 runs; by order in brackets: clock first, clock second)

Each ratio is the ratio of medians: of all 6 rounds, or of the 3 rounds
in each order for the bracketed figures.

| measure                                   | tail: predicted | measured             | verdict       | no tail: predicted | measured             | verdict       |
| ----------------------------------------- | --------------- | -------------------- | ------------- | ------------------ | -------------------- | ------------- |
| C read p99, 8 threads                     | 0.05x to 0.3x   | 1.08x (0.95x, 1.19x) | missed: above | 0.5x to 1.1x       | 1.18x (1.19x, 1.19x) | missed: above |
| C read p99, 8 threads, clock over RocksDB | 1.1x or less    | 13.5x                | missed        | 1.1x or less       | 1.45x                | missed        |
| E scan p99, 8 threads                     | 0.5x to 1.1x    | 2.04x (2.03x, 2.05x) | missed: above | 0.5x to 1.1x       | 1.69x (1.70x, 1.69x) | missed: above |
| E insert p99, 8 threads                   | 0.5x to 1.25x   | 2.35x (2.32x, 2.38x) | missed: above | 0.5x to 1.25x      | 2.15x (2.11x, 2.17x) | missed: above |
| B and D read p99                          | 0.3x to 1.0x    | 0.82x; 1.20x         | missed (D)    | 0.7x to 1.1x       | 1.37x; 1.44x         | missed        |
| A and F read p99                          | 0.5x to 1.1x    | 1.50x; 1.42x         | missed        | 0.9x to 1.1x       | 1.40x; 1.43x         | missed        |
| throughput, every condition               | 0.9x to 1.2x    | 0.89x to 0.95x       | missed (E, 8 threads) | 0.9x to 1.2x | 0.87x to 0.96x       | missed (E, both thread counts) |
| C read p99, 4 threads                     | 0.5x to 1.1x    | 2.10x (2.13x, 2.06x) | missed: above | 0.5x to 1.1x       | 1.63x (1.58x, 1.64x) | missed: above |
| E scan p99, 4 threads                     | 0.8x to 1.1x    | 1.45x (1.47x, 1.44x) | missed: above | 0.8x to 1.1x       | 1.47x (1.47x, 1.48x) | missed: above |
| main's C read p99, 4 threads, absolute    | under 40 us     | 9.7 us               | held          | under 40 us        | 12.3 us              | held          |

2 of 20 held.

## The merge rule

1. Tail runner, C read p99 at 8 threads at most 1.1x RocksDB's and at
   most 0.5x main's in both orders: failed (13.5x and 1.08x).
2. No condition more than 10% worse than main in both orders, and E's
   insert p99 not above 1.25x: failed on both runners. Tail runner: A, D,
   E and F's p99 at 8 threads and C and E's at 4. No-tail runner: every
   condition's p99, and E's throughput at both thread counts. E's insert
   p99 was 2.35x and 2.15x.

## What it says

- **The hit path's lock is not what carries the tail.** Clock's hits
  take no lock and its C read p99 on the tail runner was main's
  (140.5 against 130.7 us). Arm m, which kept every lock but made it
  `std::sync::Mutex`, did remove it (13.8 against 154.2 us,
  `results/2026-12-11-std-mutex/`). Clock still takes a `parking_lot`
  mutex for every insert, that is for every miss. Whether that lock is
  the cause is the next run's question (clock against clock with std's
  Mutex on its ring), after a measurement of how often C's reads miss.
- **The tail needs more runnable client threads than vCPUs.** By the
  reading fixed before the run: on the tail runner main's C read p99 was
  9.7 us at 4 threads and 130.7 us at 8. Waits on a lock grow when the
  thread holding it is preempted. Clock made no gain at either thread
  count, so its E comparison at 4 and 8 threads attributes nothing.
- **Against RocksDB the picture is the earlier one.** On the tail runner
  RocksDB's C read p99 was 10.4 us against main's 130.7. On E at 8
  threads RocksDB's scan p99 was higher than main's on both runners (1,471
  and 3,074 us against 481 and 764).

## Limits

One complete run per class, each on one runner (Xeon 6975P-C, EPYC 7763;
4 vCPUs); the stopped tail dispatch ran on a third model. The clock arm
replaces only the block cache; the table cache keeps the sharded LRU. The
cost attributed to `papaya` is the whole difference between the two
caches, not separately measured.
