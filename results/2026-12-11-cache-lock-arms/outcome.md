# The caches' shard locks and C's read tail: three arms against main (outcome)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2, while this engine's CRC32 used the CPU's instructions. On Dec 16, building both for x86-64-v3 with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the cells measured, each inside its job's noise. RocksDB's figures here are from the slower build, so the ratios to RocksDB may flatter this engine. Not rerun; see the [audit](../../docs/rocksdb-build-audit.md).

**By the rule fixed before the run, arm m is the one candidate: with
`std::sync::Mutex` in the caches' shards instead of `parking_lot`'s, C's
read p99 fell to 0.13x main's (17.8 us against 138.4 us), 0.16x and 0.14x
by run order, with no throughput difference that holds in both orders.**
RocksDB's was 9.6 us on the same runner. Next, by the same rule, m gets
its own prediction and a YCSB A to F A/B against main before it merges.
128 block-cache shards (a) and read-locked hits with lazy promotion (b)
did not move the p99 in both orders. b's throughput ratio came out below 0.9x in both orders, but within each post-load LSM shape (see below) b was not slower.

The mechanism test came out half right. Removing the yield did cut the
tail. But m also cut the switch-outs to 0.21x main's (0.0088 per
operation), where the addendum predicted the same contention with a
cheaper wait (0.3x to 1.5x). So this run cannot say whether the gain is a
cheaper wait or fewer waits; the strong form of the model is not shown.

Provenance: prediction committed at 0adbd84 (14:53:18Z, Dec 11) and pushed by 14:54:45Z, addendum (futex counts) committed at 18ccc95 (14:55:33Z) and pushed by 14:56:49Z, both before any gated run. Three dispatches, every log in `runner/`:

| offload run | runner model       | what happened                                                                                                            |
| ----------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------ |
| 48807524367 | Intel Xeon 6975P-C | ungated smoke run at 0adbd84 (100,000 records, one round, no futex count); pipeline check, not a measurement             |
| 48809501708 | AMD EPYC 9V45      | ungated smoke run at 18ccc95 with the futex count; pipeline ok (main's p99 3.4 us at 100,000 records); not a measurement |
| 48811071411 | Intel Xeon 6975P-C | **the run**: gate passed (main's round-1 read p99 144.0 us), 50 of 50 runs                                               |

`runner/summary.json` is produced from the run's log by
`runner/summarize.py`; `runner/cab.sh` is the script as dispatched. Each
arm's binary was built in that job from its branch, checked against the
commit named in the prediction, and each row records its commit.

## Against the prediction (C, 1,000,000 records, 1,000,000 operations, 8 threads, 10 rounds)

Medians over the 10 runs per arm; ratios are over main ("base"), with the
two run-order halves in brackets (arm before base, arm after).

| measure                                                                               | predicted           | measured                          | verdict                                     |
| ------------------------------------------------------------------------------------- | ------------------- | --------------------------------- | ------------------------------------------- |
| base: `sched_yield` per operation                                                     | 0.1 or more         | 0.041                             | missed: below                               |
| a: yields per operation over base                                                     | 0.7x to 1.0x        | 1.83x (0.11x, 3.68x)              | missed: halves disagree                     |
| a: read p99 over base                                                                 | 0.9x to 1.1x        | 0.79x (1.15x, 0.70x)              | held: halves disagree, so no change claimed |
| m: yields per operation                                                               | under 0.01          | 0.0000                            | held (by construction)                      |
| m: read p99 over base                                                                 | 0.2x to 0.6x        | 0.13x (0.16x, 0.14x)              | missed: below (a larger drop)               |
| m: throughput over base                                                               | 0.8x to 1.2x        | 0.89x (1.06x, 0.93x)              | held                                        |
| b: yields per operation                                                               | under 0.01          | 0.029                             | missed                                      |
| b: read p99 over base                                                                 | 0.3x to 0.7x        | 0.88x (0.88x, 0.91x)              | missed                                      |
| b: throughput over base                                                               | 1.0x to 1.3x        | 0.89x (0.89x, 0.87x)              | missed: below, both orders                  |
| model: p99 below 0.9x in both orders exactly when yields per operation are under 0.01 | holds for all three | a: no, no; m: yes, yes; b: no, no | held (trivially for m)                      |
| m: `futex` calls per operation                                                        | 0.01 or more        | 0.049                             | held                                        |
| m: `sched_switch` per operation over base                                             | 0.3x to 1.5x        | 0.21x (0.06x, 0.21x)              | missed: below                               |
| base: `futex` calls per operation                                                     | under 0.01          | 0.020                             | missed: above                               |

Five of 13 held. Every arm against RocksDB, medians: read p99 base 14.4x,
a 11.3x, m 1.86x, b 12.7x; throughput base 0.89x, a 0.83x, m 0.80x, b
0.79x.

## What it says

- **m is the candidate.** Its p99 is below 0.9x base's in both orders
  (0.16x and 0.14x) and its throughput is not below 0.95x in both (1.06x
  and 0.93x). Nine of its ten runs were 10.6 to 21.6 us; in round 8 it was
  194.3 us, with 321,722 futex calls and 45,566 switch-outs, 4 to 11 times and 4 to 7 times its other runs' counts.
- **The model holds in the weak form only.** The arm whose yields fell
  under 1 per 100 operations is the one whose tail fell; the two that kept
  yielding (a at 0.075 per operation, b at 0.029) kept the tail. But m
  also switched out about a fifth as often as base, and below 0.01 per
  operation; its futex calls rose to 2.5x base's, so most of them did not
  put a thread to sleep. That is what an adaptive mutex does when it
  spins and then finds the lock free, and it means contention as counted
  by sleeps fell too.
- **Main runs in two modes, and they go with the LSM shape the load left
  behind.** Each row's `engine_stats` records the levels. All six base
  runs with no L0 files (6 compactions) yielded about 0.04 times per
  operation with a p99 of 138 to 144 us; all four with 3 L0 files (4
  compactions, about 2.8 million bloom-filter rejects against 0.36 to 0.49
  million) yielded 0.14 to 0.30 times per operation with a p99 of 91 to
  106 us. a splits the same way: 3 L0 files with 0.13 to 0.26 yields per
  operation, none with 0.017 to 0.023. This is an observed association;
  the cause is not measured, though most likely it is whether the load's
  last compaction finished before the run phase. Throughput depends on the
  shape too: base's median is 1,041 thousand operations a second with no
  L0 files and 808 thousand with three.
- **The arms drew the shapes in different proportions,** which moves the
  pooled ratios: base 6 runs with no L0 files and 4 with three; a 5 and 4,
  plus one with two; m 5 and 5; b 4 and 6. a's disagreeing halves are
  probably this mix. b's pooled throughput ratio (0.89x, below 0.9x in
  both orders) is too: within shape, b's median throughput is 1.01x
  base's with no L0 files (1,052 against 1,041 thousand) and 1.11x with
  three (899 against 808 thousand). So b is not shown to be slower; the
  verdict in the table stays as the pre-registered ratio computed it.
- **m's gain holds within each shape.** Read p99 median 12.0 against 140.1
  us with no L0 files (0.09x), 21.4 against 96.7 us with three (0.22x);
  throughput 0.99x and 1.07x.

## Limits

One gated run, on one runner model (Xeon 6975P-C, 4 vCPUs, KVM); the two
smoke runs are not measurements. `perf stat` was attached to every run's
process for the run phase, the same way for every arm. The `futex` count
is system calls, waits and wakes together, not sleeps. m changes both
caches' locks; which cache's change carries the gain is not separated. No workload but C was run, and m's effect on writes is not measured. The post-load state is not controlled: each run starts from whatever LSM shape its load left (no L0 files or three, mostly), so every pooled ratio mixes the two shapes in proportions that differ by arm; the within-shape figures above are after the fact, with 4 to 6 runs per cell and no order split.
