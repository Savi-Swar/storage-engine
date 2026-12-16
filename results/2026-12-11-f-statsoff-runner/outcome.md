# RocksDB on YCSB F with statistics on and off, on one Linux runner (outcome)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2. The comparisons here set RocksDB against itself in that one build, so they stand, but RocksDB's absolute rates and latencies are from the slower build. See the [audit](../../docs/rocksdb-build-audit.md).

The prediction (`prediction.md`) was committed at fe5ff84 and pushed at
06:02Z on Dec 11; the offload run (48725223889) was created at 06:02:47Z
and its first timed run started at 06:10:53Z, on the binary built from that
commit. One GitHub runner: AMD EPYC 7763, 4 vCPUs, Linux 7.0 (Azure).
Rows: `runner/ycsb.jsonl` (40: F and A, statistics on and off, 10 rounds;
the round is the row's `seed`). Stall lines from RocksDB's `LOG`:
`runner/stalls.txt`. Script and output: `runner/run-48725223889.txt`.
Ratios: `runner/summary.json`, from `python3 -I analyse.py .` in `runner/`.

Ratios are statistics off over on, medians over 10 runs, given as all
(rounds where statistics off ran first / rounds where it ran second, 5
each).

## Against the prediction

| measure                                                   | predicted          | measured                | verdict                                                             |
| --------------------------------------------------------- | ------------------ | ----------------------- | ------------------------------------------------------------------- |
| throughput, F                                             | 1.3x to 3.0x       | 2.13 (2.13 / 2.12)      | held                                                                |
| throughput, A                                             | 1.5x to 4.0x       | 1.79 (1.80 / 1.77)      | held                                                                |
| read p99, F                                               | 0.3x to 1.0x       | 0.28 (0.28 / 0.28)      | missed, just below: statistics cost more on F's tail than predicted |
| read p99, A                                               | 0.3x to 1.0x       | 0.30 (0.30 / 0.31)      | held                                                                |
| `Stalling` plus `Stopping` lines a run, F, off against on | within 2x, medians | 0 and 0, in all 40 runs | held, but untested: no run stalled                                  |

**By the rule fixed before the run: F's ratio is above 1.0 in both orders,
so the reversal measured on the laptop did not show on a Linux runner with
the same parameters.** It is the laptop's, and it is still not explained.

## What it says

On this runner RocksDB without statistics ran F 2.13x as fast as with
them (108,063 against 50,683 operations a second, medians) and A 1.79x
(115,673 against 64,749), in both orders, with the fastest run in a cell
at most 1.03x the slowest. Its read p99 without statistics was 31 us on F
and 36 us on A, against 113 and 119 us with them. This is the same
direction and size as the Linux runner at 10,000,000 operations (2.1x on
F, run 48547698810).

No run wrote a `Stalling writes` or `Stopping writes` line to RocksDB's
`LOG`, and in the 20 runs with statistics on, RocksDB's own stall counter
(`rocksdb.stall.micros`) was 0 as well, so the two counts agree where both
exist. Because nothing stalled, this run cannot show that the `LOG` count
would catch a stall; it cannot say whether the laptop's slow F runs were
stalls. The worst single-operation latency here was 5.3 to 20.1 ms with
statistics off and 6.3 to 8.8 ms with them on, against 146 to 393 ms in 3
of the laptop's 6 statistics-off F runs.

## Not measured

Why the laptop's F runs without statistics were slower: a longer laptop
run, or one that keeps the `LOG`, would be the next step there. A runner
where RocksDB stalls, to test the `LOG` count.

## Limits

One runner, 10 rounds, 1,000,000 records and operations, 8 client threads
on 4 vCPUs, RocksDB only. Throughput is compared between the two arms in
the same job only.
