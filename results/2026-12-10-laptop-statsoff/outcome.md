# YCSB A to F on the laptop with RocksDB's statistics on and off (outcome)

The prediction (`prediction.md`) was committed at 988083b, 17:13Z on Dec 10;
the run went from 02:26Z to 02:42Z on Dec 11 UTC, on the binary built from
that commit. Apple M4 (10 cores), macOS 27.2.1, on AC power for all 108
runs, under one HARD bench lock. The quiet gate was met at the start
(`cpubusy` 1.4). Rows: `laptop/ycsb.jsonl` (108: 6 workloads, 3 arms, 6
rounds; the round is the row's `seed`). Power source and `cpubusy` before
every run: `laptop/env.log`. Driver: `laptop/laptop_statsoff.sh`. Ratios:
`laptop/summary.json`, from `python3 -I analyse.py .` in `laptop/`.

Every ratio is the median of the numerator arm's runs over the median of the
denominator arm's, given as all 6 rounds (rounds where the numerator ran
first of the pair / rounds where it ran second, 3 each). A difference counts
only when both halves are on the same side of 1.0.

## Against the prediction

| measure                                                                 | predicted      | measured                                                                                     | verdict                                           |
| ----------------------------------------------------------------------- | -------------- | -------------------------------------------------------------------------------------------- | ------------------------------------------------- |
| RocksDB statistics off over on, throughput, A                           | 1.3x to 3.0x   | 1.22 (1.17 / 1.26)                                                                           | missed: a smaller cost                            |
| the same, F                                                             | 1.3x to 3.0x   | 0.74 (0.84 / 0.81)                                                                           | missed: statistics off was slower, in both orders |
| the same, B, C, D                                                       | 1.05x to 1.8x  | B 1.12, C 1.18, D 1.10, each above 1.0 in both orders                                        | held                                              |
| the same, E                                                             | 1.0x to 1.5x   | 1.08 (1.01 / 1.08)                                                                           | held                                              |
| RocksDB statistics off over on, read p99, A to D                        | 0.5x to 1.0x   | 0.84 to 0.89, below 1.0 in both orders                                                       | held                                              |
| the same, F                                                             | 0.5x to 1.0x   | 1.33 (1.03 / 1.03)                                                                           | missed                                            |
| this engine over RocksDB with statistics off, throughput, A             | 0.35x to 0.85x | 0.78 (0.78 / 0.94)                                                                           | held on the 6-round median; one order outside     |
| the same, F                                                             | 0.35x to 0.85x | 1.08 (1.22 / 0.69)                                                                           | no measured difference: the orders disagree       |
| the same, B to D                                                        | 0.5x to 1.05x  | B 0.85, C 0.65, D 0.86, each below 1.0 in both orders                                        | held                                              |
| the same, E                                                             | 0.5x to 1.05x  | 1.07 (1.07 / 1.06)                                                                           | missed: 1.07, above the 1.05 top, but within the noise |
| this engine over RocksDB with statistics on, throughput, every workload | 0.75x to 1.3x  | A 0.95, B 0.95, C 0.77, D 0.95, F 0.80, each below 1.0 in both orders; E 1.16, above in both | held                                              |

## What it says

On this laptop RocksDB's statistics cost much less than on the Linux runners:
statistics off ran 1.10x to 1.22x faster on A to D (D at the noise line), against 3.6x on A on one runner
(run 48518439895); on E it was 1.08x, within the noise. Without them RocksDB's read p99 on A to D is 11% to 16%
lower. With statistics off, this engine's throughput is 0.65x (C) to 0.86x
(D) RocksDB's on A to D; on E (scans) there is no difference beyond the
noise (1.07x), and on F the two orders disagree. With statistics on, as on Dec 3, it is 0.77x on C and 0.80x on F and
1.16x on E; A, B and D (0.95x) are within the noise. That is consistent
with the Dec 3 pass's "within 1.28x".
Read p99 against RocksDB with statistics off: 1.11x to 1.47x on A to D
(this engine 10 to 20 us, RocksDB 9 to 15 us), and no measured difference
on F.

F is the anomaly. RocksDB with statistics off ran slower than with them on
in both orders (0.74x), opposite to A to E and to the Linux runner (2.1x
faster without them at 10,000,000 operations, run 48547698810). Its
statistics-off runs had worst-case latencies of 146 to 393 ms in 3 of 6
rounds, against 114 and 231 ms in 2 of 6 with statistics on. RocksDB's stall
counter is a statistic, so the statistics-off rows cannot say whether those
were write stalls. Not explained; the F rows are reported as measured.

## Noise

These are short runs (1,000,000 operations, 0.36 to 6.8 seconds each), and
the machine drifted over the 16 minutes: on A and F every arm's median over
rounds 4 to 6 was 17% to 36% below its median over rounds 1 to 3 (except
RocksDB statistics off on F, which rose 12%). Within a cell the fastest run
was 1.07x to 1.89x the slowest. The order split puts early and late rounds
in both halves, but a 6-round median here moves by more than the smallest
ratios above; treat differences under about 10% as within the noise even
where both orders agree. 17 of 108 runs started with `cpubusy` above 1.5
(1.6 to 3.9), most likely the previous run's process still exiting; they are
logged in `env.log` and kept.

## Bench protocol record

`bg_work`: false; the HARD lock was held for the whole timed set
(02:26:24Z to 02:42:18Z). Gate figures from `laptop/env.log`: `cpubusy` 1.4
at the gate; memory_pressure free 67% before and 54% after; swap used 5,520
MB before and 5,448 MB after (no growth); no foreign process over 50% CPU.
One foreign process over 1 GB resident: another agent session's process, 1.35 GB
at 1.8% CPU. `pmset` sleep events were not recorded.

## Not measured

Write and space amplification (macOS's per-process count lags the run; the
Linux runs give RocksDB's bytes with statistics off). The write-throughput
benchmark (`fillseq`, `fillrandom`), whose RocksDB side ran with statistics
on. Longer runs, which would show whether F's statistics-off slowdown and
this engine's F ratio settle.

## Limits

One laptop, one session, 6 rounds, 1,000,000 records and operations, 8
client threads, `sync=false`. Throughput is compared between arms in the
same session only. The `env.log` snapshot's header lines failed to print
(`print: bad option`); the process lists under them were recorded.
