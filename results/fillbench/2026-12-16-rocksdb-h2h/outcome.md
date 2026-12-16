# Outcome: this engine against RocksDB on main (Dec 16)

**Not used: RocksDB's CRC32C ran in software here.** A fairness check
made before publishing found that this run's RocksDB was compiled without
`-msse4.2 -mpclmul`. `librocksdb-sys` passes those only when rustc's
target has them, and rustc's default x86-64 target does not. RocksDB 8.10
chooses its CRC32C at compile time on x86, so this RocksDB computed the CRC32C of every WAL record in software,
while this engine's `crc32fast` used hardware. (Its table blocks use XXH3,
whose vector code was SSE2 in this build rather than AVX2.) A probe built this way on a Xeon 6975P-C reports
`Fast CRC32 supported: Not supported on x86` (../2026-12-16-rocksdb-h2h-hwcrc/runner/49754793270/).
The run was repeated with both arms built for x86-64-v3 with PCLMULQDQ:
[../2026-12-16-rocksdb-h2h-hwcrc/outcome.md](../2026-12-16-rocksdb-h2h-hwcrc/outcome.md).
The README uses that run. This file is kept as written below.

`prediction.md`, `job.sh` and `scripts/h2h_table.py` were pushed at
e302fc4 at 07:29Z. All six jobs ran at e302fc4: four were dispatched
from 07:29:34Z, the last two at 07:35:21Z and 07:45:32Z, when runner
slots freed. e302fc4's code is main c7fab2f's; main has since moved to
e17afaa, which changes only a test in `src/bin/ycsb.rs`.

**Result.** On Linux runners this engine now writes faster than RocksDB
(statistics off) beyond the noise in 10 of the 12 fill results (job by
cell), by an amount that depends on the CPU. The other 2, both 1000 B
cells on one Xeon job, show no difference beyond its noise floor.
Figures are this engine / RocksDB, medians of 2 rounds per run order:

- 100 B values, 8,000,000 records: fillseq 2.143 to 5.295, fillrandom
  1.246 to 3.698. This engine was faster beyond the noise on all three
  jobs.
- 1000 B values, 1,000,000 records: fillseq 1.146 to 1.953, fillrandom
  0.945 to 1.333. This engine was faster on both AMD EPYC 9V74 jobs; on
  the Intel Xeon 6975P-C job neither 1000 B cell differed beyond that
  job's 26.8% noise floor.
- YCSB A ran at 1.375 to 2.301 RocksDB's ops/s and YCSB B at 1.242 to
  1.415, faster beyond the noise on every job except B on the Xeon.

The README's 0.59x to 0.69x (Dec 7, laptop, statistics on, before PR 57) no longer describes main on these runners. The laptop has not been
rerun.

## Jobs

| Offload run | CPU (4 vCPU)       | Cells     | Noise floor | Job exit code |
| ----------- | ------------------ | --------- | ----------- | ------------- |
| 49744197641 | AMD EPYC 7763      | S1 R1     | 4.3%        | 0             |
| 49744235552 | Intel Xeon 6975P-C | S1 R1     | 8.1%        | 0             |
| 49745097471 | Intel Xeon 6975P-C | S1 R1     | 8.5%        | 0             |
| 49744216531 | Intel Xeon 6975P-C | S2 R2 A B | 26.8%       | 0             |
| 49744253992 | AMD EPYC 9V74      | S2 R2 A B | 9.9%        | 0             |
| 49746643869 | AMD EPYC 9V74      | S2 R2 A B | 6.4%        | 0             |

On every job the harness's tests passed (26, RocksDB's side included),
every run exited 0, every fill verified all its rows, and every YCSB
run started its run phase on an empty L0 and did all 1,000,000
operations. Each summary regenerates from the committed rows (a test
checks it).

The Xeon YCSB job's floor comes from its 1000 B fillseq cell: this
engine ran at 241.2k to 315.8k writes/s with RocksDB first and 224.5k to
292.7k with itself first, and RocksDB at 177.3k to 224.8k with RocksDB
first. The other cells on that job spread 7.2% or less.

## Figures

This engine / RocksDB, median of each run order's 2 rounds (RocksDB
first / this engine first).

| Offload run | CPU          | Cell                 | writes/s or ops/s | write amp     | read p99      | Verdict                        |
| ----------- | ------------ | -------------------- | ----------------- | ------------- | ------------- | ------------------------------ |
| 49744197641 | EPYC 7763    | S1 fillseq 100 B     | 5.295 / 5.257     | 1.122 / 1.169 |               | this engine faster             |
| 49744235552 | Xeon 6975P-C | S1 fillseq 100 B     | 2.280 / 2.143     | 1.185 / 1.295 |               | this engine faster             |
| 49745097471 | Xeon 6975P-C | S1 fillseq 100 B     | 2.284 / 2.182     | 1.251 / 1.227 |               | this engine faster             |
| 49744197641 | EPYC 7763    | R1 fillrandom 100 B  | 3.508 / 3.698     | 1.512 / 1.500 |               | this engine faster             |
| 49744235552 | Xeon 6975P-C | R1 fillrandom 100 B  | 1.344 / 1.339     | 1.547 / 1.574 |               | this engine faster             |
| 49745097471 | Xeon 6975P-C | R1 fillrandom 100 B  | 1.295 / 1.246     | 1.565 / 1.515 |               | this engine faster             |
| 49744216531 | Xeon 6975P-C | S2 fillseq 1000 B    | 1.383 / 1.146     | 1.074 / 1.075 |               | no difference beyond the noise |
| 49744253992 | EPYC 9V74    | S2 fillseq 1000 B    | 1.953 / 1.780     | 1.014 / 1.015 |               | this engine faster             |
| 49746643869 | EPYC 9V74    | S2 fillseq 1000 B    | 1.845 / 1.850     | 1.014 / 1.015 |               | this engine faster             |
| 49744216531 | Xeon 6975P-C | R2 fillrandom 1000 B | 0.945 / 1.002     | 1.071 / 1.074 |               | no difference beyond the noise |
| 49744253992 | EPYC 9V74    | R2 fillrandom 1000 B | 1.311 / 1.312     | 1.023 / 1.111 |               | this engine faster             |
| 49746643869 | EPYC 9V74    | R2 fillrandom 1000 B | 1.333 / 1.320     | 1.118 / 1.100 |               | this engine faster             |
| 49744216531 | Xeon 6975P-C | A YCSB A             | 1.375 / 1.383     |               | 1.233 / 1.336 | this engine faster             |
| 49744253992 | EPYC 9V74    | A YCSB A             | 2.105 / 2.188     |               | 0.624 / 0.596 | this engine faster             |
| 49746643869 | EPYC 9V74    | A YCSB A             | 2.301 / 2.292     |               | 0.607 / 0.585 | this engine faster             |
| 49744216531 | Xeon 6975P-C | B YCSB B             | 1.327 / 1.242     |               | 3.339 / 3.942 | no difference beyond the noise |
| 49744253992 | EPYC 9V74    | B YCSB B             | 1.415 / 1.402     |               | 1.098 / 1.034 | this engine faster             |
| 49746643869 | EPYC 9V74    | B YCSB B             | 1.391 / 1.374     |               | 1.066 / 1.098 | this engine faster             |

Write amplification is the operating system's per-process count
(`/proc/self/io`) for both engines. Read p99 is each engine's own, from
the run phase.

## What was measured

**The ratio is mostly a statement about the CPU.** RocksDB's 100 B
fillseq ran at 105.5k to 105.9k writes/s on the EPYC 7763 and 357.5k
to 375.7k on the Xeon 6975P-C, 3.6x apart; this engine's at 554.5k to
560.5k and 805.0k to 819.5k, 1.5x apart. So the EPYC 7763's 5.3x is
mostly RocksDB running slowly there. Why RocksDB is that much slower on
that CPU was not measured.

**At 1000 B the gap is smaller.** On the one CPU model that ran both
value sizes, the Xeon 6975P-C (on different jobs), fillseq fell from
2.143 to 2.284 at 100 B to 1.146 to 1.383 at 1000 B, and fillrandom from
1.246 to 1.344 to 0.945 to 1.002. A likely reason, not measured: at
1000 B a write's fixed cost, where the group-commit handoff gains were,
is a smaller share of its time.

**Write amplification** was higher for this engine in every cell, 1.014
to 1.574 times RocksDB's, most on 100 B fillrandom (1.500 to 1.574).

**Read tails split by CPU.** On the Xeon, this engine's read p99 was
1.233 to 1.336 RocksDB's on YCSB A and 3.339 to 3.942 on B (single
runs: 30.0 to 39.9 µs against 9.4 to 10.2 µs on B). On both EPYC 9V74
jobs it was lower on A (0.585 to 0.624; single runs 15.4 to 16.8 µs
against 25.4 to 28.0 µs) and within 10% on B (1.034 to 1.098). The
Xeon's long B tail is consistent with the Dec 11 profile on that CPU,
which put it on the caches' shard locks; this run did not profile.

## Predictions, scored

| #   | Prediction                                       | Range      | Measured       | Held                                                                                                                    |
| --- | ------------------------------------------------ | ---------- | -------------- | ----------------------------------------------------------------------------------------------------------------------- |
| P1  | S1 fillseq 100 B                                 | 1.6 to 4.0 | 2.143 to 5.295 | no: the EPYC 7763 job was above it (5.257, 5.295)                                                                       |
| P2  | R1 fillrandom 100 B                              | 1.0 to 3.0 | 1.246 to 3.698 | no: the EPYC 7763 job was above it; the Xeon jobs were inside the guessed 1.1 to 1.4                                    |
| P3  | S2 fillseq 1000 B                                | 1.2 to 3.0 | 1.146 to 1.953 | no: the Xeon job's this-engine-first order was below it (1.146)                                                         |
| P4  | R2 fillrandom 1000 B                             | 0.8 to 2.2 | 0.945 to 1.333 | yes; it was the cell that came closest to a loss, on the Xeon                                                           |
| P5  | lower at 1000 B than at 100 B, same job          |            |                | not scorable as written: no job ran both value sizes. On the Xeon 6975P-C, across jobs, both fills were lower at 1000 B |
| P6  | YCSB A ops/s                                     | 1.1 to 2.4 | 1.375 to 2.301 | yes                                                                                                                     |
| P7  | YCSB B ops/s                                     | 0.9 to 1.6 | 1.242 to 1.415 | yes                                                                                                                     |
| P8  | read p99, A and B: above 1 everywhere, 1.3 to 10 | 1.3 to 10  | 0.585 to 3.942 | no: on both EPYC 9V74 jobs this engine's A tail was lower (0.585 to 0.624), and on the Xeon A was 1.233 to 1.336        |
| P9  | write amp, fills                                 | 1.0 to 1.7 | 1.014 to 1.574 | yes; above 1 on fillrandom                                                                                              |
| P10 | noise floor under 10%                            |            | 4.3 to 26.8%   | no: the Xeon YCSB job's was 26.8%                                                                                       |

The prediction's design had a flaw: P5 compares value sizes within a
job, but the jobs were split by value size. The headline guess (100 B
fillseq about 2x to 3x, fillrandom about 1.3x on Intel to 2.5x on AMD)
held on the Xeon and underestimated the AMD EPYC 7763, whose RocksDB is
slow; no EPYC 9V45 job ran.

## Limits

- Runners with 4 vCPUs, not the laptop's 10 cores; the Dec 7 laptop
  measurement is not repeated like for like.
- 2 rounds per run order per job; the Xeon YCSB job's floor is wide.
- Three CPU models, and each cell ran on only two of them: the 100 B
  fills on EPYC 7763 and Xeon, the 1000 B fills and YCSB on Xeon and
  EPYC 9V74.
- 8 client threads only. RocksDB's statistics off, as in every RocksDB
  comparison since Dec 10.
- CPU time per write was not recorded for RocksDB here, so this run
  says nothing about efficiency, only rate.
