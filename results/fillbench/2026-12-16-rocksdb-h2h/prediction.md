# This engine against RocksDB on main, in the README's configuration (prediction, Dec 16)

Written and pushed before any job is dispatched.

## Why

The README's write-throughput row says this engine writes at 0.59x to
0.69x RocksDB's rate. That figure is from Dec 7, on the M4 laptop, with
RocksDB's statistics on, from before PR 57 (trivial move), the inline-key
memtable node (Dec 15) and the spin handoff (Dec 16, PR 137). It is the
most visible number in the README and nothing since has measured it
again. This run measures it on main, against RocksDB, on Linux runners.

## What runs

- Code: this branch's head, which is main c7fab2f plus this directory,
  `scripts/h2h_table.py` and its test. Both engines come from the same
  harness binary (`--features rocksdb-bench`). RocksDB runs with its
  statistics off (`--rocksdb-stats off`), as every RocksDB comparison
  since Dec 10 has; with them on it was 2.2x to 3.6x slower on a runner.
- Cells, in the README's configuration (8 client threads, seed 1):
  - S1 fillseq and R1 fillrandom, 8,000,000 records of 100 B;
  - S2 fillseq and R2 fillrandom, 1,000,000 records of 1000 B;
  - A and B: YCSB A and B, 1,000,000 records of 1000 B and 1,000,000
    operations, the run phase started on an empty L0 for both engines.
- Jobs: three runners each run two jobs, six jobs in all: one job with
  S1 and R1, one with S2, R2, A and B, so each stays near 20 minutes.
  `job.sh` is the job; `CELLS` picks the cells.
- Rounds: 4 per job. Odd rounds run RocksDB first in every cell, even
  rounds this engine, so each run order has 2 rounds. Within a round the
  two engines run back to back in each cell.
- Figures (`scripts/h2h_table.py`): per cell and per run order, the
  median of the paired per-round ratios this engine / RocksDB of
  writes/s (fills) or ops/s (YCSB); the same of write amplification by
  the operating system's per-process count (`/proc/self/io`, the same
  count for both engines) on the fills, and of read p99 on YCSB.
- Noise floor per job: the widest spread of one engine's rate within one
  run order, over every cell of the job.

## What the earlier runs give

On Dec 14 (`results/fillbench/2026-12-14-gap-split/`; 4,000,000 records
of 100 B, statistics off), this engine over RocksDB:

| runner CPU         | fillrandom | fillseq |
| ------------------ | ---------- | ------- |
| Intel Xeon 6975P-C | 0.715      | 1.246   |
| AMD EPYC 9V45      | 1.501      | 1.754   |

The two machines disagreed about RocksDB's fillrandom (312.8k and
143.1k writes/s) while this engine's was nearly the same on both. Since
then two changes merged, each measured against the build before it on
3 runners in both orders with the same 4,000,000 x 100 B fills:

- the inline-key memtable node: fillrandom 1.10x to 1.16x, fillseq 1.09x
  to 1.15x;
- the spin handoff: fillrandom 1.45x to 1.67x, fillseq 1.47x to 1.94x
  (medians per order).

Multiplied out, this engine's fills should be about 1.6x to 1.9x
(fillrandom) and 1.6x to 2.2x (fillseq) what they were on Dec 14. RocksDB
has not changed.

YCSB on a runner with statistics off: on Dec 10 (Xeon 6975P-C) RocksDB
ran A at 0.97x this engine's ops/s, with read p99 14.9 µs against this
engine's 31.9 µs; on Dec 11 (same CPU) this engine ran B at 1.22x
RocksDB's, with read p99 4.78x RocksDB's. The spin handoff then made A
1.12x to 1.29x and B 1.01x to 1.11x as fast, with read p99 at 0.71x to
0.77x (A) and 0.53x to 0.94x (B) of before.

Write amplification on Dec 10 (Xeon 6975P-C, 4M x 100 B, process count):
this engine 1.14x RocksDB's on fillseq and 1.54x on fillrandom.

## Predictions

This engine / RocksDB, medians per run order, read per job (the CPU each
job gets is recorded, and the ranges below have to cover every job and
both orders):

| #   | measure                                            | predicted                                                                       |
| --- | -------------------------------------------------- | ------------------------------------------------------------------------------- |
| P1  | S1 fillseq 100 B, writes/s                         | 1.6x to 4.0x; this engine faster on every job                                   |
| P2  | R1 fillrandom 100 B, writes/s                      | 1.0x to 3.0x; lowest on Intel (about 1.1x to 1.4x), about 2.4x on AMD EPYC 9V45 |
| P3  | S2 fillseq 1000 B, writes/s                        | 1.2x to 3.0x                                                                    |
| P4  | R2 fillrandom 1000 B, writes/s                     | 0.8x to 2.2x; the cell most likely to stay below 1 on some runner               |
| P5  | at 1000 B against 100 B, the same job's fill ratio | lower at 1000 B, in both fillseq and fillrandom                                 |
| P6  | YCSB A, ops/s                                      | 1.1x to 2.4x                                                                    |
| P7  | YCSB B, ops/s                                      | 0.9x to 1.6x                                                                    |
| P8  | read p99, YCSB A and B                             | above 1 on every job and order (RocksDB's tail lower): 1.3x to 10x              |
| P9  | write amplification, fills                         | 1.0x to 1.7x; above 1 on fillrandom                                             |
| P10 | noise floor                                        | under 10% on every job                                                          |

My honest guess at the headline: the README's write row flips. At 100 B
this engine writes about 2x to 3x RocksDB's rate on fillseq and about
1.3x (Intel) to 2.5x (AMD) on fillrandom. At 1000 B the gap is smaller,
and fillrandom could stay a loss on an Intel runner. The guesses for
1000 B are the weakest: no runner has measured this engine at 1000 B
against RocksDB, and the spin gains were measured at 100 B only, where
the fixed cost per write is a larger share.

## Verdicts and what goes into the README

Per job and cell: "this engine faster" when both run orders' median
ratios are above 1 by more than the job's noise floor; "RocksDB faster"
when both are below 1 by more than the floor; otherwise "no difference
beyond the noise". A claim needs every job that ran the cell to agree;
if they disagree, the README gives each CPU's figure and says they
disagree.

Line 12 of the README (write throughput against RocksDB) is replaced by
these runner figures whatever direction they move: per cell, the range
over the jobs of the median per order, the CPUs, and the verdicts. The
Dec 7 laptop figure (0.59x to 0.69x, statistics on, before PR 57) stays
as a dated line under it.

A prediction that misses is reported as a miss, not re-run.

## Limits, known before the run

- Runners, not the laptop: 4 vCPUs (2 cores, 2 threads each). The
  laptop's 10 cores are not measured here, so the Dec 7 laptop figure
  is not replaced like for like.
- 2 rounds per run order per job.
- Only 8 client threads.
- A runner's CPU model is whatever the job gets; earlier runs showed
  RocksDB's fillrandom 2.2x apart across two models.
