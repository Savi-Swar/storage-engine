# Outcome: YCSB A to F against RocksDB, three jobs per workload, on main 306ff06 (Dec 31 to Jan 1)

**At 4 client threads RocksDB stayed within 1.5x in every job, and it was
faster beyond the noise in two: YCSB C and B on the Xeon 6975P-C,** where this
engine ran at 0.86x to 0.90x and 0.94x to 0.95x RocksDB's ops/s. The lowest
ratio of the run is 0.85x, on A on an AMD EPYC 9V45, inside that job's 26.1%
floor. The highest is 1.46x, also on A, on an AMD EPYC 7763. This engine was
faster beyond the noise in 7 of the 18 jobs, 6 of them on the EPYC 7763 and
9V74, and there was no difference beyond the noise in the other 9.

So the result depends on the CPU GitHub assigns:

- **Xeons:** RocksDB was faster on B and C on the 6975P-C. The other three jobs
  show no difference beyond the noise (floors 4.2% to 6.8%).
- **EPYC 9V45:** this engine was faster in one E job. The other five show no
  difference beyond the noise (floors 10.9% to 26.1%), though both A jobs had
  this engine behind in both run orders, at 0.85x to 0.91x.
- **EPYC 7763 and 9V74:** this engine was faster in six of seven jobs. The
  seventh is F, with a floor of 97.7%.

For A the scorer separates the models. B, C, D and F each drew three different
models, so a difference there cannot be put down to the model: on B, C and D
the jobs differ beyond the noise, and on F there is no difference between
models beyond the noise, at a margin of 97.7%.

Six of the seven predictions held. Z3 missed because A and B on the EPYC 7763
came out above their bands. All 18 jobs were valid and every 4-thread cell was
scored, so there were no replacements. The jobs ran from Dec 31, 15:16 UTC to
Jan 1, 03:17 UTC.

## Per workload, 4 client threads

| workload | valid scored jobs | W4 range (spread) | models | margin | unscored W4 cells |
|---|---|---|---|---|---|
| A | 3 | 0.85 to 1.47 | models differ beyond the noise | up to 26.1% | none |
| B | 3 | 0.94 to 1.36 | jobs differ beyond the noise; the model is not separated from the runner | up to 8.2% | none |
| C | 3 | 0.86 to 1.36 | jobs differ beyond the noise; the model is not separated from the runner | up to 8.4% | none |
| D | 3 | 0.94 to 1.18 | jobs differ beyond the noise; the model is not separated from the runner | up to 19.4% | none |
| E | 3 | 1.09 to 1.25 | no difference between models beyond the noise | up to 12.6% | none |
| F | 3 | 0.87 to 1.09 | no difference between models beyond the noise | up to 97.7% | none |

The range covers both run orders of the three jobs, rounded outward. Dec 30's
single job per workload (`../2026-12-30-ycsb-h2h-main/`) is not in it; that
run gave 0.83x to 1.34x.

**F's range says little.** In its EPYC 9V74 job RocksDB's rate varied by
97.7% within one run order: it ran between 79 and 324 thousand ops/s over the
six rounds, and this engine between 203 and 270. Single pairs there ran from 0.67x to
2.65x. The job is valid by the rules written beforehand, so it is in.

## Per job

| workload | job | CPU | W4 ops/s ratio | W4 verdict (floor) | W4 p99 ratios | W8 ops/s ratio | W8 verdict | W8 p99 ratios |
|---|---|---|---|---|---|---|---|---|
| A | 52988858930 | EPYC 9V45 | 0.85x to 0.91x | no difference beyond the noise (26.1%) | read 1.05x to 1.06x; update 0.98x to 1.05x | 1.63x to 1.76x | this engine faster | read 0.83x to 0.87x; update 0.75x to 0.77x |
| A | 53019105219 | EPYC 9V45 | 0.86x to 0.88x | no difference beyond the noise (19.0%) | read 1.11x to 1.13x; update 1.02x to 1.03x | 1.66x to 1.71x | this engine faster | read 0.87x; update 0.76x to 0.79x |
| A | 53057823487 | EPYC 7763 | 1.40x to 1.46x | this engine faster (6.4%) | read 1.15x to 1.47x; update 0.89x to 0.90x | 3.37x to 3.40x | this engine faster | read 0.66x to 0.71x; update 0.94x to 0.95x |
| B | 52994840785 | EPYC 9V74 | 1.12x to 1.13x | this engine faster (7.2%) | read 0.95x to 0.98x | 1.38x to 1.40x | this engine faster | read 1.13x to 1.21x |
| B | 53024708773 | Xeon 6975P-C | 0.94x to 0.95x | RocksDB faster (2.8%) | read 1.28x to 1.29x | 1.23x | this engine faster | read 13.80x to 13.94x |
| B | 53063047588 | EPYC 7763 | 1.34x to 1.35x | this engine faster (8.2%) | read 0.85x to 0.86x | 1.81x to 1.84x | this engine faster | read 0.86x |
| C | 53000136743 | Xeon 6975P-C | 0.86x to 0.90x | RocksDB faster (3.9%) | read 1.08x to 1.14x | 0.83x to 0.84x | no difference beyond the noise | read 15.48x to 16.03x |
| C | 53037745673 | Xeon Platinum 8573C | 1.00x | no difference beyond the noise (4.9%) | read 0.85x to 0.86x | 0.98x to 1.01x | no difference beyond the noise | read 11.78x to 13.01x |
| C | 53067157878 | EPYC 7763 | 1.34x to 1.35x | this engine faster (8.4%) | read 0.83x | 1.33x to 1.34x | this engine faster | read 1.82x to 1.87x |
| D | 53003855916 | Xeon 6975P-C | 0.94x | no difference beyond the noise (6.8%) | read 1.24x | 1.26x to 1.28x | this engine faster | read 6.37x to 6.79x |
| D | 53042309558 | EPYC 9V45 | 0.98x to 1.08x | no difference beyond the noise (19.4%) | read 1.09x to 1.10x | 1.21x to 1.24x | this engine faster | read 1.06x to 1.18x |
| D | 53070637102 | EPYC 9V74 | 1.16x to 1.17x | this engine faster (5.2%) | read 1.01x | 1.44x to 1.49x | this engine faster | read 1.03x to 1.05x |
| E | 53008310242 | EPYC 9V45 | 1.13x to 1.18x | this engine faster (6.9%) | insert 0.85x; scan 0.96x to 0.98x | 1.19x to 1.20x | this engine faster | insert 0.07x; scan 0.26x to 0.27x |
| E | 53045995905 | EPYC 9V74 | 1.21x to 1.24x | this engine faster (7.2%) | insert 0.73x to 0.76x; scan 0.87x to 0.88x | 1.23x to 1.26x | this engine faster | insert 0.01x; scan 0.22x |
| E | 53074002009 | EPYC 9V45 | 1.09x to 1.17x | no difference beyond the noise (12.6%) | insert 0.87x to 0.91x; scan 0.96x to 1.03x | 1.19x to 1.22x | this engine faster | insert 0.07x; scan 0.26x to 0.28x |
| F | 53012625745 | EPYC 9V45 | 0.97x to 0.99x | no difference beyond the noise (10.9%) | read 1.10x to 1.17x; rmw 1.27x to 1.32x | 1.84x to 1.86x | this engine faster | read 0.96x to 0.99x; rmw 0.56x to 0.57x |
| F | 53050842829 | EPYC 9V74 | 0.87x to 1.08x | no difference beyond the noise (97.7%) | read 1.01x to 1.03x; rmw 0.82x to 0.86x | 1.25x to 1.56x | no difference beyond the noise | read 0.82x to 0.83x; rmw 0.97x to 1.31x |
| F | 53077814162 | Xeon 6975P-C | 1.00x | no difference beyond the noise (4.2%) | read 1.34x to 1.35x; rmw 0.96x to 1.00x | 1.32x | this engine faster | read 4.35x to 4.59x; rmw 2.63x to 2.72x |

W4 is 4 client threads, the runners' vCPU count, and W8 is 8. Ratios are this
engine's over RocksDB's, the median of each run order, rounded down for ops/s
and up for p99s, where lower is better.

**At 8 threads the read tails on the Xeons are this engine's worst figure:** on
the Xeon 6975P-C its read p99 was up to 16.03x RocksDB's on C, 13.94x on B,
6.79x on D and 4.59x on F, and on the Xeon Platinum 8573C up to 13.01x on C.
At 4 threads the highest of those is 1.35x. The 8-thread cells carry no
prediction.

## Predictions

| | prediction | measured | result |
|---|---|---|---|
| Z1 | every W4 ratio at least 0.667 (RocksDB within 1.5x) | lowest 0.85x | held |
| Z2 | lowest W4 ratio at least 0.75 | 0.85x (A on an EPYC 9V45) | held |
| Z3 | every W4 ratio inside its workload's band | A reached 1.46x, over its 1.40, and B 1.35x, over its 1.25, both on the EPYC 7763; C, D, E and F inside | **missed** |
| Z4 | Dec 30's ratio reproduces on its CPU model | 5 of 5 jobs | held |
| Z5 | two runners of one model agree | A and E, each with two EPYC 9V45 jobs | held |
| Z6 | B, C, D W4 read p99 ratio at most 1.60 | highest 1.29x (B on the Xeon 6975P-C) | held |
| Z7 | same build, options and commit in every job | 18 of 18 jobs | held |

## Limits

- Three runners per workload. A figure for a CPU model is a figure for the one
  or two runners drawn.
- Data sets that fit in memory, no fsync on either engine.
- This engine's build held tables open after compaction had deleted them (the
  README's Limits), which PR 214 fixed later.
