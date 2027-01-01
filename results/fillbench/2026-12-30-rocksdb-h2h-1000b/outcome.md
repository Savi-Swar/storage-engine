# Outcome: the 1000 B fills against RocksDB again, on main 306ff06 (Dec 31)

**On both Xeon models drawn, the 1000 B fills show no difference beyond the
noise, and the noise is wide.** This engine wrote 1000 B records in random
order at 0.81x to 0.94x RocksDB's rate on the Xeon 6975P-C and at 0.94x to
0.96x on the Xeon Platinum 8573C; in key order at 1.03x to 1.28x and 1.05x to
1.06x. With floors of 13.1% to 28.2% those jobs could not have shown a loss of
ten percent. On the two AMD EPYC models drawn, this engine was faster beyond
the noise in every 1000 B cell: 1.13x to 2.93x in random order and 1.60x to
4.19x in key order.

Nine of the eleven predictions held. F3 (Xeon Platinum 8370C) and F5 (EPYC
9V45) are not measured, because no job drew those models. All six jobs were
valid, so there were no replacements. The jobs ran on Dec 31, from 08:56 to
15:11 UTC.

## Per cell

| slot | job | CPU | cell | this engine / RocksDB | verdict by the job's floor (first pushed) | verdict by the 1000 B floor (addendum) | the README says | 100 B anchor |
|---|---|---|---|---|---|---|---|---|
| 1 | 52935276092 | INTEL(R) XEON(R) PLATINUM 8573C | S2 | 1.05 to 1.06 | no difference beyond the noise (floor 13.1%) | no difference beyond the noise (floor 13.1%) | no difference beyond the noise (floor 13.1%) | held |
| 1 | 52935276092 | INTEL(R) XEON(R) PLATINUM 8573C | R2 | 0.94 to 0.96 | no difference beyond the noise (floor 13.1%) | no difference beyond the noise (floor 13.1%) | no difference beyond the noise (floor 13.1%) | held |
| 1 | 52935276092 | INTEL(R) XEON(R) PLATINUM 8573C | S1 | 2.35 to 2.35 | this engine faster (floor 13.1%) | 100 B: the job's floor only | not published | held |
| 1 | 52935276092 | INTEL(R) XEON(R) PLATINUM 8573C | R1 | 1.93 to 1.94 | this engine faster (floor 13.1%) | 100 B: the job's floor only | not published | held |
| 2 | 52943719526 | AMD EPYC 9V74 80-Core Processor | S2 | 1.60 to 1.60 | this engine faster (floor 10.5%) | this engine faster (floor 10.5%) | this engine faster (floor 10.5%) | held |
| 2 | 52943719526 | AMD EPYC 9V74 80-Core Processor | R2 | 1.17 to 1.21 | this engine faster (floor 10.5%) | this engine faster (floor 10.5%) | this engine faster (floor 10.5%) | held |
| 2 | 52943719526 | AMD EPYC 9V74 80-Core Processor | S1 | 4.40 to 4.54 | this engine faster (floor 10.5%) | 100 B: the job's floor only | not published | held |
| 2 | 52943719526 | AMD EPYC 9V74 80-Core Processor | R1 | 3.67 to 3.81 | this engine faster (floor 10.5%) | 100 B: the job's floor only | not published | held |
| 3 | 52976923278 | Intel(R) Xeon(R) 6975P-C | S2 | 1.03 to 1.11 | no difference beyond the noise (floor 22.0%) | no difference beyond the noise (floor 22.0%) | no difference beyond the noise (floor 22.0%) | held |
| 3 | 52976923278 | Intel(R) Xeon(R) 6975P-C | R2 | 0.88 to 0.89 | no difference beyond the noise (floor 22.0%) | no difference beyond the noise (floor 22.0%) | no difference beyond the noise (floor 22.0%) | held |
| 3 | 52976923278 | Intel(R) Xeon(R) 6975P-C | S1 | 2.18 to 2.23 | this engine faster (floor 22.0%) | 100 B: the job's floor only | not published | held |
| 3 | 52976923278 | Intel(R) Xeon(R) 6975P-C | R1 | 1.91 to 1.94 | this engine faster (floor 22.0%) | 100 B: the job's floor only | not published | held |
| 4 | 52979135706 | Intel(R) Xeon(R) 6975P-C | S2 | 1.11 to 1.28 | no difference beyond the noise (floor 28.2%) | no difference beyond the noise (floor 28.2%) | no difference beyond the noise (floor 28.2%) | held |
| 4 | 52979135706 | Intel(R) Xeon(R) 6975P-C | R2 | 0.81 to 0.94 | no difference beyond the noise (floor 28.2%) | no difference beyond the noise (floor 28.2%) | no difference beyond the noise (floor 28.2%) | held |
| 4 | 52979135706 | Intel(R) Xeon(R) 6975P-C | S1 | 2.15 to 2.20 | this engine faster (floor 28.2%) | 100 B: the job's floor only | not published | held |
| 4 | 52979135706 | Intel(R) Xeon(R) 6975P-C | R1 | 1.96 to 1.97 | this engine faster (floor 28.2%) | 100 B: the job's floor only | not published | held |
| 5 | 52981396158 | AMD EPYC 7763 64-Core Processor | S2 | 3.88 to 4.19 | this engine faster (floor 13.4%) | this engine faster (floor 13.4%) | this engine faster (floor 13.4%) | held |
| 5 | 52981396158 | AMD EPYC 7763 64-Core Processor | R2 | 2.82 to 2.93 | this engine faster (floor 13.4%) | this engine faster (floor 13.4%) | this engine faster (floor 13.4%) | held |
| 5 | 52981396158 | AMD EPYC 7763 64-Core Processor | S1 | 5.95 to 6.11 | this engine faster (floor 13.4%) | 100 B: the job's floor only | not published | held |
| 5 | 52981396158 | AMD EPYC 7763 64-Core Processor | R1 | 4.84 to 4.89 | this engine faster (floor 13.4%) | 100 B: the job's floor only | not published | held |
| 6 | 52985096349 | AMD EPYC 9V74 80-Core Processor | S2 | 1.62 to 1.69 | this engine faster (floor 9.4%) | this engine faster (floor 9.4%) | this engine faster (floor 9.4%) | held |
| 6 | 52985096349 | AMD EPYC 9V74 80-Core Processor | R2 | 1.13 to 1.23 | this engine faster (floor 9.4%) | this engine faster (floor 9.4%) | this engine faster (floor 9.4%) | held |
| 6 | 52985096349 | AMD EPYC 9V74 80-Core Processor | S1 | 4.58 to 4.78 | this engine faster (floor 9.4%) | 100 B: the job's floor only | not published | held |
| 6 | 52985096349 | AMD EPYC 9V74 80-Core Processor | R1 | 3.89 to 3.90 | this engine faster (floor 9.4%) | 100 B: the job's floor only | not published | held |

Ratios are this engine's rate over RocksDB's, the median of each run order,
each end rounded down. S2 and R2 are fillseq and fillrandom at 1000 B, S1 and
R1 the same at 100 B. In all six jobs a 1000 B cell set the job's floor, so
the two verdict columns agree everywhere.

**A held 100 B anchor proves nothing about the 1000 B cells.** It says the
job's 100 B cells looked like Dec 30's on that CPU model, and no more. The
100 B figures here are not a new published result; the README keeps Dec 30's.
The lowest single pairs of these anchor cells were 2.14x (fillseq) and 1.87x
(fillrandom).

## Predictions

| | first pushed | addendum | the README prints |
|---|---|---|---|
| F1 | held | held | held |
| F2 | held | held | held |
| F3 | not measured | not measured | not measured |
| F4 | held | held | held |
| F5 | not measured | not measured | not measured |
| F6 | held | held | held |
| F7 | held | held | held |
| F8 | held | held | held |
| F9 | held | held | held |
| F10 | held | held | held |
| F11 | held | held | held |

- **F1, F2:** no 1000 B cell on either Xeon was called "this engine faster",
  under the job's floor or the 1000 B floor.
- **F7, F8:** neither engine's 1000 B rate moved from Dec 16 by more than the
  noise. This engine's moved by +0.3% to +13.6% and RocksDB's by -5.7% to
  +0.4%, against margins of 19.9% and 28.4%. At those margins, no gain
  like the 100 B one (1.49 times, fillrandom on the Xeon 6975P-C) shows at
  1000 B; a smaller one is not ruled out.
- **F10:** write amplification was 0.91x to 1.13x RocksDB's at 1000 B, and
  1.12x to 1.56x at 100 B, where Dec 30's highest was 1.54x.

## Limits

- One runner for each of the EPYC 7763 and the Xeon Platinum 8573C, two for
  each of the others. A figure for a CPU model is a figure for those runners.
- Both engines ran without fsync, with the write-ahead log on.
- This engine's build held tables open after compaction had deleted them (the
  README's Limits), which PR 214 fixed later. Its speed after the fix was
  compared with its speed before it, not with RocksDB's.
