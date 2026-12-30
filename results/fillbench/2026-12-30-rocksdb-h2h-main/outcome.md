# Outcome: the 100 B fills against RocksDB again, on main c199890 (Dec 30)

**All eight predictions held.** On every CPU model drawn, this engine wrote
100 B records faster than RocksDB beyond the noise, in both cells and both
run orders. Against Dec 16, on the two CPU models both runs drew, random
writes went up on both; sequential writes stayed level on the Xeon 6975P-C
(this engine's own fillseq rate 1.03x Dec 16's) and rose on the EPYC 7763
(1.17x):

| CPU | jobs | fillseq | fillrandom | Dec 16 fillseq | Dec 16 fillrandom |
|---|---|---|---|---|---|
| Xeon Platinum 8573C | 1 | 2.28x to 2.48x | 1.74x to 1.84x | not run at 100 B | not run at 100 B |
| Xeon 6975P-C | 1 | 2.21x to 2.29x | 1.93x to 1.97x | 2.10x to 2.19x | 1.30x |
| EPYC 9V45 | 1 | 2.83x to 3.35x | 2.36x to 2.39x | not run at 100 B | not run at 100 B |
| EPYC 9V74 | 1 | 4.52x to 4.53x | 3.66x to 3.86x | not run at 100 B | not run at 100 B |
| EPYC 7763 | 2 | 5.92x to 5.97x | 4.58x to 4.94x | 5.18x to 5.31x | 3.37x to 3.46x |

Ratios are this engine's rate over RocksDB's, the median of each run order,
rounded down; Dec 16's, the "before" of each change, rounded up. On the
EPYC 7763, RocksDB wrote fillseq at no more than 31% of its Xeon 6975P-C
rate, so the ratios there say as much about RocksDB on that CPU as about
this engine.

The README's rule (prediction.md) leads with the CPU model with the smallest
fillrandom ratio: this run that is the Xeon Platinum 8573C, not the Xeon
6975P-C that led on Dec 16.

## What ran

- Main c199890's code: the jobs ran at `ef55d3a`, whose `src/`,
  `Cargo.toml`, `Cargo.lock`, `scripts/h2h_table.py`, Dec 16 `job.sh` and
  Dec 16 first `score.py` equal c199890's (`score.py` checks this with
  `git diff --quiet` and refuses to score otherwise).
- Dec 16's harness, RocksDB build and options, unchanged: every job is
  built `hwcrc` with rustc 1.100.1 and GCC 13.3.0, reports `Supported on
  x86`, and its RocksDB LOG option lines and OPTIONS file equal Dec 16's
  Xeon 6975P-C job's (P8).
- `CELLS='S1 R1'`: fillseq and fillrandom, 8,000,000 records of 100 B, WAL
  on, no fsync, 8 client threads, 2 rounds per run order, on 4-vCPU
  ubuntu-24.04 runners, as on Dec 16.

## Runners and the stopping rule

| batch | dispatched (UTC) | CPU models drawn |
|---|---|---|
| 1 | 02:07, 02:07, 02:20 | EPYC 9V45, EPYC 9V74, EPYC 7763 |
| 2 | 02:44, 02:45, 02:47 | Xeon Platinum 8573C, Xeon 6975P-C, EPYC 7763 |

Batch 1 drew no Xeon 6975P-C, so rule 2 sent a second batch, which did.
The search stopped at 6 jobs. Every job exited 0 with no failed run and is
scored; none was replaced. The third job of batch 1 went out 13 minutes
after the first two, because offload's in-flight cap held it; rule 1 says
the 3 jobs are dispatched at once, and they were dispatched together but
started apart.

Dec 16's 100 B fills drew a Xeon 6975P-C once and an EPYC 7763 twice. This
run drew five models: the same two, plus a Xeon Platinum 8573C, an EPYC
9V45 and an EPYC 9V74.

The two runs' CPU mixes differ, so a comparison across all jobs mixes the
code's change with the runners'. The like-for-like evidence is the same
model in both runs: on the Xeon 6975P-C, fillrandom went from 1.30x to
1.93x to 1.97x RocksDB's (P2) while RocksDB's own rate stayed within the
noise (P5), and on the EPYC 7763 fillrandom went from 3.37x to 3.46x to
4.58x to 4.94x. Both runs had one Xeon 6975P-C job and two EPYC 7763 jobs
at 100 B.

## Predictions

| | prediction | measured | |
|---|---|---|---|
| P1 | Xeon 6975P-C: fillrandom 1.55 to 2.40, fillseq 1.80 to 2.60, faster beyond the noise in both | fillrandom 1.93x to 1.97x, fillseq 2.21x to 2.29x, faster in both | held |
| P2 | Xeon fillrandom above Dec 16's highest (1.297) by more than 1 + m in both orders; fillseq within 1 ± m of Dec 16's median (2.142) | fillrandom 1.48x to 1.51x Dec 16's highest; fillseq 1.032x to 1.069x Dec 16's median; m = 9.31% (Dec 16's Xeon floor) | held |
| P3 | EPYC 7763: fillrandom 4.0 to 6.5, fillseq 5.0 to 7.8 | fillrandom 4.58x to 4.94x, fillseq 5.92x to 5.97x | held |
| P4 | any other model: faster beyond the noise in both cells | 8573C, 9V45 and 9V74: faster in both | held |
| P5 | RocksDB's median per cell within the larger noise floor of Dec 16's, on models in both runs | Xeon 6975P-C: 1.3% and 1.0% lower (floor 9.31%); EPYC 7763: 3.1% and 3.4% higher (floor 7.64%) | held |
| P6 | this engine's fillrandom median at least 1.25 times Dec 16's, on models in both runs | Xeon 6975P-C 1.49x, EPYC 7763 1.44x | held |
| P7 | write amplification 0.9 to 1.7 times RocksDB's in every cell and job | 1.09x to 1.54x | held |
| P8 | same build, compilers, CRC32C and RocksDB options as Dec 16 | all 6 jobs | held |

RocksDB did not move (P5) while this engine's fillrandom rate rose by
about half (P6), so the fillrandom gain is this engine's. Main gained
write-path changes between Dec 16 and Dec 30, among them batched and hinted
memtable inserts (PR 194) and the group-commit leader waiting busy for the
writer lock (PR 201); this run does not separate their shares.

## Per job

| batch | job | CPU | noise floor | fillseq | fillrandom | write amp (fillseq / fillrandom) | verdicts |
|---|---|---|---|---|---|---|---|
| 1 | 52660115941 | EPYC 9V45 | 27.3% | 2.83x to 3.35x | 2.36x to 2.39x | 1.10x to 1.12x / 1.21x to 1.25x | faster in both |
| 1 | 52660136952 | EPYC 9V74 | 7.8% | 4.52x to 4.53x | 3.66x to 3.86x | 1.12x / 1.24x to 1.31x | faster in both |
| 1 | 52662016321 | EPYC 7763 | 4.1% | 5.97x | 4.74x to 4.94x | 1.13x / 1.39x to 1.40x | faster in both |
| 2 | 52665200141 | Xeon Platinum 8573C | 12.6% | 2.28x to 2.48x | 1.74x to 1.84x | 1.13x to 1.19x / 1.24x to 1.27x | faster in both |
| 2 | 52665360127 | Xeon 6975P-C | 6.7% | 2.21x to 2.29x | 1.93x to 1.97x | 1.09x to 1.15x / 1.54x | faster in both |
| 2 | 52665652714 | EPYC 7763 | 1.9% | 5.92x to 5.97x | 4.58x to 4.80x | 1.13x to 1.17x / 1.40x to 1.41x | faster in both |

Noise floor: the widest rate spread of one engine in one run order in that
job, rounded up. Write amplification is this engine's over RocksDB's,
rounded up. `figures.py` prints every figure here from `scored.json` and
says which way each is rounded.

## Limits

- One job per CPU model except the EPYC 7763: the Xeon Platinum 8573C and
  Xeon 6975P-C figures each rest on one runner, 2 rounds per order.
- 4-vCPU hosted runners only; the laptop was not rerun.
- These are the 100 B fill cells only. The 1000 B fills, YCSB and read-tail
  figures in the README's write row are Dec 16's, on that day's code.
- No Dec 16 100 B baseline exists for the 8573C, 9V45 and 9V74, so for those
  models this run says the engine is faster, not whether it moved.

## Files

- `prediction.md`: written, pushed and cleared by Verifier 1 before any
  scored job (pin at `ef55d3a`), with a dated addendum before the pin.
- `dispatched.txt`: every job with its batch, appended as dispatched.
- `runner/<run id>/`: each offload download, copied byte for byte.
- `score.py`, `scored.json`: the scorer and its output, run in a full clone.
- `figures.py`: the figures above.
