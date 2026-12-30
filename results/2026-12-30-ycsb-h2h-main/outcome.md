# Outcome: YCSB A to F against RocksDB again, on main e833031 (Dec 30)

**RocksDB stayed within 1.5x on every workload (Y1), but the lowest ratio
fell from Dec 16 and 17's 0.88x to 0.83x**: YCSB A on an AMD EPYC 9V45, a
CPU model no earlier A job drew, where RocksDB ran at 1.20 times this
engine's ops/s at 4 client threads (not different beyond that job's 17.6%
noise floor). Five of the seven predictions held; Y3 (per-workload bands)
missed on A, below its band, and on C, above it; Y5 (RocksDB unchanged on
a like-for-like pair) missed on B. On the four workloads that drew a model
they had run on before (B, D, E, F), this engine's ratio stayed within the
noise of the earlier job's (Y4).

The model mix is not Dec 16 and 17's. GitHub assigned each job's CPU:
A and B an AMD EPYC 9V45, C an AMD EPYC 7763, D, E and F a Xeon 6975P-C.
On Dec 16 and 17 A ran on two Xeon 6975P-C runners and an EPYC 7763 and C
on a Xeon 6975P-C and a Xeon Platinum 8573C, so A and C have no
like-for-like before, and the spread across A to F mixes the code's
change with the runners'.

## Per job

| Workload | Job | CPU | W4 ops/s ratio | W4 verdict (floor) | W8 ops/s ratio | W8 verdict | W4 p99 ratios |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | 52690836365 | EPYC 9V45 | 0.83x to 0.84x | no difference beyond the noise (17.6%) | 1.71x to 1.76x | this engine faster | read 1.11x to 1.18x (no difference beyond the noise); update 1.00x to 1.03x (no difference beyond the noise) |
| B | 52691045923 | EPYC 9V45 | 1.02x to 1.04x | no difference beyond the noise (14.9%) | 1.26x | this engine faster | read 1.05x to 1.08x (no difference beyond the noise) |
| C | 52691288841 | EPYC 7763 | 1.33x to 1.34x | this engine faster (8.0%) | 1.31x to 1.32x | this engine faster | read 0.83x (this engine's read p99 lower) |
| D | 52691510468 | Xeon 6975P-C | 0.92x to 0.93x | no difference beyond the noise (8.1%) | 1.24x to 1.28x | this engine faster | read 1.22x to 1.31x (this engine's read p99 higher) |
| E | 52694479021 | Xeon 6975P-C | 1.04x to 1.08x | no difference beyond the noise (17.9%) | 1.10x to 1.16x | no difference beyond the noise | insert 0.69x to 0.70x (this engine's insert p99 lower); scan 0.99x to 1.03x (no difference beyond the noise) |
| F | 52695259186 | Xeon 6975P-C | 1.00x to 1.01x | no difference beyond the noise (13.8%) | 1.32x to 1.35x | this engine faster | read 1.37x to 1.43x (no difference beyond the noise); read-modify-write 1.00x to 1.05x (no difference beyond the noise) |

Ratios are this engine's over RocksDB's, the median of each run order (6
rounds, both orders), rounded down for ops/s and up for p99s. A verdict
needs both orders' gap to clear the cell's noise floor for that figure
(the widest spread of one engine within one run order of the cell, as on
Dec 16 and 17); the W4 rate floor is shown rounded down. W4 is
4 client threads, the runners' vCPU count; W8 is 8 threads. Run phases at
4 threads took 25 to 63 s, every cell scored (none under 20 s).

At 8 threads this engine was faster beyond the noise on five workloads
and no different on E; the README quotes the 4-thread cells, threads =
vCPUs.

## Predictions

| | Prediction | Measured | Result |
| --- | --- | --- | --- |
| Y1 | every W4 ratio at least 0.667 (RocksDB within 1.5x) | lowest 0.83x | held |
| Y2 | lowest W4 ratio at least 0.80 | 0.83x (A on the EPYC 9V45) | held |
| Y3 | both orders' W4 ratio inside the workload's band | A 0.83x to 0.84x in 0.85 to 1.50 (out); B 1.02x to 1.04x in 0.75 to 1.25; C 1.33x to 1.34x in 0.75 to 1.10 (out); D 0.92x to 0.93x in 0.75 to 1.30; E 1.04x to 1.08x in 0.95 to 1.45; F 1.00x to 1.01x in 0.85 to 1.50 | **missed** (A below, C above) |
| Y4 | like for like: W4 ratio over the earlier job's median on the model within 1 ± m (B, D), at least 1 − m (E, F) | B 0.97x to 0.99x, m 14.9%; D 1.01x to 1.02x, m 8.1%; E 0.93x to 0.97x, m 17.9%; F 1.06x to 1.07x, m 13.8% | held |
| Y5 | like for like: RocksDB's median W4 ops/s within m of the earlier job's | B +20.0%, m 14.9%; D +0.2%, m 8.1%; E −1.1%, m 17.9%; F −1.5%, m 13.8% | **missed** (B) |
| Y6 | B, C, D W4 read p99 ratio at most 1.50 | B 1.05x to 1.08x; C 0.83x; D 1.22x to 1.31x | held |
| Y7 | same build, options, command and rows commit in every job | 6 of 6 jobs | held |

Y4 and Y5 compare with the one earlier job on the same model: B with Dec
16's `49904278745` (EPYC 9V45), D with Dec 16's `49898126161`, E with Dec
17's `49963597547` and F with Dec 17's `49963623252` (Xeon 6975P-C). On
the B pair this engine's ratio held while RocksDB's own rate rose
20.0%, beyond the
14.9% floor: both engines ran faster
than on Dec 16, so a 9V45 runner did not run at a 9V45 runner's earlier
speed, and the like-for-like comparison is weaker there. D's read p99
was higher than RocksDB's beyond the noise (1.22x to 1.31x),
inside Y6's 1.50 bound.

## What ran

- Main e833031's code: the jobs ran at `af94e37`, whose `src/`,
  `Cargo.toml`, `Cargo.lock`, the three Dec 16 and 17 job scripts and the
  three summary scripts equal e833031's (`score.py` checks this with `git
  diff --quiet` and refuses to score otherwise).
- Dec 16 and 17's harness, RocksDB build and options, unchanged: every job
  is built `hwcrc` with rustc 1.100.1 and GCC 13.3.0, reports `Supported
  on x86`, and its RocksDB LOG option lines and OPTIONS file equal the
  Dec 16 B job's on the Xeon 6975P-C (`49898032217`) (Y7).
- One job per workload, dispatched in order A to F with `score.COMMAND[w]`
  verbatim at `-t 90` on 4-vCPU ubuntu-24.04 runners
  (`dispatched.txt`); each exited 0 with no failed run, so none was
  replaced. A two-round dry run at `af94e37` (offload run 52685743208,
  A, B and C at reduced operation counts, not scored or published) passed
  its gate first.
- Runner folders are committed whole under `runner/<run id>/`, logs
  included; `scored.json` is `score.py`'s output over them, and the
  figures here and in the README come from `figures.py`.

## README

The row 12 sentence on RocksDB's margin at threads = vCPUs now gives this
run's figures, led by its lowest ratio (A on the EPYC 9V45), with each
like-for-like Dec 30 figure beside the earlier job's median. The Dec 16
and 17 sentences stay, now dated with their commits. The laptop figures
(Dec 3 and Dec 10) were not rerun.
