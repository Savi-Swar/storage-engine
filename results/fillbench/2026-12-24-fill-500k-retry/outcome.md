# Outcome: the 500k writes/s row, retried with batched and hinted memtable inserts (Dec 24)

Scored under `prediction.md` and its addendum. C is
4dbb4d6ed9ddad1f98cc5f8250a0b6a9d6896856, B is main
a70ddcdd0a77807340b192a0465fbd395a40b035. `score.py` produced
`scored.json` from the six jobs in `scored/`, run unchanged after they
returned. `python3 -I figures.py` prints every figure below from those
two.

**Result.** The row is not met. C passes both merge rules in every job.

- **The row (primary): not met.** C's fillrandom medians were 416,842 to
  617,800 writes/s. Two of the six jobs were at 500,000 or more (617,800
  on an Intel Xeon 6975P-C and 514,044 on an AMD EPYC 9V45); four were
  under it (416,842 to 483,791, on an Intel Xeon Platinum 8573C, an AMD
  EPYC 7763 and two AMD EPYC 9V74). The row needs all six. The
  definition is unchanged from Dec 22: fillrandom, 8,000,000 records of
  100 B values, WAL on, no fsync, 8 client threads, 4 vCPUs.
- **The merge: rules 1 and 2 hold in all six jobs and both orders.**
  C was faster than B on fillrandom by more than the job's noise floor
  in every cell (1.189 to 1.488 against floors of 2.5% to 11.1%) and
  fillseq stayed inside it (0.985 to 1.104). Gate G2 (Miri) passed
  before the jobs (below). Gate G1 is the PR's CI at the merge head.
- **The secondary claim, in its fixed words:** met on Intel Xeon 6975P-C
  runners (1 of 6 jobs). One job is one runner. It does not make the row
  met.

Main's own medians in the same jobs were 292,872 to 430,550. The Dec 22
attempt and the exploration after it stay as they are
(`../2026-12-22-fill-500k/outcome.md`, `../2026-12-22-fill-500k-2/closure.md`).

## Jobs

| Job | Offload run | CPU (4 vCPU)              | Noise floor | B R median | C R median | Lowest C R run | At 500k | Job exit code |
| --- | ----------- | ------------------------- | ----------- | ---------- | ---------- | -------------- | ------- | ------------- |
| 1   | 51681482627 | Intel Xeon 6975P-C        | 2.5%        | 418,075    | 617,800    | 614,420        | yes     | 0             |
| 2   | 51681535871 | AMD EPYC 7763             | 5.4%        | 316,813    | 418,005    | 401,252        | no      | 0             |
| 3   | 51683129982 | AMD EPYC 9V45             | 9.3%        | 430,550    | 514,044    | 477,037        | yes     | 0             |
| 4   | 51683187475 | AMD EPYC 9V74             | 7.8%        | 389,416    | 483,791    | 457,901        | no      | 0             |
| 5   | 51685502073 | AMD EPYC 9V74             | 11.1%       | 360,242    | 479,816    | 459,252        | no      | 0             |
| 6   | 51686460117 | Intel Xeon Platinum 8573C | 5.0%        | 292,872    | 416,842    | 404,460        | no      | 0             |

Job 3 counts as at 500k by the rule (the median of its 6 runs), and its
slowest run was 477,037.

Every job:

- built B and C at the pinned SHAs (`builds.txt`);
- ran all 28 of its runs: 24 plain, in 6 rounds, and 4 timed.

All 168 runs exited 0 and verified their 8,000,000 rows. No job failed,
stopped early or was replaced: the six dispatched are the six scored.

The jobs went out two at a time at 4dbb4d6. By my dispatcher's clock
they went out at 22:51:26Z, 22:51:51Z, 23:03:56Z, 23:04:21Z, 23:16:27Z
and 23:22:52Z. Job 5's dispatch then waited five minutes for a place
under the shared limit of six offload runs, and its run id came back
at 23:21:43Z by the same clock.

**Runs at C's code before these.** Two exploratory jobs at 5fb5a9a,
whose engine code is C's (offload 51659070035 and 51659846450, with the
batched insert as B; `explore/`), and the Miri gate (51664628387, at
00b3d8e, no timed runs). The prediction lists the first two. Nothing
else ran at C's code before the first scored dispatch.

**Same work.** Both builds did the same work in every fillrandom run:

- 31 flushes each;
- write amplification of 4.97 to 6.41 (B) and 4.79 to 6.03 (C);
- every row verified.

C made 1.76M to 2.02M group commits per run against B's 1.72M to 1.91M:
its groups are a little smaller (3.97 to 4.53 records in the timed runs
against 4.26 to 4.65).

**C stalled more than B wherever either stalled.** A stall is the write
path waiting, in 10 ms steps, for a flush or an L0 compaction to free
room. Summed over a job's 6 fillrandom runs:

| Job | B stalls | B stalled | C stalls | C stalled |
| --- | -------- | --------- | -------- | --------- |
| 1   | 0        | 0.00 s    | 0        | 0.00 s    |
| 2   | 0        | 0.00 s    | 0        | 0.00 s    |
| 3   | 177      | 1.75 s    | 1,360    | 13.63 s   |
| 4   | 64       | 0.63 s    | 522      | 5.24 s    |
| 5   | 32       | 0.32 s    | 455      | 4.53 s    |
| 6   | 0        | 0.00 s    | 245      | 2.42 s    |

The stalled time is inside each run's wall time, so the rates above
already carry it. On job 3 that is about 2.3 s a run. Per-run counts are
in `scored.json` (`same_work_R`).

## Gates

- **G2, Miri: passed.** Offload 51664628387 ran
  `STEPS=miri bash results/fillbench/2026-12-22-fill-500k/checks-job.sh`
  at 00b3d8e, exit 0: the memtable's 11 unit tests under Miri with
  strict provenance. 00b3d8e and C (4dbb4d6) have the same `src/`,
  `Cargo.toml` and `Cargo.lock`: C adds the prediction's addendum only.
  The output is in `gate-miri/` (`*.txt` are the run's logs).
- **G1, CI: read at the merge head.** The PR's four jobs were green at
  4dbb4d6. The merge head is this outcome's commit, which needs its own
  green run, hosted macOS included.

## Predictions

Ratios are C / B, per job and order.

| Job | Order   | R (P1) | S (P6) | Lock held (P2) | Records/group (P3) | Memtable (P4) | CPU per write (P5) | Rule 1 | Rule 2 |
| --- | ------- | ------ | ------ | -------------- | ------------------ | ------------- | ------------------ | ------ | ------ |
| 1   | B first | 1.488  | 1.018  | 0.407          | 0.933              | 0.205         | 0.660              | yes    | yes    |
| 1   | C first | 1.477  | 1.031  | 0.401          | 0.921              | 0.207         | 0.666              | yes    | yes    |
| 2   | B first | 1.316  | 1.055  | 0.393          | 0.986              | 0.170         | 0.753              | yes    | yes    |
| 2   | C first | 1.330  | 1.048  | 0.438          | 0.954              | 0.195         | 0.743              | yes    | yes    |
| 3   | B first | 1.189  | 0.990  | 0.603          | 0.970              | 0.152         | 0.776              | yes    | yes    |
| 3   | C first | 1.239  | 1.078  | 0.520          | 0.974              | 0.156         | 0.698              | yes    | yes    |
| 4   | B first | 1.246  | 1.024  | 0.501          | 0.962              | 0.210         | 0.749              | yes    | yes    |
| 4   | C first | 1.249  | 0.985  | 0.553          | 0.944              | 0.207         | 0.748              | yes    | yes    |
| 5   | B first | 1.331  | 1.104  | 0.547          | 0.936              | 0.192         | 0.702              | yes    | yes    |
| 5   | C first | 1.324  | 1.006  | 0.509          | 0.961              | 0.201         | 0.692              | yes    | yes    |
| 6   | B first | 1.455  | 1.033  | 0.468          | 0.948              | 0.216         | 0.642              | yes    | yes    |
| 6   | C first | 1.422  | 0.991  | 0.443          | 0.928              | 0.204         | 0.630              | yes    | yes    |

The scorer reports rules 1 and 2 per job, over both of its orders. Each
row above is its own order's check against the job's noise floor, and
all 24 hold.

| #   | Range                        | Result             | Holds |
| --- | ---------------------------- | ------------------ | ----- |
| P1  | 1.18 to 1.45                 | 9 of 12 cells      | no    |
| P2  | 0.35 to 0.55                 | 10 of 12 cells     | no    |
| P3  | 0.90 to 1.05                 | 12 of 12 cells     | yes   |
| P4  | 0.14 to 0.30                 | 12 of 12 cells     | yes   |
| P5  | 0.68 to 0.88                 | 8 of 12 cells      | no    |
| P6  | 0.95 to 1.20                 | 12 of 12 cells     | yes   |
| P7  | 0 to 3 of the 6 jobs         | 2 jobs             | yes   |
| P8  | 385,000 to 430,000 writes/s  | 416,842            | yes   |

Five of the eight held. The three that missed:

- **P1 missed high.** Its three cells outside the range are above it:
  both orders of job 1 (1.488 and 1.477, the 6975P-C) and one order of
  job 6 (1.455, the 8573C). The gain over main on the two Intel models
  was larger than the two exploratory steps multiplied.
- **P5 missed low**, on the same two jobs: C used 0.630 to 0.666 of B's
  CPU per write there, under the range's 0.68. That is the same miss
  seen from the other side: more CPU spared, more rate.
- **P2 missed high in two cells**: job 3's B-first order (0.603) and job
  4's C-first order (0.553). In both cells C's WAL write under the lock
  took longer than B's (1.356 and 1.174 times as long, where the other
  ten cells are 0.931 to 1.140), so the lock was held longer than the
  memtable saving alone would give. Each cell is the median of one
  order's timed runs, and no run here says why the write was slower.

The verdicts expected in the prediction: the row not met (so it was),
C merging (rules 1 and 2 hold; the gates decide the rest), the secondary
claim met if a job landed on a 6975P-C (one did).

## What the runs show

**Memtable time under the lock fell to 0.15 to 0.22 of main's.** In the
timed runs the writer lock was held 1.88 to 3.24 µs per write on B and
0.88 to 1.43 on C. Of that the memtable was 1.33 to 2.31 µs on B and
0.20 to 0.47 on C. The WAL write was 0.42 to 0.82 µs on B and 0.43 to
0.82 on C, and in every cell it is now the larger of the two on C.

**The rate is still set by the runner.** C's medians, by CPU model:

| Runners                               | C R median         | B R median         | R (C / B)      |
| ------------------------------------- | ------------------ | ------------------ | -------------- |
| Intel Xeon 6975P-C (job 1)            | 617,800            | 418,075            | 1.477 to 1.488 |
| AMD EPYC 9V45 (job 3)                 | 514,044            | 430,550            | 1.189 to 1.239 |
| AMD EPYC 9V74 (jobs 4 and 5)          | 479,816 to 483,791 | 360,242 to 389,416 | 1.246 to 1.331 |
| AMD EPYC 7763 (job 2)                 | 418,005            | 316,813            | 1.316 to 1.330 |
| Intel Xeon Platinum 8573C (job 6)     | 416,842            | 292,872            | 1.422 to 1.455 |

One or two jobs a model is not a per-model figure: Dec 22's two 8573C
jobs differed by 9% on main alone.

**Against Dec 22.** That attempt's C ran at 340,529 to 444,879 and was
slower than main on fillseq in every cell (0.753 to 0.988). This one
runs at 416,842 to 617,800 and fillseq is level (0.985 to 1.104). The
two sets of jobs landed on different runners, so the rates are not a
paired comparison; the ratios to main inside each job are.

## What this does not show

- Any rate on hardware other than GitHub's 4-vCPU hosted runners, on the
  five CPU models these six jobs happened to get.
- The row. It needs 500,000 on every runner model, and the 7763 and the
  8573C jobs were 81,995 and 83,158 short with this change.
- Why job 3 stalled most. Its runs are the fastest of the AMD jobs and
  flush and compaction kept up least there; no run here varies that.
- Anything about `fsync`. The row is defined with no fsync.

## After the scored jobs

- One comment in `src/memtable.rs` named a results directory that does
  not exist (`2026-12-24-fill-500k-3`). The commit that adds this file
  changes it to this directory's name. It is a comment only; the code
  the six jobs built is 4dbb4d6, and `git diff 4dbb4d6 -- src` shows
  that one line.
- The prediction's sentence "No run of the kept change has been made on
  an 8573C, a 6973P-C or a 6975P-C" is true of the hints step only. Its
  second addendum says so.
