# Outcome: the spin handoff against reads and synced writes (Dec 16)

`prediction-reads.md` was pushed at 8dff6e0 and the job at 3054b8a
(05:28:13Z). The three jobs were dispatched at 3054b8a at 05:28:19Z.

**Result.** The merge gate holds on every job and in both orders. The
gate is judged on the median of each order's 3 rounds, and by those
medians no read workload got slower: in YCSB A, B and the synced fill,
every C/B ops/s ratio is 0.990 or more, and every C/B read p99 ratio is
0.944 or less. Single rounds spread wider: YCSB B's ops/s ratio went as
low as 0.951 and its read p99 ratio as high as 1.026, and the synced
fill's writes/s as low as 0.842; 4 of 18 rounds were below 1 on each of
those two ops/s figures. The gate allowed up to each job's floor; no
median came near it.

The one cost: with synced writes, CPU per write is 3.030 to 3.262 times
B's (medians per order; single rounds 3.015 to 3.305). At most 0.023% of
followers got their result inside the 50 µs spin (median per order;
0.044% in the highest single run).

## Jobs

| Job | Offload run | CPU (4 vCPU)       | ops/s floor | read p99 floor | Job exit code |
| --- | ----------- | ------------------ | ----------- | -------------- | ------------- |
| 1   | 49726705970 | Intel Xeon 6975P-C | 22.0%       | 29.7%          | 0             |
| 2   | 49726721848 | AMD EPYC 9V45      | 16.9%       | 105.9%         | 0             |
| 3   | 49726737812 | Intel Xeon 6975P-C | 11.2%       | 47.8%          | 0             |

On every job:

- the source check found only `src/bin/ycsb.rs`, `src/db.rs` and
  `src/rt.rs` different from main, and B was built with C's harness file;
- C's `handoff` tests passed (4) and so did the `--sync` harness test (1);
- all 36 runs exited 0;
- every A and B row started its run phase with an empty L0 and did all
  1,000,000 operations;
- every Y row verified its 50,000 rows.

The floors are wide. Job 2's read p99 floor comes from B's own C-first
YCSB B runs: 14.49 to 33.38 µs. C's runs in the same rounds were 12.89
to 14.30.

## Figures

C / B, paired within a round, median over each order's 3 rounds (B
first / C first).

| Job | A ops/s       | A read p99    | A update p99  | B ops/s       | B read p99    | B update p99  |
| --- | ------------- | ------------- | ------------- | ------------- | ------------- | ------------- |
| 1   | 1.268 / 1.255 | 0.757 / 0.737 | 0.753 / 0.786 | 1.030 / 1.013 | 0.944 / 0.859 | 0.857 / 0.901 |
| 2   | 1.214 / 1.119 | 0.749 / 0.767 | 0.754 / 0.751 | 1.113 / 1.017 | 0.533 / 0.803 | 0.808 / 0.880 |
| 3   | 1.267 / 1.290 | 0.725 / 0.711 | 0.800 / 0.713 | 1.012 / 1.038 | 0.700 / 0.793 | 0.886 / 0.901 |

| Job | Y writes/s    | Y CPU per write | Y followers that saw the result spinning (C) | Y leaders that took the lock spinning (C) |
| --- | ------------- | --------------- | -------------------------------------------- | ----------------------------------------- |
| 1   | 1.240 / 1.245 | 3.230 / 3.262   | 0.000 / 0.000                                | 0.351 / 0.341                             |
| 2   | 0.990 / 0.999 | 3.030 / 3.078   | 0.000 / 0.000                                | 0.479 / 0.475                             |
| 3   | 1.258 / 1.249 | 3.226 / 3.242   | 0.000 / 0.000                                | 0.340 / 0.336                             |

## What was measured

**Reads.** The prediction expected readers to lose some CPU to the
spinners and the read tail to move little either way. Instead YCSB A
ran at 1.119 to 1.290 times B, and its read p99 fell to 0.711 to 0.767
of B's. In YCSB B the read p99 fell to 0.533 to 0.944 of B's, and ops/s
rose to 1.012 to 1.113.

These runs do not show why. A likely reason, not measured: B's
followers and next leaders sleep in the kernel and are woken, and those
wake-ups take readers' cores at the moment they arrive. C's waiters
mostly never sleep.

**Synced writes.** Judging by the spin counts, nearly every group's fsync outlasted the budget, so nearly every follower spun 50 µs and then parked: at most 0.023% of followers saw their result while spinning (0.000 rounded, the median on every job and order; 0.044% in the highest single run). Per write, process CPU went from 12.2 to 13.2 µs
in B to 39.4 to 40.2 µs in C (medians per order).

Writes/s did not fall: 0.990 to 1.258 of B. On both Xeon jobs they
rose to 1.240 to 1.258. There, 0.336 to 0.351 of the next leaders took
the writer lock while spinning. Likely, though not measured, those
leaders were spared a wake-up after the fsync. On the EPYC job, writes/s were unchanged (0.990 and 0.999).

## Predictions, scored

| #   | Prediction                     | Range        | Measured           | Held                                         |
| --- | ------------------------------ | ------------ | ------------------ | -------------------------------------------- |
| R1  | A ops/s, C/B                   | 0.95 to 1.20 | 1.119 to 1.290     | job 2, C first only; above it in the other 5 |
| R2  | A read p99, C/B                | 0.85 to 1.25 | 0.711 to 0.767     | no, below it on every job and order          |
| R3  | A update p99, C/B              | 0.60 to 1.10 | 0.713 to 0.800     | yes, on every job and order                  |
| R4  | B ops/s, C/B                   | 0.97 to 1.05 | 1.012 to 1.113     | in 5 of 6; job 2, B first, above it          |
| R5  | B read p99, C/B                | 0.90 to 1.15 | 0.533 to 0.944     | job 1, B first only; below it in the other 5 |
| R6  | Y writes/s, C/B                | 0.90 to 1.10 | 0.990 to 1.258     | job 2 only; above it on both Xeon jobs       |
| R7  | Y follower spin share, C       | 0.00 to 0.30 | 0.000 to 0.000     | yes, on every job and order                  |
| R8  | Y process CPU per write, C/B   | 1.00 to 1.60 | 3.030 to 3.262     | no, above it on every job and order          |
| R9  | ops/s noise floor under 10%    |              | 22.0, 16.9, 11.2%  | no, on every job                             |
| R10 | read p99 noise floor under 25% |              | 29.7, 105.9, 47.8% | no, on every job                             |

The prediction underrated the change again. It treated spinning as
pure cost to readers. It also missed that a synced follower burns the whole budget almost every time: 3 times B's CPU, not up to 1.6.

## Gate

Holds. On every job and in both orders, by the median of the order's 3 rounds:

- A, B and Y ops/s are within the job's ops/s floor of B (the lowest ratio is 0.990, job 2's synced fill, against its 16.9% floor);
- A and B read p99 are within the job's read p99 floor (none is above 1: the highest is 0.944);
- every run exited 0 and C's tests passed.

`score_reads.py` applies the gate and writes `scored-reads.json`; a
test checks both against the rows.

## Not done here, and limits

- **Synced writes pay CPU for almost no follower gain.** All but at most 0.023% of synced followers spun the full 50 µs and parked (medians per order; 0.044% in the highest single run). Skipping the follower spin under
  `SyncPolicy::Always`, while keeping the leader's lock spin, might remove most of that CPU; that is untested. That is a change of its own and would
  need its own A/B.
- Only 8 client threads on 4 vCPUs were run. More threads than cores,
  which is where spinners could starve readers, is not measured.
- Two runner models: two Xeon 6975P-C jobs and one EPYC 9V45.
- The floors are wide (11.2 to 22.0% on ops/s, 29.7 to 105.9% on read
  p99), so the gate itself is loose. What makes the result firm is the
  direction: across all 6 job-orders, no median ops/s ratio fell below
  0.990 and no median read p99 ratio rose above 0.944. Single rounds
  were wider (ops/s down to 0.842, read p99 up to 1.026), so one round
  alone does not show the sign.
