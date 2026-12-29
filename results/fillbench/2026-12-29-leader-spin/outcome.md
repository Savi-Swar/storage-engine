# Outcome: the group-commit leader waits for the writer lock busy (Dec 29)

Scored under `prediction.md` and its addendum. C is
bb7562dbd730269a90c45fcb60504711bad4f284, whose engine source is
7a03961's. B is main 343b756689a924f36a9a2608f1c3b983cf66b1e9.
`score.py` produced `scored.json` from the six jobs in `scored/`, run
unchanged after they returned. `python3 -I figures.py` prints every
figure below from those two.

**Result.** C merges by the prediction's paired rule. The 500k row is
not met, as predicted. Four of the eight range predictions missed: the
change sped up fillrandom by shrinking write groups, which the
prediction did not expect.

- **The row: not met (as predicted).** C's fillrandom medians were
  469,415 to 532,870 writes/s. Two of the six jobs were at 500,000 or
  more, both on AMD EPYC 9V45s (532,870 and 513,007). Four were under it
  (469,415 to 488,484: three AMD EPYC 7763s and one AMD EPYC 9V74). The
  row needs all six. It stays missed, beside the Dec 22 and Dec 24
  attempts.
- **The merge rule: held (as predicted).**
  - M1: all six jobs were whole, and over the 36 paired fillrandom
    rounds C/B had a median of 1.0806 and was above 1 in 33 (the bar was
    a median of at least 1.02 and at least 27 above 1).
  - M2: the 36 paired fillseq rounds had a median of 1.1138 (the bar was
    0.98).
  - Paired rounds ranged 0.934 to 1.180 on fillrandom and 1.062 to 1.243
    on fillseq.
- **Dec 22's rules in every job: no (as predicted).** Rules 1 and 2
  held in the three EPYC 7763 jobs (floors 3.0% to 3.6%). Rule 1 failed
  in the other three, whose floors were 8.4% to 14.4%. Rule 2 held in
  all six. This verdict was reported, not used.
- **Per CPU model** (median paired fillrandom C/B, range, rounds): AMD
  EPYC 7763 1.082 (1.041 to 1.124, 18 rounds), AMD EPYC 9V74 1.096
  (1.069 to 1.180, 6), AMD EPYC 9V45 1.034 (0.934 to 1.106, 12).

Main's own medians in the same jobs were 434,739 to 508,582.

## Predictions

| # | Quantity (C / B) | Predicted | Result | Held |
| --- | --- | --- | --- | --- |
| P1 | fillrandom writes/s | 0.97 to 1.17 | 1.020 to 1.101 | yes, 12 of 12 cells |
| P2 | writer lock held per write | 0.85 to 1.20 | 1.000 to 1.649 | no, 1 of 12 |
| P3 | records per group | 0.80 to 1.10 | 0.443 to 0.485 | no, 0 of 12 |
| P4 | memtable time under the lock per record | 0.85 to 1.15 | 1.255 to 1.595 | no, 0 of 12 |
| P5 | process CPU per write | 0.83 to 1.03 | 0.891 to 0.957 | yes, 12 of 12 |
| P6 | fillseq writes/s | 0.92 to 1.10 | 1.085 to 1.164 | no, 1 of 12 |
| P7 | jobs at 500k | 0 to 3 | 2 | yes |
| P8 | lowest job's C fillrandom median | 400,000 to 480,000 | 469,415 | yes |

**The misses.** P2, P3, P4 and P6 missed, and P3 missed in the
opposite direction from its guess. The prediction expected the work
inside the lock to stay the same (P2, P4) and groups to shrink a little
at most (P3). Instead, groups halved: B's timed runs averaged 4.33 to
4.57 records per group, and C's 1.95 to 2.11. With smaller groups, the
lock was held 1.41x to 1.65x as long per write in 11 of 12 cells (P2),
and memtable time under the lock per record was 1.255x to 1.595x (P4).
fillseq gained more than predicted (P6, 1.085 to 1.164). The grid never
ran fillseq, which is why its range was wide, and it was still not wide
enough.

These runs do not show why fillrandom still rose about 8% with more
time under the lock per write. The prediction's reason, that a yielded
leader leaves the lock free until it gets a core back, fits the result.
But nothing here measured how long the lock sat free, so it stays a
hypothesis. Neither does anything here show why the groups shrank. One
reading is that a leader which takes the lock as soon as it is free
commits only the writers queued at that moment. That is not measured
either.

P2's one cell inside its range (1.000, the 9V74 job's B-first order)
comes from a slow B timed run: 1,652 ns held per write, against 1,131
ns in that job's other order and 984 to 1,131 ns in every other B timed
run. It is a real row, not a different effect.

The gain held in each run order: in B-first rounds the paired median was
1.083 (17 of 18 above 1), and in C-first rounds 1.076 (16 of 18).

## The jobs

| Job | Offload run | CPU (4 vCPU) | Noise floor | B R median | C R median | At 500k |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 52584446474 | AMD EPYC 7763 | 3.6% | 434,739 | 471,459 | no |
| 2 | 52584475073 | AMD EPYC 7763 | 3.0% | 448,715 | 484,235 | no |
| 3 | 52584503576 | AMD EPYC 7763 | 3.2% | 436,370 | 469,415 | no |
| 4 | 52586751461 | AMD EPYC 9V74 | 14.4% | 447,602 | 488,484 | no |
| 5 | 52586774782 | AMD EPYC 9V45 | 8.4% | 498,494 | 532,870 | yes |
| 6 | 52586805145 | AMD EPYC 9V45 | 12.3% | 508,582 | 513,007 | yes |

Each job folder in `scored/` is a copy of its offload run's artifact,
without `logs/` and `offload.log`, which the repository ignores (`*.log`).
`job_rc.txt` holds the job's exit code from `offload.json` (0 in all
six), and `offload_run.txt` the run's and its job's times as GitHub gives
them. Every run in each `runs.tsv` exited 0. Each `builds.txt` names B
343b756 and C bb7562d.

Times below are GitHub's. CI's Linux test on the PR at bb7562d (job
162697948427) completed at 18:19:54Z. The jobs went out three at a
time at bb7562d after that: runs for jobs 1 to 3 were created at
18:20:25Z to 18:20:44Z and completed by 18:31:30Z, and runs for jobs 4
to 6 were created at 18:33:04Z to 18:33:22Z. At most three were in
flight. The push run's Linux test at bb7562d had failed at 18:12:53Z
in `tests/rebalance.rs` (`a_held_read_served_after_a_split_is_redirected`).
It does not touch the scored jobs, which measure C as built, and it is
taken up in the PR, apart from this score. None was replaced, and the six dispatched are the six scored. Nothing
ran C's engine code before the first scored dispatch except the grids
in `explore/` (behind a knob, on the try branch).

## Gates

- **G1, the PR's full CI at the merge head:** read at merge time.
