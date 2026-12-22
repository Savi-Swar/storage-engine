# Outcome: concurrent memtable inserts, and the 500k writes/s row (Dec 22)

Scored under `prediction.md` and both of its addenda. C is
ee3197085a7c9da56132564d4e6a152135048a00, B is main
f5da017361e529f365e5811b2bdbf5db3b383346. `score.py` produced
`scored.json` from the six jobs in `scored/`, run unchanged after they
returned.

**Result.** The row is not met, and C does not merge.

- **The row.** C's fillrandom medians were 340,529 to 444,879 writes/s.
  Every job was under 500,000. The definition is fillrandom, 8,000,000
  records of 100 B values, WAL on, no fsync, 8 client threads, 4 vCPUs.
- **The merge.** Merge rules 1 and 2 held together in only one job
  (job 6). Rule 1 failed in jobs 1, 2 and 5, where C's fillrandom gain
  was inside B's own run-to-run spread. Rule 2 failed in jobs 1, 3 and 5
  and in one order of job 4, where C's fillseq fell more than that
  spread.

C was faster than B on fillrandom in every cell: 1.034 to 1.374 (median
of 3 pairs per job and order). It was slower on fillseq in every cell:
0.753 to 0.988. The code is reverted on this branch. ee31970 keeps it.

## Jobs

| Job | Offload run | CPU (4 vCPU)              | Noise floor | B R median | C R median | Lowest C R run | Job exit code |
| --- | ----------- | ------------------------- | ----------- | ---------- | ---------- | -------------- | ------------- |
| 1   | 50939761092 | AMD EPYC 9V45             | 16.8%       | 388,098    | 442,180    | 427,936        | 0             |
| 2   | 50939783917 | Intel Xeon 6973P-C        | 15.0%       | 390,960    | 444,879    | 430,427        | 0             |
| 3   | 50942192433 | AMD EPYC 7763             | 3.0%        | 332,164    | 347,336    | 339,571        | 0             |
| 4   | 50942215819 | Intel Xeon Platinum 8573C | 7.3%        | 277,438    | 380,221    | 367,224        | 0             |
| 5   | 50946805011 | AMD EPYC 7763             | 17.2%       | 326,109    | 340,529    | 323,480        | 0             |
| 6   | 50946825848 | Intel Xeon Platinum 8573C | 15.1%       | 302,404    | 392,577    | 386,494        | 0             |

Every job:

- built B and C at the pinned SHAs (`builds.txt`);
- passed C's `memtable`, `handoff` and `write_path` lib tests;
- ran all 28 of its runs: 24 plain, in 6 rounds, and 4 timed.

All 168 runs exited 0 and verified their 8,000,000 rows. No run or job
failed, stopped or ran on a runner of another size.

Every job counts, whatever CPU it landed on. The jobs went out two at a
time at ee31970. By my dispatcher's clock they went out at 00:55:58Z, 00:56:06Z, 01:11:21Z, 01:11:30Z,
01:40:36Z and 01:40:44Z. GitHub's created_at for the same runs is 6 to
7 s earlier: 00:55:51Z, 00:56:00Z, 01:11:15Z, 01:11:23Z, 01:40:30Z and
01:40:38Z.

The noise floor was 15% to 17% in four jobs. In jobs 1, 2 and 5 it was
set by B's own fillrandom spread, and in job 6 by B's fillseq spread.
There, rule 1 needed C at 1.15x to 1.17x B's rate.

**Same work.** Both builds did the same work in every R run:

- 31 flushes each;
- write amplification of 5.00 to 6.27 (B) and 4.93 to 6.03 (C);
- every row verified.

C made 3.07M to 3.77M group commits per run against B's 1.72M to 1.83M,
because its groups are about half the size (below).

C also stalled more than B on the four jobs off the EPYC 7763. Summed
over 6 runs, job 2's C had 1,202 stalls (11.90 s) against B's 36
(0.35 s), job 1's 312 (3.10 s) against 33 (0.32 s), job 6's 163
(1.60 s) and job 4's 59 (0.58 s) against none. On both EPYC 7763 jobs,
neither build stalled. Per-run counts are in `scored.json`
(`same_work_R`).

## Predictions

| Job | Order   | R (P1) | S (P6) | Lock held (P2) | Records/group (P3) | Memtable (P4) | CPU per write (P5) | Rule 1 | Rule 2 |
| --- | ------- | ------ | ------ | -------------- | ------------------ | ------------- | ------------------ | ------ | ------ |
| 1   | B first | 1.103  | 0.791  | 0.547          | 0.567              | 1.180         | 0.850              | no     | no     |
| 1   | C first | 1.157  | 0.753  | 0.476          | 0.562              | 1.007         | 0.826              | no     | no     |
| 2   | B first | 1.116  | 0.988  | 0.477          | 0.519              | 1.063         | 0.760              | no     | yes    |
| 2   | C first | 1.139  | 0.981  | 0.501          | 0.521              | 1.157         | 0.714              | no     | yes    |
| 3   | B first | 1.044  | 0.791  | 0.446          | 0.578              | 1.098         | 0.959              | yes    | no     |
| 3   | C first | 1.050  | 0.810  | 0.439          | 0.566              | 1.066         | 0.965              | yes    | no     |
| 4   | B first | 1.374  | 0.924  | 0.374          | 0.499              | 1.065         | 0.694              | yes    | no     |
| 4   | C first | 1.367  | 0.958  | 0.363          | 0.493              | 1.031         | 0.709              | yes    | yes    |
| 5   | B first | 1.125  | 0.777  | 0.442          | 0.565              | 1.141         | 0.908              | no     | no     |
| 5   | C first | 1.034  | 0.798  | 0.423          | 0.579              | 1.051         | 0.985              | no     | no     |
| 6   | B first | 1.330  | 0.960  | 0.395          | 0.506              | 1.070         | 0.736              | yes    | yes    |
| 6   | C first | 1.272  | 0.986  | 0.353          | 0.512              | 1.013         | 0.733              | yes    | yes    |

| #   | Range        | Cells inside | Holds |
| --- | ------------ | ------------ | ----- |
| P1  | 1.25 to 1.80 | 4 of 12      | no    |
| P2  | 0.25 to 0.55 | 12 of 12     | yes   |
| P3  | 0.40 to 1.00 | 12 of 12     | yes   |
| P4  | 0.80 to 1.60 | 12 of 12     | yes   |
| P5  | 0.70 to 1.20 | 11 of 12     | no    |
| P6  | 0.85 to 1.30 | 6 of 12      | no    |
| P7  | 3 to 6 jobs  | 0 of 6 jobs  | no    |

P5 missed only by being low: job 4's B-first cell is 0.694, against the
range's 0.70. All six of P6's misses are on the AMD runners (jobs 1, 3
and 5).

## What the runs show

**The writer lock no longer sets the rate.** In the timed runs, C held
the lock for 0.87 to 1.16 µs per write, against B's 1.74 to 3.15. If the
lock still set the rate, C would run at about 861k writes/s (1 / 1.16
µs). It ran at 340k to 445k.

Groups halved: B's held 4.41 to 4.65 records, C's 2.19 to 2.62. With
half as many records sharing each `write(2)`, the WAL time per write
rose from 0.50 to 0.73 µs (B) to 0.75 to 0.98 µs (C).

**The four vCPUs were busy in both builds.** Process CPU over 4 × the
load's wall time:

- B: 0.907 to 0.957 (median per job);
- C: 0.763 to 0.963.

`cpu_use.py` computes this, written after scoring. Like the CPU figures
below, it is not scored.

C's client threads spent 5.73 to 9.25 µs of CPU per write, B's 8.19 to
11.50. The timed runs account for only 2.05 to 3.40 µs of C's: its
memtable inserts plus its WAL write, per record. The rest of the client
threads' CPU went somewhere no timer here measures.

**The gain follows the CPU spared, and that depends on the CPU model.**

| Runners                      | CPU per write (C / B) | R (C / B)      |
| ---------------------------- | --------------------- | -------------- |
| AMD EPYC 7763 (jobs 3 and 5) | 0.908 to 0.985        | 1.034 to 1.125 |
| AMD EPYC 9V45 (job 1)        | 0.826 to 0.850        | 1.103 to 1.157 |
| Intel (jobs 2, 4 and 6)      | 0.694 to 0.760        | 1.116 to 1.374 |

B's own rate also differed between the Intel jobs: 277k to 391k.

**On the two fastest jobs, flush and compaction also held C back.**
Stall time is wall time with the write path blocked: the stall check
runs under the writer lock and waits in 10 ms steps until a memtable
flush or L0 compaction frees room. Per R run:

- Job 2: C was stalled for 1.57 to 2.45 s of each 17.6 to 18.6 s load,
  8.8% to 13.9% of it.
- Job 1: C was stalled for 1.0% to 5.0% of each load.
- B: 0% to 1.5% on both of those jobs.
- Jobs 4 and 6: C under 2%. Neither build stalled on the EPYC 7763s.

The row's definition keeps one compaction thread. At C's rates, that
background work is a third limit, beside the lock and the client CPU.
The next prediction for this row has to count it.

**Against the prediction's guide to a miss.** None of the four readings
fits cleanly:

- P3 fell to 0.49 to 0.58, not "far below 0.40".
- P5 stayed in range, except the one cell just below it.
- P4 stayed in range (1.007 to 1.180).
- The fourth reading does fit, in part: P6 below 0.85 blocks the merge
  by rule 2. It did so on all three AMD jobs (0.753 to 0.810), but on
  none of the Intel jobs (0.924 to 0.988).

**Why, as a hypothesis (no run separated it).** The client threads' CPU
beyond the inserts and the WAL is most likely the waits:

- the handoff's `yield_now` spin, which the exploratory profile of main
  put at 54% to 57% of samples;
- C's new spins, for a group's publish (`wait_visible`) and on the
  follower side.

Eight client threads share four vCPUs. A thread that spins takes a vCPU
from one that would insert, so lowering the lock's hold time alone
moves the rate only as far as it lowers CPU per write. That reading
would make the next step fewer spinning threads or cheaper waits, not a
shorter serial section. The fillseq loss on AMD may be the tail
contention the guide names: sequential keys all insert at the list's
end. No run here separates that either.

No profile of C was taken on a runner. A later change needs its own
prediction (first addendum, "The scored set").

## Gates

Merge rules 1 and 2 already block the merge, so G1 to G6 were not run as
gates. What ran at C's code, all of it exploratory:

- **G2 and G3, in the checks job.** Offload 50938202288 at ee31970,
  before the first scored dispatch. Miri passed 9 of 9 tests and loom 6
  of 6 models.
- **G4.** In that same job, the stress test's negative control never
  ran. `timeout` ran the runner's netcat `nc` instead of the shell
  function. 41ad330 fixed `checks-job.sh`, and the control was not rerun.
- **G5.** The crash test's WAL-prefix check passed locally at the change's
  code (5 of 5 crash tests), not on a runner.
- **G6.** Not run. The campaign branch was not pushed for this change.
- **G1.** This PR's CI runs on results only; the code equals main's.

## Exploratory and replaced runs

None of these is counted.

- **Main, before the prediction.** Offload 50933706654 (AMD EPYC 7763)
  and 50933670055 (AMD EPYC 9V74), in `explore/`.
- **The smoke run.** `job.sh` with ROUNDS=1 and TROUNDS=1: offload
  50937289975 at 0aa0d1c, on a Xeon Platinum 8573C, in
  `explore/smoke-50937289975`. Its figures were seen before the first
  addendum (second addendum).
- **The checks job.** Offload 50938202288 at ee31970 (above).
- **Two empty dispatches.** Offload 50939102533 and 50939127583 ran an
  empty script: my dispatch script wrote `"$C:results/…"` in zsh, where
  `:r` is a modifier. They started no run and were replaced by jobs 1
  and 2 (second addendum). The cause was my dispatch, not the
  infrastructure.

**Code reused from Dec 16 (second addendum).** All 338 lines 0aa0d1c
adds to `src/memtable.rs`, and 252 of the 370 it adds to `src/db.rs`,
are 9051401's. That is the concurrent skiplist, the in-order publish,
the loom models, the stress test and the crash check. New here: each
writer inserts its own records, and the waits spin before parking.

## Files

| File              | What it is                                                             |
| ----------------- | ---------------------------------------------------------------------- |
| `scored/job-N/`   | each job's output from `job.sh`                                        |
| `job_rc.txt`      | in each job folder: the job's exit code, from offload's `--- rc=` line |
| `offload_run.txt` | in each job folder: the job's offload run id                           |
| `scored.json`     | `python3 -I score.py scored/job-{1,2,3,4,5,6}`                         |
| `cpu_use.json`    | `python3 -I cpu_use.py` (not scored)                                   |
