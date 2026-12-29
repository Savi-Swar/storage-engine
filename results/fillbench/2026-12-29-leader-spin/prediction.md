# Prediction: the group-commit leader waits for the writer lock busy (Dec 29)

Written before any scored job. This is a throughput change, scored per
runner model. It is **not** an attempt to meet the 500k writes/s row.

The row was scored as missed twice: on Dec 22 (`../2026-12-22-fill-500k/`,
PR 170, then closed after an exploration in `../2026-12-22-fill-500k-2/`)
and on Dec 24 (`../2026-12-24-fill-500k-retry/`, PR 194). Both stay as
they are. An exploration on Dec 29 (below) found no change near the
about 1.2x the slowest runner models would need, so no third attempt at
the row is made. **The row is expected not met here.** A further attempt needs a
new idea, a new prediction and control's OK.

## The change (C)

`rt::lock_spin`, which only the group-commit leader calls (its wait for
the writer lock before it commits a group), spins with 64 spin-loop hints
between checks (`rt::spin_until_busy`) instead of a `sched_yield` between
checks. The budget (`Options::handoff_spin`, 50 µs) and what happens when
it runs out (the leader blocks on the lock) are unchanged. Followers'
waits for their result still yield between checks (`rt::spin_until`).
Under a simulation both check once and fall through, as before.

Why: with 8 client threads on 4 vCPUs, a yield by the leader hands its
core to a follower that is only spinning itself, and the writer lock can
then sit free until the leader runs again. In two profiles of main
(below), 32% to 35% of all CPU samples were under the handoff's
`sched_yield` path.

**C** is the head of PR `claude/fill-500k-third` that the verifier
clears. Every scored job is dispatched at that full SHA, which is passed
to `score.py --commit`. Its engine source (`src/`, `Cargo.toml`,
`Cargo.lock`) must equal that of the commit this file is first pushed in.
A later head may add tests, documentation or files under `results/` only.
**B** is main 343b756689a924f36a9a2608f1c3b983cf66b1e9, passed as B_SHA.
C's branch starts from that commit, so the two builds differ only by the
change.

## What was looked at first (exploratory, not scored)

Everything here was seen before this file was written. None of it is a
scored result. The files are in `explore/`, one folder per offload run.

- **Profiles of main** (offload 52567938776 on an Intel Xeon Platinum
  8370C, 52567968209 on an Intel Xeon Platinum 8573C; `profile-job.sh`):
  443,482 and 443,206 writes/s, and 404,303 and 401,550, unprofiled.
  `sched_yield` and the scheduler under it took 32% to 35% of all CPU
  samples, and `MemTable::hint`, the writers' own search before they
  queue, took 14% to 17%. A flat profile in a later job (52569374412,
  an AMD EPYC 9V74, `flat.txt`) has the six symbols of the yield path at
  45% of samples together (`do_syscall_64`, one of them, also counts
  other system calls) and `hint` at 12%.
- **Two grids** (`grid1-job.sh`, `grid2-job.sh`). Each job built the try
  branch `profile/try-500k3-knobs` (7b9f663) once and ran the row's cell
  with knobs set in the environment. With no knob set, that build runs
  main's code. `LSM_LEADER_PAUSES=4294967295` is C's change ("lmax").
  `LSM_PAUSES=N` adds N spin-loop hints before each of a follower's
  yields. Rounds alternate the order of the variants. `python3 -I
  explore/table.py` prints every ratio below from the jobs' summaries.

| Variant over base, same round of the same job | Rounds | C/B per round |
| --- | --- | --- |
| lmax (C's change) | 15 in 6 jobs | 0.9829 to 1.1598, median 1.0533, above 1 in 14 |
| lmax + follower pause-spins (32, 128, 512 or 4096 hints) | 33 in 6 jobs | 0.868 to 1.2129; slower than lmax alone in the same round in 29 of 33 |
| leader with 32 hints before each yield | 6 | 0.8993 to 1.0755 |
| followers with 32 hints before each yield | 6 | 0.9522 to 1.1222 |

lmax over base, by CPU model: AMD EPYC 9V74 0.9829 to 1.1598 (7 rounds,
3 jobs), AMD EPYC 9V45 1.0283 to 1.0972 (2), Intel Xeon 6975P-C 1.0508 to
1.0941 (3), Intel Xeon Platinum 8573C 1.0041 to 1.0914 (3). No grid job
landed on an AMD EPYC 7763. lmax's own rates were 425,022 to 524,463 on
the 9V74, 527,349 to 572,738 on the 9V45, 624,338 to 636,260 on the
6975P-C and 436,679 to 463,824 on the 8573C. In the grid, the variant run
just before a variant tended to make it faster (later runs in a job ran
faster), and the alternating order is what the per-round pairs rely on.

## How it is scored

**The harness is unchanged.** It is `../2026-12-22-fill-500k/job.sh`, run
as it is, and `../2026-12-22-fill-500k/score.py`, called as it is by
`score.py` here. So the row's cell, the rounds (6 per job, each B and C
back to back, the order alternating), the noise floor, the per-order
pairs and the rules for failed and partial jobs are Dec 22's, with its
addendum. `scripts/test_leader_spin_score.py` tests what `score.py` here
adds.

- **Jobs.** 6 jobs at C, with
  `B_SHA=343b756689a924f36a9a2608f1c3b983cf66b1e9` and the defaults
  (ROUNDS=6, TROUNDS=2), through `offload -L` (ubuntu-latest), timeout 45
  minutes, at most 3 in flight. Every job that returns counts, whatever
  CPU it lands on. A job that never ran, or that the infrastructure
  cancelled before its runs started, is replaced by one new dispatch, and
  both are named in the outcome. A job that ran is never replaced or
  dropped. There is one set of 6.
- **Exploratory runs at C's code.** Every run of C's engine code before
  the first scored dispatch is exploratory and is listed in the outcome.
  So far that is only the grids above, which ran it behind a knob.

## Verdicts

1. **The row** (the Dec 22 scorer's verdict, every job's C fillrandom
   median at least 500,000): reported. **Expected: not met.** If it is
   not met, the README row stays "missed", with this result beside the
   Dec 22 and Dec 24 ones. If it is met, the README says it was met on
   Dec 29 by this change, beside the two earlier misses.
2. **C merges** if all of the following hold, and the gates below pass.
   This is the merge rule for this change. It is a paired rule, because
   the effect expected (about 5%) is inside most jobs' noise floor as
   Dec 22 defines it (2.5% to 11.1% in the Dec 24 jobs), and a floor
   reads the spread of B's runs across a job, not the difference inside a
   round.
   - **M1.** All 6 jobs are whole (no job with C failed by the Dec 22
     rules), and of the 36 paired fillrandom rounds (C/B in the same
     round of the same job), the median is at least 1.02 and C/B is
     above 1 in at least 27.
   - **M2.** Of the 36 paired fillseq rounds, the median is at least
     0.98.
   **Expected: C merges.**
3. **Dec 22's merge rules 1 and 2 in every job** (fillrandom's per-order
   ratio at least 1 + the job's noise floor, fillseq's at least 1 − it):
   reported, not used to decide the merge. **Expected: they do not hold
   in every job**, since the gain is expected under the floor in some.
4. **Per CPU model:** each model's median paired fillrandom ratio, with
   its range and number of rounds, is reported. No verdict rides on it.

## Gates, before merge

- **G1.** The full CI suite on the PR, green on all four jobs (hosted
  macOS included), at the merge head.
- Hand mutants of the change and of `score.py` were run before this file
  was pushed and are listed in the PR. They are not a gate.

## Predictions (C / B; per job and order unless stated)

| # | Quantity | Range |
| --- | --- | --- |
| P1 | fillrandom writes/s | 0.97 to 1.17 |
| P2 | writer lock held per write (timed fillrandom) | 0.85 to 1.20 |
| P3 | records per group (timed fillrandom) | 0.80 to 1.10 |
| P4 | memtable time under the lock per record (timed fillrandom) | 0.85 to 1.15 |
| P5 | process CPU per write (fillrandom) | 0.83 to 1.03 |
| P6 | fillseq writes/s | 0.92 to 1.10 |
| P7 | jobs whose C fillrandom median is at least 500k | 0 to 3 of the 6 |
| P8 | the lowest of the 6 jobs' C fillrandom medians | 400,000 to 480,000 writes/s |

The fields are Dec 22's (its addendum, "The fields behind P2 to P5"). P1
to P6 hold if inside the range in all 12 job-and-order cells. P7 counts
jobs, and P8 is one number.

Where the ranges come from:

- P1 is lmax's per-round range in the grid (0.983 to 1.160), widened a
  little at each end. A per-order median is of 3 rounds.
- P2 and P4 cover work inside the lock, which the change does not touch.
  The ranges are wide because a group's size can move them.
- P3: if the lock is handed on sooner, fewer writers queue behind it, and
  groups can shrink.
- P5: the machine stays full either way, so CPU per write moves inversely
  with the rate.
- P6: fillseq was not run in the grid, hence the wide range.
- P7 and P8: on Dec 24 the slowest jobs ran at 417k (an Intel Xeon
  Platinum 8573C) and 418k (an AMD EPYC 7763), and the change is expected
  to add 0% to 10% there.

## Guide to a miss of the predictions

- **P1 below 0.97 in some cell, with M1 holding.** The leader's busy
  spin costs on that runner model. That model's median in verdict 4
  shows where.
- **M1 failing on its count with its median above 1.02.** The gain is
  real on some models and absent or negative on others. Read verdict 4.
- **P6 below 0.92, or M2 failing.** A busy leader costs fillseq, whose
  groups are different. C does not merge.
- **P7 above 3.** The runner pool was faster than the exploration's. The
  row is still met only if all six jobs are at the bar (verdict 1).

## Addendum, 2026-12-29 (before any scored job)

The verifier's pre-dispatch read found that the tests could not see three of
the behaviours this file names. Commit 7a03961604056e58153287f7cea2a0c4adfdaff1 changes `src/rt.rs` to fix that.
Its engine source now differs from the first push's in one way: the follower's
`sched_yield` in `rt::spin_until` is now made by a private helper,
`rt::yield_core`, which tests count. It is the only yield in the file. In a
build without tests the helper does exactly what the line it replaced did: one
`std::thread::yield_now()`. Two tests come with it:

- `rt.rs` has exactly one `thread::yield_now()`, and it is in `yield_core`.
  So a yield added to the leader's busy spin, or one taken out of a
  follower's spin, now fails a test.
- Under a simulation, `spin_until_busy` and `spin_until` each call `ready()`
  exactly once and return false.

So **C's engine source must equal that of 7a03961604056e58153287f7cea2a0c4adfdaff1** (in place of "the commit
this file is first pushed in" in "The change (C)"). The rest of that rule
stands: a later head may add tests, documentation or files under `results/`
only. The scorer's constants and this file's numbers did not change.
`scripts/test_leader_spin_score.py` now parses B, P1 to P8, M1 and M2 from
this file and checks them against `score.py`. It also adds a test at M1's
27-of-36 edge (27 holds, 26 does not) and checks that this file's ranges, not
Dec 22's, are the ones applied. Nothing has been scored.
