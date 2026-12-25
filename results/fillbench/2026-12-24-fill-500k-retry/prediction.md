# Prediction: the 500k writes/s row, retried with batched and hinted memtable inserts (Dec 24)

Written before any scored job. This is a new attempt at a row that was
scored as missed on Dec 22 (`../2026-12-22-fill-500k/outcome.md`, PR 170)
and closed as missed after a second exploration
(`../2026-12-22-fill-500k-2/closure.md`). Both stay as they are. This
attempt gets its own result beside them, whatever it is.

**The expected result is a miss of the row.** The change is expected to
merge as a real gain over main, and to leave fillrandom under 500k on the
slower CPU models the runners hand out.

## The row and its bar (unchanged)

The row is scored exactly as on Dec 22: **fillrandom, 8,000,000 records
of 100 B values (20 B keys), 8 client threads, WAL on and written with
write(2) per write group, no fsync**, every other setting at ycsb's
defaults, built with `cargo build --release --bin ycsb` and no RUSTFLAGS,
on a GitHub-hosted `ubuntu-latest` runner with 4 vCPUs. The figure is the
row's `load.writes_per_sec`.

**The row is met** if, in every one of the 6 jobs, the median of C's 6
fillrandom runs is at least 500,000 writes/s, whatever CPU model each job
lands on. Otherwise it is not met. This is the primary verdict, and
nothing below changes it.

## The harness (unchanged)

`../2026-12-22-fill-500k/job.sh`, run as it is, and
`../2026-12-22-fill-500k/score.py`, called as it is by `score.py` in this
directory. So the rounds, the alternating order, the noise floor, the
pairs, merge rules 1 and 2, and the rules for failed and partial jobs are
Dec 22's, including its addendum. `score.py` here sets only what this
prediction sets: B, C, the ranges of P1 to P7, P8, and the secondary
claim. `scripts/test_fill500k_retry_score.py` tests it.

## The change (C)

Two changes to the memtable insert, both inside the single-writer
skiplist main has. Neither is the Dec 22 change (concurrent inserts with
a per-level CAS), which is not on this branch.

1. **Batched insert** (70db451). The leader of a write group links the
   group's keys with their searches run in step, up to 8 at a time, each
   key asking for its next node a round before it reads it, so the cache
   misses of one group overlap.
2. **Insert hints** (5fb5a9a). A writer finds where each of its keys goes
   (the last node before the key at every level) on its own thread,
   before it queues. The leader links a hinted key from there, stepping
   forward past anything that landed since, and does no search of its
   own. A hint made for another memtable is ignored. Writes of more than
   4 keys queue without hints, and a simulated run makes none.

The list they build is the list `insert` builds, node heights included.

**C** is the head of PR `claude/fill-500k-hint` that the verifier
clears, and every scored job is dispatched at that full SHA and passed to
`score.py --commit`. Its engine source (`src/`, `Cargo.toml`,
`Cargo.lock`) must equal that of the commit this file is first pushed in;
a later head may add tests, documentation or files under `results/` only.
**B** is main a70ddcdd0a77807340b192a0465fbd395a40b035, passed as B_SHA.
C's branch starts from that commit, so the two builds differ only by the
change. PR 193 (the compaction pick default) is in neither.

## What was looked at first (exploratory, not scored)

Twelve runs of the same `job.sh` with ROUNDS=4 TROUNDS=2, each comparing
one candidate with the build before it. The rows are in `explore/`, and
`python3 -I explore/table.py` prints every figure below. These were all
seen before this prediction was written. None is a scored result.

| Candidate (C over B) | Runs | fillrandom, C/B per round | fillseq, C/B per round | Kept |
| --- | --- | --- | --- | --- |
| batched insert over main | 2 | 1.19 to 1.28 | 0.97 to 1.06 | yes |
| insert hints over batched insert | 2 | 1.03 to 1.08 | 1.02 to 1.09 | yes |
| WAL written by a helper thread, over batched insert | 3 | 0.94 to 1.13 | 0.94 to 1.18 | no |
| leader keeps the lock for the next group, over batched insert | 3 | 0.92 to 1.04 | 1.04 to 1.17 | no |
| the same, only with 4 or more writes queued | 2 | 0.96 to 1.09 | 0.94 to 1.05 | no |

- **Rates.** With the batched insert, fillrandom's median was 405,676 on
  an AMD EPYC 7763 and 406,312 on an Intel Xeon Platinum 8573C (main:
  319,507 and 329,778 in the same jobs). As the base of the later runs it
  was 379,161 to 464,940 on three 8573C runners, 383,375 to 416,455 on
  two EPYC 9V74 and 393,114 on a 7763, 473,753 on a Xeon 6973P-C, and
  525,874 to 579,926 on three Xeon 6975P-C. With hints on top it was
  401,866 (9V74) and 415,705 (7763). No run of the kept change has been
  made on an 8573C, a 6973P-C or a 6975P-C.
- **The lock.** The writer lock is held 2.28 to 2.63 µs per write on
  main, 1.76 to 1.94 with the batched insert in the same jobs, and 1.09
  to 1.10 with hints. Of that the memtable is 1.57 to 1.79, then 1.05 to
  1.15, then 0.34 to 0.36. Groups hold 4.3 to 4.6 writes throughout.
- **Why hints gain so little.** They took the lock from held 71% to 72%
  of the run to 44% to 45%, and the rate rose 3% to 8%. The 4 vCPUs are
  full either way (3.75 to 3.87 busy). The client threads use 7.2 to 7.6
  µs of CPU per write with hints, of which 1.1 is under the lock; flush
  and compaction use another 2.1. Dec 22's profile of main had 54% to
  57% of all samples under `sched_yield`, the handoff's spin. So the rate
  is set by CPU per write on a full machine, not by the serial section,
  and shortening the serial section further will not reach the bar.
- **The two handoff changes** made groups smaller (2.6 to 2.7 writes with
  the leader keeping the lock, 3.9 to 4.1 with the threshold) and did not
  raise fillrandom. They are on branch `claude/fill-500k-cont` only.
- **The WAL helper** gained 5% to 13% on two runners and nothing on a
  third, lost 5% to 6% on fillseq on one, and its failure path is not
  tested. It is on `claude/fill-500k-batch` only.

## How it is scored

- **Jobs.** 6 jobs of `../2026-12-22-fill-500k/job.sh` at C, with
  `B_SHA=a70ddcdd0a77807340b192a0465fbd395a40b035` and the defaults
  (ROUNDS=6, TROUNDS=2), through `offload -L` (ubuntu-latest), timeout 45
  minutes, at most 2 in flight. Every job that returns counts, whatever
  CPU it lands on. A job that never ran, or was cancelled by the
  infrastructure before its runs started, is replaced by one new
  dispatch, and both are named in the outcome. A job that ran is never
  replaced or dropped.
- **One set.** There is one set of 6 scored jobs. If the row is missed, a
  later change needs its own prediction.
- **Exploratory runs at C's code.** Every job at C's engine code run
  before the first scored dispatch is exploratory and is listed in the
  outcome. So far: offload 51659070035 and 51659846450 (the hints runs
  above, at 5fb5a9a).

## Verdicts

1. **The row** (primary): as stated above. Expected: **not met**.
2. **C merges** if merge rules 1 and 2 of Dec 22 hold in every job and
   both orders (fillrandom's ratio at least 1 + the job's noise floor;
   fillseq's at least 1 − it), and both gates below pass. Expected: it
   merges. C can merge without meeting the row.
3. **Secondary claim, a narrower scope.** C's fillrandom median is at
   least 500,000 in every job that lands on an Intel Xeon 6975P-C (the
   CPU model as `lscpu` names it; the 6973P-C is a different model and is
   not in scope). It is reported only in these words: "met on Intel Xeon
   6975P-C runners (n of 6 jobs)", "not met on Intel Xeon 6975P-C
   runners", or "not tested: no job landed on an Intel Xeon 6975P-C". It
   never makes the row met, and the README's row keeps its verdict from 1
   alone. Expected: met if any job lands there; 3 of the 12 exploratory
   jobs did.

## Gates, before merge

- **G1.** The full CI suite on the PR, green on all four jobs, at the
  merge head.
- **G2.** The memtable's unit tests under Miri with strict provenance
  (`STEPS=miri bash results/fillbench/2026-12-22-fill-500k/checks-job.sh`
  on an offload runner, at C's engine code): exit 0.

Hand mutants of the hint code were run before this file was pushed and
are listed in the PR; they are not a gate.

## Predictions (C / B unless stated; per job and order)

| # | Quantity | Range |
| --- | --- | --- |
| P1 | fillrandom writes/s | 1.18 to 1.45 |
| P2 | writer lock held per write (timed fillrandom) | 0.35 to 0.55 |
| P3 | records per group (timed fillrandom) | 0.90 to 1.05 |
| P4 | memtable time under the lock per record (timed fillrandom) | 0.14 to 0.30 |
| P5 | process CPU per write (fillrandom) | 0.68 to 0.88 |
| P6 | fillseq writes/s | 0.95 to 1.20 |
| P7 | jobs whose C fillrandom median is at least 500k | 0 to 3 of the 6 |
| P8 | the lowest of the 6 jobs' C fillrandom medians | 385,000 to 430,000 writes/s |

The fields are Dec 22's (its addendum, "The fields behind P2 to P5"). P4
is `engine_stats.wp_mem_ns / records`: in C that is the linking only,
because a hinted key's search runs on its writer's thread before it
queues and is not inside any timer. P1 to P6 hold if inside the range in
all 12 job-and-order cells; P7 counts jobs; P8 is one number.

Where the ranges come from: P1 is the two steps' ranges multiplied (1.23
to 1.38) and widened, since the steps were never measured together
against main. P7 and P8 depend on which CPU models the six jobs get. In
the 12 exploratory jobs the models were 8573C (4), 6975P-C (3), EPYC 7763
(2), EPYC 9V74 (2) and 6973P-C (1). The row needs all six jobs on models
where C reaches 500k, and on the two EPYC models and at least some 8573C
runners it is expected at 400k to 490k.

## Guide to a miss of the predictions

- **P1 below 1.18 with P2 and P4 inside.** The serial section shrank as
  expected and the rate did not follow, more strongly than in the
  exploration: CPU per write on a full machine is the limit (read P5).
- **P6 below 0.95.** Hints cost fillseq something the two exploratory
  runs did not show. That blocks the merge by rule 2.
- **P7 above 3.** The runner pool was faster than the exploration's, or C
  is faster on 8573C runners than the batched insert's runs suggest. The
  row is still met only if all six are at the bar.
- **A noise floor above the gain.** Dec 22's floors were 3.0% to 17.2%.
  With P1 near its low end and a floor near that high end, rule 1 fails
  in that job and C does not merge, by the rule as written.

## Addendum, 2026-12-24 21:43Z (before any scored job)

Two figures about the WAL helper are corrected. The verifier found them
when it recomputed the exploration from `explore/`. The helper is a
candidate that was not kept, and no verdict, gate or prediction above
uses either figure.

- The table's fillrandom range for it, "0.94 to 1.13", is 0.94 to 1.12:
  the top ratio is 1.1248. `explore/tables.md` shows it as 1.125, and the
  text rounded that a second time.
- "gained 5% to 13% on two runners" is 4.5% to 12.5% per round (4.45% to
  12.48%).

Nothing else changes.

## Addendum, 2026-12-24 23:52Z (after the six scored jobs; nothing above is changed)

One sentence of the exploration is narrower than it reads. The verifier
found it in its pre-dispatch pass, and it is recorded here once the jobs
have returned.

- "No run of the kept change has been made on an 8573C, a 6973P-C or a
  6975P-C" is true of the hints step only. The batched insert, which is
  the other half of the kept change, had run on all three models, as the
  same paragraph says (379,161 to 464,940 on three 8573C runners,
  473,753 on a 6973P-C, 525,874 to 579,926 on three 6975P-C). No verdict,
  gate, range or rule above uses the sentence.

The outcome is in `outcome.md`.
