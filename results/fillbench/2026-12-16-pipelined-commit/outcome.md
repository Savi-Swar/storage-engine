# Outcome: pipelined commit, memtable inserts outside the writer lock (Dec 16)

The prediction (`prediction.md`), the job, the checks job and the
summary script were pushed at 02380bf before any code for the change
existed. The change, 9051401, reached the branch at 01:22:46Z. The
three A/B jobs and the two checks jobs (Miri; loom and the stress
control) were dispatched at 9051401 from 01:22:54Z, and the campaign
branch was pushed at the same commit at 01:23:45Z. The checks and the
campaign ran alongside the A/B jobs, not before them.

**Result.** The change does not merge. It made this engine slower on
every cell, on all three runners, in both run orders:

- fillrandom ran at 0.424 to 0.708 of B's writes/s (medians per
  order; single rounds 0.414 to 0.722);
- fillseq ran at 0.265 to 0.440 of B's writes/s (medians per order;
  single rounds 0.261 to 0.459).

The correctness side held where it ran:

- C's tests passed on all three runners.
- loom passed every model.
- The 1 h linearizability campaign over the new write path found no
  anomaly and caught its negative control.

Two checks failed for reasons in my test and job script (see "Gates"):
Miri failed one of my tests, so G2 is scored as failed, and the stress
test's negative control never ran on a runner. The code is reverted on this branch; 9051401
keeps it.

**What was measured (prediction 3, the gap).** The lock is held for
less time per write, as predicted: the serial section fell to 0.381 to
0.505 of B's (medians per order). Groups fell to about a third of their
size: per run, B's timed fillrandom groups held 3.03 to 3.73 records
and C's 1.17 to 1.28. The gap between groups grew 3.5 to 6.4 times per
write. That is the "handoff is the limit" reading in the prediction's
guide to a miss, and its CPU reading holds too (CPU per write 1.405 to
2.093 times B's).

The gap is time the writer lock is not held. C was no more idle than
B: both used about half to two thirds of the four vCPUs. Process CPU
over wall time on 4 vCPUs was 0.54, 0.68 and 0.56 for C against
0.55, 0.58 and 0.49 for B (medians of the timed runs, jobs 1 to 3). Per
group, C's wall time was shorter than B's (13.7 against 19.2, 6.3
against 12.7 and 15.3 against 32.2 µs), but not by as much as the
groups shrank, so the time per write rose.

**Why, as a hypothesis (not separated by any run).** B, too, takes the
lock and writes one WAL record per group. What C adds per group is a
wait, on a condition variable, until the group before it has published,
and its followers are woken only after that. That wait may be what
keeps groups small and costs the extra CPU (sleeps and wake-ups), but
no run timed the publish wait on its own.

## Jobs

| Job | Offload run | CPU (4 vCPU)              | Fill noise floor | Job exit code |
| --- | ----------- | ------------------------- | ---------------- | ------------- |
| 1   | 49692223704 | Intel Xeon Platinum 8370C | 7.6%             | 0             |
| 2   | 49692243281 | Intel Xeon 6975P-C        | 8.7%             | 0             |
| 3   | 49692262984 | Intel Xeon Platinum 8370C | 7.4%             | 0             |

Each job did the following:

- built B (7fc9180) and C (9051401) on its runner;
- ran C's memtable, write-path timing and `pipelined` tests;
- ran C's crash tests, including the new WAL-prefix check.

All of them passed. Every one of the 24 runs per job exited 0 and
verified its 4M rows, with 16 flushes in every run. Two jobs ran on an
8370C, a CPU the Dec 15 baseline did not have, and the two differ 1.6
times on B itself: B's fillrandom runs were 178.1k to 195.4k writes/s
on job 1 and 115.9k to 119.6k on job 3 (252.2k to 275.3k on job 2).

The prediction also expected C's fillrandom at about 230k to 420k
writes/s. That was not a scored prediction; C's fillrandom runs were
75.2k to 191.1k.

## Figures

C / B, paired within a round, median over the rounds of each order (B
first / C first). R and S are writes/s. The rest are per write in the
timed fillrandom runs: serial is the time the writer lock is held, and
gap is wall minus serial.

| Job | R fillrandom  | S fillseq     | serial        | gap           | WAL           |
| --- | ------------- | ------------- | ------------- | ------------- | ------------- |
| 1   | 0.424 / 0.438 | 0.265 / 0.266 | 0.505 / 0.505 | 6.377 / 6.380 | 2.095 / 2.087 |
| 2   | 0.704 / 0.708 | 0.440 / 0.428 | 0.384 / 0.389 | 3.546 / 3.562 | 1.471 / 1.465 |
| 3   | 0.654 / 0.640 | 0.374 / 0.370 | 0.381 / 0.404 | 5.053 / 5.198 | 1.783 / 1.864 |

| Job | mem           | CPU           | records per group | wall          |
| --- | ------------- | ------------- | ----------------- | ------------- |
| 1   | 1.199 / 1.221 | 2.080 / 2.093 | 0.336 / 0.335     | 2.133 / 2.139 |
| 2   | 0.956 / 0.907 | 1.405 / 1.411 | 0.417 / 0.417     | 1.191 / 1.208 |
| 3   | 1.081 / 1.171 | 1.650 / 1.725 | 0.332 / 0.333     | 1.429 / 1.515 |

The concurrent skiplist itself cost about what the locked one did: the
memtable inserts were 0.907 to 1.221 of B's time per write. That is
inside prediction 5's range, so the inserts are not where the time went.

## Predictions, scored

Each job and order on its own; a test checks every verdict against
`scored.json`.

| #   | Prediction (C / B)         | Range        | Held                           |
| --- | -------------------------- | ------------ | ------------------------------ |
| 1   | R writes/s                 | 1.15 to 1.60 | no, on every job and order     |
| 2   | serial per write           | 0.30 to 0.60 | yes, on every job and order    |
| 3   | gap per write              | 1.00 to 2.00 | no, on every job and order     |
| 4   | WAL per write              | 0.85 to 1.25 | no, on every job and order     |
| 5   | memtable inserts per write | 0.90 to 1.50 | yes, on every job and order    |
| 6   | process CPU per write      | 0.80 to 1.15 | no, on every job and order     |
| 7   | records per group          | 0.55 to 1.10 | no, on every job and order     |
| 8   | S writes/s                 | 0.90 to 1.40 | no, on every job and order     |
| 9   | fill noise floor under 8%  |              | jobs 1 and 3; not job 2 (8.7%) |

## Gates

| Gate | What                                     | Scored | Note                                               |
| ---- | ---------------------------------------- | ------ | -------------------------------------------------- |
| G1   | C's tests on every A/B runner            | holds  | memtable, timing, `pipelined` and crash tests      |
| G2   | Miri on the memtable's tests             | fails  | 8 of 9 passed; the failure is my test's tolerance  |
| G3   | loom, at most 3 preemptions              | holds  | 4 of 4 models, incl. the out-of-order control      |
| -    | stress test's negative control on runner | fails  | did not run: a bug in `checks-job.sh`              |
| G4   | 1 h linear-skew campaign at 9051401      | holds  | 6 chunks, no anomaly, `local-reads` control caught |
| G5   | every A/B run exits 0, rows verified     | holds  | 24 of 24 runs per job                              |

**G2.** Miri (run 49692282152) reported no undefined behaviour or data
race in the 9 memtable tests it ran, the two concurrent-insert tests
among them. Its leak check is not shown to have run: the test binary
exited through a failing test, likely skipping Miri's leak check after
an explicit exit (from a recollection of Miri's source; not checked by
a run). One test failed:
`pipelined_heights_follow_the_branching_factor`. Under Miri it draws
only 4,000 heights and expects each of P(height ≥ 2, 3, 4) within 10%.
It counted 71 nodes at height 4 or more, where 62.5 were expected.
The heights are a fixed function of the sequence number and the
memtable's salt, so this count is the same in every run of the test,
under Miri or not.

At that count, 10% is about one standard deviation, so the tolerance
was too tight for Miri's sample size. Nothing in the skiplist was at
fault. The gate is scored as failed, as the rule reads it.

**The stress negative control.** On the runner (run 49692301464) it
never ran. `step` runs its command through `timeout`, which cannot
call a shell function, so it ran the system's `nc` (netcat) instead of
the script's `nc` function and exited 1. Run on the Mac before the
push, the control was caught: with `RKV_BREAK=publish-out-of-order`
the stress test failed in 4 of 8 runs across its two versions (1 of 3
with full-scan readers alone, 3 of 5 with the point-read readers
added), each time with a snapshot holding fewer records than its
sequence number. Only the 5 runs of the final version kept their logs
(`mac/stress-nc-1.txt` to `-5.txt`: runs 2, 3 and 4 failed); the 3
runs of the first version were overwritten. The verifier ran the same
control at 9051401 on the Mac (the checks-job.sh command, release,
`--features negative-controls`) while another job used the CPU, and it
was caught in 2 of 10 runs, with 3 of 3 passes without the break.

So a broken publish is caught in only 2 of 10 to 3 of 5 runs, and one
passing run of the stress test per runner (G1) says little about
groups in flight together. The claim that publishing in order is safe
rests on loom's ordering models (G3), not on G1.

The stress test has 4 point-read readers and 2 full-scan readers, not
the 4 readers the prediction describes. The point-read readers were
added because the full-scan readers alone rarely caught the broken
publish.

**G3.** loom found a lost wakeup in the first version of the publish
protocol, on the Mac, before anything ran on a runner. That version
skipped the notify when it counted no waiters, which needs a SeqCst
store-load pair to be safe. In the version measured here, the
publisher always notifies under the lock.

**G4.** The campaign (run 49692353832, summary in
`results/evidence/campaigns/pipelined-1h-linear-skew/`) ran 1.0 h of
client load in 6 chunks of 600 s, with 2,011 nemesis events,
recoveries included. The 1,110 faults among them were 242 kills, 236
partitions, 221 pauses, 209 clock steps and 202 disk stalls. It
had no anomalous, failed, unknown or invalid chunk and no killed job.
Its negative-control chunk was not linearizable, so it was caught.

The replicated server applies writes from one thread per shard, so the
campaign mostly ran one group at a time. It shows that the new
acknowledgement timing kept zero loss and linearizability. It does not
test groups in flight together; those were covered by the stress, crash
and loom checks.

## Merge rule

Not met, on the throughput part alone. On every job and in both
orders:

- R's C/B is below 1, not above it by more than the floor;
- S's C/B is below 1 by far more than the floor;
- G2 is scored as failed (above).

The change is reverted on this branch: `src/`, `tests/` and the Cargo
files are back to 02380bf's, which is main 7fc9180's. 9051401 keeps
the code, the loom models and the tests.

## What would have to change

Not measured; for a next prediction, if one is made. Moving the inserts
out of the lock worked: they left it, and the lock is held half as long
per write. What is measured is that groups became a third the size
(so 1.5 to 2.1 times the WAL time per write) at a per-group cost that
fell less. The hypothesis above, that the ordered publish wait causes
it, is untested; a run that times the wait on its own would test it.

If it holds, two designs avoid the per-group sleep, and either would
be its own change with its own prediction:

- whichever group finishes last publishes for every finished group
  before it;
- each waiter spins or yields briefly before blocking.

Neither has been built or measured here.

## Job script errors found after the runs

- `checks-job.sh`, as pushed with the prediction, ran loom with
  `--cfg loom`; the code uses `--cfg lsm_loom`. This was fixed in
  9051401, before the runs.
- After the prediction, 9051401 also gave `checks-job.sh` the `STEPS`
  split (to run Miri on one runner and loom with the stress control
  on another) and the stress-control step itself.
- That step (a function called through `timeout`) is wrong in the
  committed script. It is kept as run.
