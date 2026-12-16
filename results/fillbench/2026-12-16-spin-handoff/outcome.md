# Outcome: spin, then park, in the group-commit handoff (Dec 16)

The prediction (`prediction.md`), the job and the summary script were
pushed at 236889b (04:04:24Z) before any code for the change existed.
The change, 6138615, reached the branch after it. The three A/B jobs
were dispatched at 6138615 at 04:58:11Z.

**Result.** The change merges by its rule. On all three runners, in both
run orders, this engine's fill is faster with it:

- fillrandom: 1.446 to 1.671 times B's writes/s (medians per order;
  single rounds 1.377 to 1.689);
- fillseq: 1.472 to 1.938 times B's writes/s (medians per order; single
  rounds 1.462 to 1.952).

Every gain is larger than its job's fill noise floor (14.1, 10.7 and
1.7%). All four gates hold.

The gain is far larger than predicted (1.05 to 1.30 for fillrandom,
1.05 to 1.40 for fillseq). Most other predictions missed too, nearly
all in the same direction: the change did more than the prediction
said it would.

## Jobs

| Job | Offload run | CPU (4 vCPU)       | Fill noise floor | Job exit code |
| --- | ----------- | ------------------ | ---------------- | ------------- |
| 1   | 49722489223 | AMD EPYC 9V45      | 14.1%            | 0             |
| 2   | 49722505757 | Intel Xeon 6975P-C | 10.7%            | 0             |
| 3   | 49722521188 | AMD EPYC 7763      | 1.7%             | 0             |

Each job built B (542ae64) and C (6138615) on its runner and ran C's
tests:

- write-path timing and `handoff` tests: 8 passed;
- `tests/crash_recovery.rs`: 5 passed;
- `tests/db_basic.rs`: 6 passed.

Every one of the 24 runs per job exited 0 and verified its 4M rows, with
16 flushes in every run.

Job 1's floor comes from B's own fillrandom runs in the C-first rounds,
259.9k to 299.2k writes/s. C's runs on that runner were 414.3k to 458.0k.

The runners are not the CPUs of the baseline table in the prediction
(two Xeon 8370C and a 6975P-C). The predictions are ratios, and B was
measured again on each runner.

## Figures

C / B, paired within a round, median over the rounds of each order (B
first / C first). R and S are writes/s. The rest are per write in the
timed fillrandom runs:

- serial is the time the writer lock is held;
- gap is wall minus serial;
- wake is the leader handing out results after it releases the lock.

| Job | R fillrandom  | S fillseq     | wall          | serial        | gap           |
| --- | ------------- | ------------- | ------------- | ------------- | ------------- |
| 1   | 1.446 / 1.572 | 1.762 / 1.762 | 0.613 / 0.713 | 0.654 / 0.801 | 0.505 / 0.514 |
| 2   | 1.625 / 1.581 | 1.472 / 1.481 | 0.616 / 0.632 | 0.698 / 0.720 | 0.374 / 0.374 |
| 3   | 1.656 / 1.671 | 1.938 / 1.912 | 0.584 / 0.605 | 0.651 / 0.681 | 0.431 / 0.435 |

| Job | wake          | WAL           | mem           | CPU           | records per group |
| --- | ------------- | ------------- | ------------- | ------------- | ----------------- |
| 1   | 0.025 / 0.024 | 0.653 / 0.796 | 0.727 / 0.896 | 0.920 / 1.014 | 1.482 / 1.541     |
| 2   | 0.042 / 0.044 | 0.600 / 0.618 | 0.773 / 0.802 | 1.012 / 1.033 | 1.409 / 1.427     |
| 3   | 0.019 / 0.021 | 0.575 / 0.576 | 0.786 / 0.837 | 0.874 / 0.904 | 1.565 / 1.552     |

C's own shares (median of its timed runs per order):

| Job | gap share of wall | followers that saw the result spinning | leaders that took the lock spinning |
| --- | ----------------- | -------------------------------------- | ----------------------------------- |
| 1   | 0.227 / 0.221     | 0.997 / 0.996                          | 0.999 / 0.999                       |
| 2   | 0.154 / 0.152     | 0.996 / 0.996                          | 0.999 / 0.999                       |
| 3   | 0.225 / 0.221     | 0.998 / 0.997                          | 0.999 / 0.999                       |

Per write, all timed rounds (B to C): wall 3829 to 2405, 4179 to 2588
and 5149 to 3048 ns on jobs 1 to 3; wake 2498 to 61, 1794 to 78 and
3676 to 74 ns.

## What was measured

Almost no wait parks any more: in each order's median run, 99.6% or
more of followers saw their result while spinning, and 99.9% of leaders
took the writer lock while spinning (in every single run, 99.52% or more
of followers and 99.84% or more of leaders). So the leader's wake step, a futex wake per follower in B,
almost disappears: 0.019 to 0.044 of B's time per write. The gap
between groups halves (0.374 to 0.514 of B's).

The prediction expected the serial section to stay about the same. It
fell to 0.651 to 0.801 of B's per write, because groups grew: per run,
B's timed fillrandom groups held 2.83 to 3.19 records and C's 4.27 to
4.64. Each group's WAL write and lock handling is shared by more writes
(WAL time per write 0.575 to 0.796 of B's). The memtable inserts also
took less time per write (0.727 to 0.896); no run separates why.

**The cost is CPU, as busy cores, not as CPU per write.** Process CPU per
write was 0.874 to 1.033 of B's, not the predicted 1.10 to 1.80: the
spinning costs about what B's parks and futex wakes did. But C keeps
the machine busier. Process CPU over wall time on 4 vCPUs was 0.93,
0.94 and 0.96 for C against 0.63, 0.57 and 0.64 for B (medians of the
timed runs, jobs 1 to 3). The idle cores B left are now spent spinning.

## Predictions, scored

Each job and order on its own; a test checks every verdict against
`scored.json`.

| #   | Prediction                 | Range        | Measured         | Held                                |
| --- | -------------------------- | ------------ | ---------------- | ----------------------------------- |
| 1   | R writes/s, C/B            | 1.05 to 1.30 | 1.446 to 1.671   | no, above it on every job and order |
| 2   | gap per write, C/B         | 0.30 to 0.80 | 0.374 to 0.514   | yes, on every job and order         |
| 3   | gap share of wall, C       | 0.08 to 0.22 | 0.152 to 0.227   | job 2 only                          |
| 4   | wake per write, C/B        | 0.10 to 0.50 | 0.019 to 0.044   | no, below it on every job and order |
| 5   | serial per write, C/B      | 0.90 to 1.20 | 0.651 to 0.801   | no, below it on every job and order |
| 6   | process CPU per write, C/B | 1.10 to 1.80 | 0.874 to 1.033   | no, below it on every job and order |
| 7   | records per group, C/B     | 0.80 to 1.25 | 1.409 to 1.565   | no, above it on every job and order |
| 8   | S writes/s, C/B            | 1.05 to 1.40 | 1.472 to 1.938   | no, above it on every job and order |
| 9   | follower spin share, C     | 0.50 to 1.00 | 0.996 to 0.998   | yes, on every job and order         |
| 10  | leader spin share, C       | 0.70 to 1.00 | 0.999 to 0.999   | yes, on every job and order         |
| 11  | fill noise floor under 9%  |              | 14.1, 10.7, 1.7% | job 3 only                          |

The prediction modelled the change as removing the handoff's wake-up
cost and nothing else. It missed that faster handoffs let more writers
queue behind each leader, so groups grew. That growth is where most of
the serial section's saving comes from.

## Gates

| Gate | What                                                      | Scored | Note                                                  |
| ---- | --------------------------------------------------------- | ------ | ----------------------------------------------------- |
| G1   | C's timing, handoff, crash and basic tests on each runner | holds  | 8, 5 and 6 passed on all three                        |
| G2   | simulator scenarios and its negative controls (Mac)       | holds  | 400 of 400 seeds clean each; all four controls caught |
| G3   | the spin path's negative control (Mac)                    | holds  | caught in 8 of 10 runs in each of two tests           |
| G4   | every A/B run exits 0, rows verified                      | holds  | 24 of 24 runs per job                                 |

G2 and G3 ran on the Mac, on the working tree just before 6138615 was
committed. Its `src/` was the same, and the logs are in `mac/`, read by
the scorer through `local-checks.json`.

- **G2.** The engine and group-commit scenarios were clean over seeds 1
  to 400. The simulator's four negative controls were each caught,
  failing in 14, 31, 10 and 10 of 200 seeds. The spin is off under the
  simulation, so G2 shows only that the park path is B's; it does not
  test the spin.
- **G3.** With `RKV_BREAK=handoff-ready-before-result` the leader sets
  `ready` before it stores the result. The many-writers test then failed
  in 8 of 10 runs at a 30 s budget and 8 of 10 at the default 50 µs,
  each time on "a follower saw ready with no result". The same build
  passed 3 of 3 runs without the break.

The new `handoff_with_no_spin_parks_after_one_check` test checks once
before parking. The prediction's "every wait parks" at budget 0 is not
quite what it does, since a result already there is taken.

No linearizability campaign was run, as the prediction said: what a
write acknowledges, and when, does not change.

## Merge rule

Met. All four gates hold. On every job and in both orders, R's C/B is
above 1 by more than the job's fill floor; the smallest margin is job 1,
B first: 1.446 against 14.1%. S's C/B is above 1 everywhere.

## Limits

Mixed reads and writes and synced writes were measured after this
outcome, as a merge gate: `outcome-reads.md`.

- One configuration: 8 client threads on 4 vCPUs, 100-byte values, no
  sync. Not measured:
  - fewer or more writer threads, or more cores;
  - synced writes, where a group waits on fsync, far longer than the
    50 µs budget, so followers would spin it out and then park;
  - mixed reads and writes, where readers share the cores the spinners
    keep busy.
- The cost is busy cores: about 0.93 to 0.96 of 4 vCPUs against 0.57
  to 0.64. On a machine with other work, the spin takes CPU from it.
- One budget (50 µs) was tested. `Options::handoff_spin` can be set to
  zero to park at once.
- Three runner CPUs; none is the Mac or the 8370C of the baseline table.
- The fills are this engine's own A/B. RocksDB was not part of these
  runs.
