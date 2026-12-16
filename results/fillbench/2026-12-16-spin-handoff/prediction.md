# Prediction: spin, then park, in the group-commit handoff (Dec 16)

Pushed before any code for the change exists. B is main 542ae64; C is
B plus the change below. The A/B is `job.sh` in this directory, summarised
by `scripts/spin_fill_table.py`.

## Why this change

Dec 15's write-path split found the gap between groups (the writer lock
idle) the second-largest part of a fillrandom write after the memtable
inserts: the next leader taking the lock, and client threads not yet
back. Dec 16's pipelined commit, which moved the inserts out of the lock,
made the fill slower and is not in the engine.

In B both waits of the handoff park at once, and so does every wake:

- the next leader blocks on the writer mutex (`parking_lot`, which spins
  only briefly before it parks);
- each follower parks on its condition variable as soon as it has
  queued;
- after it releases the lock, the leader wakes its followers one at a
  time with `notify_one`, each a futex wake of a parked thread.

B, per write (Dec 16 B arm, median of the timed fillrandom runs; the
engine code at 542ae64 is the same as at 7fc9180):

| measure (per write)      | 8370C, job 1 | 6975P-C, job 2 | 8370C, job 3 |
| ------------------------ | ------------ | -------------- | ------------ |
| wall, ns                 | 5504         | 4167           | 8662         |
| serial (lock held), ns   | 3980         | 3103           | 6720         |
| gap (wall - serial), ns  | 1524         | 1064           | 1943         |
| gap share of wall        | 0.278        | 0.257          | 0.227        |
| wake (after release), ns | 2638         | 1815           | 3061         |
| leader's lock wait, ns   | 4286         | 3019           | 7105         |
| process CPU, ns          | 12048        | 9585           | 16915        |
| records per group        | 3.49         | 3.05           | 3.72         |

## The change

A bounded spin, then the park B does now, on both waits:

- **Followers.** Each pending write gets a `ready` flag, set by the
  leader (Release) after it has stored the result under the result's
  mutex and before `notify_one`. A follower first spins for up to 50 µs,
  checking `ready` (Acquire) and calling `yield_now` between checks, and
  then parks exactly as B does. A follower that sees `ready` takes the
  result under the mutex and never parks, so the leader's `notify_one`
  finds no parked thread and makes no futex call.
- **The next leader.** It tries the writer lock in the same loop (a
  `try_lock`, then `yield_now`) for up to 50 µs, then blocks on it as B
  does.
- The spin lives in `rt` and is skipped under a simulation, which keeps
  scheduling every wait itself; there the code path is B's.
- New counters, counted only when the write path is timed:
  `hs_leader_spun` / `hs_leader_parked` (a leader took the lock while
  spinning, or blocked), and `hs_follower_spun` / `hs_follower_parked`
  (a follower's result came while it spun, or it parked).

The 50 µs budget is set from the table: a follower waits for the rest
of the group ahead of its leader and then its own group, about one to
two group times (serial times group size: 9.5 to 25 µs per group).
`yield_now` gives the core to a runnable thread when there is one: 8
client threads share 4 vCPUs. It is not tuned; one value is tested.

No unsafe code. The result is still set before it can be read, and a
follower still returns only with its result; only how it waits changes.

## Correctness gates (each must hold, or the change does not merge)

- G1, tests on each A/B runner: C's write-path timing and new `handoff`
  tests, `tests/crash_recovery.rs` (including the kill mid-group-commit
  test) and `tests/db_basic.rs` pass. The new tests:
  - many writers with the spin budget at 0 (every wait parks) and at a
    very large value (every wait spins), every write acknowledged and
    read back;
  - with the write path timed, the four counters add up: leaders equal
    groups, and leaders plus followers equal writes.
- G2, the simulator on the Mac: the engine and group-commit scenarios
  over seeds 1 to 400, and the simulator's negative controls still
  caught. The spin is off under the simulation, so this shows the park
  path is B's; it does not test the spin.
- G3, a negative control for the spin path, on the Mac: with
  `RKV_BREAK=handoff-ready-before-result` the leader sets `ready` before
  it stores the result. A follower that sees it finds no result, which
  the code treats as a bug and panics on. The new many-writers test must
  fail in at least 1 of 10 runs; the count is reported.
- G4: every A/B run exits 0 and verifies its 4,000,000 rows.

No linearizability campaign is run: what a write acknowledges, and
when, does not change.

## Throughput and parts (`job.sh`, 3 runners, 4 rounds each, both orders)

Cells: R fillrandom; Rt fillrandom with `--time-write-path`; S fillseq.
Each cell has 4M records of 100 B and 8 client threads. Ratios are C/B,
paired per round, with the median per order.

| #   | measure                         | predicted    | reasoning                                                      |
| --- | ------------------------------- | ------------ | -------------------------------------------------------------- |
| 1   | R writes/s, C/B                 | 1.05 to 1.30 | the gap shrinks; serial does not move much                     |
| 2   | gap per write (Rt), C/B         | 0.30 to 0.80 | the next leader takes the lock while spinning, not from a park |
| 3   | gap share of wall (Rt), C       | 0.08 to 0.22 | from B's 0.23 to 0.28                                          |
| 4   | wake per write (Rt), C/B        | 0.10 to 0.50 | most followers see `ready` while spinning: no futex wake       |
| 5   | serial per write (Rt), C/B      | 0.90 to 1.20 | the same work; spinning threads may take CPU from the leader   |
| 6   | process CPU per write (Rt), C/B | 1.10 to 1.80 | the cost of spinning on 4 vCPUs                                |
| 7   | records per group (Rt), C/B     | 0.80 to 1.25 | followers come back sooner; the serial section is the same     |
| 8   | S writes/s, C/B                 | 1.05 to 1.40 | the gap is fillseq's largest part                              |
| 9   | follower spin share (Rt), C     | 0.50 to 1.00 | most waits fit in 50 µs                                        |
| 10  | leader spin share (Rt), C       | 0.70 to 1.00 | a leader waits about one group time                            |
| 11  | fill noise floor                | under 9%     | Dec 16: 7.4 to 8.7%                                            |

**Reading a miss:**

- spin shares (9, 10) below range: the budget is too short for these
  waits; the change mostly adds spinning before the same parks.
- spin shares in range, gap (2) not down: the gap is not the handoff;
  it is client threads not yet back.
- gap down, R below 1.05: check serial (5) and CPU (6). If serial is
  above 1.20, the spinning threads took CPU from the leader.

## Merge rule

C merges only if all of these hold:

- G1 to G4 hold;
- on every job and in both orders, R's C/B is above 1 and its gain
  exceeds the job's fill noise floor;
- on every job and in both orders, S's C/B is not below 1 by more than
  the floor.

Predictions 2 to 11 are reported and scored, but they do not decide the
merge. If C does not merge, the outcome and the data are committed with
the change reverted, and the branch is kept.

## What I have seen already

Only the data above. No code for this change exists when this is pushed.
