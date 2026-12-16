# Prediction: synced followers skip the handoff spin (Dec 16)

Written before the code was run on any runner and before any job was
dispatched.

## Why

The spin handoff (`../2026-12-16-spin-handoff/outcome-reads.md`) made
synced writes (`SyncPolicy::Always`, an fsync per write group) cost 3.030
to 3.262 times the CPU per write of the build before it, on three runner
jobs. A synced group holds the writer lock through its fsync, far longer
than the 50 µs budget, so nearly every follower spun the whole budget and
then parked: at most 0.023% of synced followers saw their result while
spinning (medians per order). The leader's spin for the writer lock did
pay off: 34% to 48% of synced leaders took the lock while spinning, and
on the two Xeon 6975P-C jobs synced writes/s rose 1.240 to 1.258 times
(medians per order).

## The change

`Db::follower_spin` (`src/db.rs`): with `SyncPolicy::Always` a follower's
spin budget is zero, so it checks once for its result and parks. The next
leader still spins up to `handoff_spin` (50 µs) for the writer lock.
Unsynced writes are unchanged.

Tests (`handoff` in `src/db.rs`):

- the follower budget is zero when synced and 50 µs otherwise;
- 8 synced writers with a 30 s budget: at least 90% of followers park, and
  no leader parks, so leaders still spin.

With `RKV_BREAK=sync-follower-spins` (feature `negative-controls`),
synced followers spin as before, and both tests fail. That was run on
the laptop before this prediction was written.

## What is run

`job.sh`, on 3 runner jobs (4 vCPUs each). Three engines, all built on
the same runner from this branch's harness file (`src/bin/ycsb.rs`):

| Engine | Build                                                                  |
| ------ | ---------------------------------------------------------------------- |
| B      | main at a886abb: every waiting follower spins up to 50 µs              |
| C      | this branch: synced followers do not spin                              |
| P      | 542ae64, the build before the spin handoff: nothing spins              |

The job checks that B differs from C only in `src/db.rs`, and P only in
`src/db.rs`, `src/rt.rs` and the harness.

| Cell | Workload                                                            | Engines |
| ---- | ------------------------------------------------------------------- | ------- |
| Y    | fillrandom with `--sync`, 50,000 records of 100 B, write path timed | B, C, P |
| R    | fillrandom, unsynced, as published (4M records of 100 B)            | B, C    |
| S    | fillseq, unsynced, as published                                     | B, C    |

Y is the synced cell of the spin handoff's read and synced A/B,
unchanged. 8 client threads and seed 1 everywhere.

6 rounds, each running the engines in one of the 6 orders of B, C and P,
every order once. B runs before C in 3 rounds and after it in 3, and so
does P against C. Ratios are paired within a round, and the median per
order of each pair is scored on each job separately.

## Noise floors, per job

- **ops floor:** the widest spread, (max − min) / median, of one engine's
  writes/s over the 3 runs of one order of one pair, over all three cells.
- **CPU floor:** the same spread of Y's process CPU per write.

## Predictions

| #   | Measure                                        | Range        |
| --- | ---------------------------------------------- | ------------ |
| Q1  | Y process CPU per write, C/B                   | 0.35 to 0.55 |
| Q2  | Y process CPU per write, C/P                   | 1.10 to 1.70 |
| Q3  | Y writes/s, C/B                                | 0.85 to 1.05 |
| Q4  | Y writes/s, C/P                                | 0.95 to 1.30 |
| Q5  | Y follower spin share, C                       | 0 to 0.001   |
| Q6  | Y leader spin share, C                         | 0.30 to 0.55 |
| Q7  | R and S writes/s, C/B                          | 0.95 to 1.05 |
| Q8  | ops floor, each job                            | under 20%    |
| Q9  | CPU floor, each job                            | under 10%    |

The reasoning behind each:

- **Q1 and Q2.** In the earlier A/B a synced group had 4.45 to 4.49
  writes, so about 3.5 followers and one next leader waited on each fsync.
  If spin CPU follows spin time, the followers' share of the spin was
  about 3.5 × 50 µs against the leader's 50 µs at most, cut short the 34%
  to 48% of times it took the lock: roughly five sixths of the extra CPU.
  Removing it leaves C at P's CPU plus the leader's sixth: about 1.3 times
  P and about 0.43 times B. Control's expectation was about 1.0 times P;
  mine is higher because the leader's spin stays.
- **Q3 and Q4.** The leader's spin is what spared leaders a wake-up after
  the fsync, and it stays, so C should keep most of B's gain over P. A
  risk: spinning followers kept the runner's vCPUs busy, and an idle vCPU
  can be slower to wake, so some of B's gain on the Xeon may go with them.
  Hence a range reaching below 1 for C/B.
- **Q5.** A follower's one check comes right after it queues, before its
  group's fsync can be done.
- **Q6.** The leader's spin is unchanged, so its share should match B's
  (0.34 to 0.48 in the earlier A/B).
- **Q7.** Unsynced writes run the same code in B and C.

## Merge rule

On every job and in both orders of the pair:

- Y's CPU per write, C/B, at most 1 − that job's CPU floor (C cheaper
  beyond the noise);
- Y's writes/s, C/B, at least 1 − that job's ops floor;
- R's and S's writes/s, C/B, at least 1 − that job's ops floor;
- every run exits 0, and C's tests pass on the runner.

If Y's writes/s misses, synced followers keep the spin, and the outcome
says what it costs and buys. If only the unsynced cells miss, the code is
reread for a path it changed by mistake before anything else is run.

## Reading a miss

| What happens                    | Likely cause                                                           |
| ------------------------------- | ---------------------------------------------------------------------- |
| Q1 above 0.55                   | the next leader's spin costs more of the CPU than its share of the time |
| Q2 below 1.10                   | the leader's spin is cheap: yielding hands its core to other threads   |
| Q3 below 0.85                   | idle vCPUs wake slowly: spinning followers kept the fsync path fast    |
| Q7 outside its range            | noise, or a path that changed by mistake                               |
