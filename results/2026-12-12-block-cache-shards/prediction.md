# More block-cache shards, with the table cache on std: a merge run against main (prediction)

Written and pushed before any run of the runner below, smoke runs
included. Two candidates, both main plus two changes:

- The table cache's shards sit behind `std::sync::Mutex` (the change
  measured in `results/2026-12-12-table-cache-std/`).
- The block cache, still on `parking_lot`, gets one shard per MiB of
  capacity, never fewer than 16 (today's count, which small caches
  keep) and at most a cap: 64 in `s64`, 256 in `s256`. At the harness's
  256 MiB that is 64 shards of 4 MiB, or 256 shards of 1 MiB, against
  main's 16 of 16 MiB.

`s256` is `s64` with the cap changed. The commits are the `S64` and
`S256` lines of `runner/bcs.sh`; main is its `BASE` line.

## Why

In the table-cache run (one profile run per arm, Xeon 6975P-C), std's
Mutex cut the table cache's lock waits of 32 us or more from 3.74 to 0.56
per thousand operations, but the block cache's `parking_lot` waits rose
from 2.73 to 3.25, and the C read p99 did not move (1.05x). The working
idea is that a long wait needs two things: a thread holding a shard's
lock is preempted (8 client threads on runners with 4 CPUs), and another
thread wants that same shard meanwhile. Splitting the block cache into
more shards attacks the second without changing the lock type, so it
should cut the block cache's long waits without the E scan cost that
std's Mutex on the block cache showed (2.5x to 2.8x).

The keys are scrambled (FNV of the Zipfian rank), so shards share the
traffic evenly except for the hottest keys: the hottest key alone takes
6.5% of reads (Zipfian 0.99 over 1,000,000 keys). A shard holding a hot
block cannot be split further. Under the model that a shard's long waits
grow with the square of its share of the accesses, a simulation (20
hash seeds, 4 keys a block, `shardsim.py` below) gives:

| block shards | hottest shard's share of accesses | median shard's | sum of squared shares, against 16 shards |
| ------------ | --------------------------------- | -------------- | ---------------------------------------- |
| 16           | 0.123 (0.106 to 0.170)            | 0.055          | 1 (uniform traffic would give 1)         |
| 64           | 0.078 (0.074 to 0.101)            | 0.0125         | 0.32x (uniform: 0.25x)                   |
| 256          | 0.068 (0.067 to 0.070)            | 0.0028         | 0.155x (uniform: 0.0625x)                |

So under that model the block cache's long waits fall to about 0.32x
and 0.155x of a 16-shard cache's, not 0.25x and 0.0625x, and what is left
gathers on the hottest shard: its share of the block cache's long waits
goes from about 0.22 at 16 shards (0.17 to 0.38 over the seeds) to about
0.43 at 256 (0.41 to 0.44). That floor is the part of this prediction the
per-shard counts can check directly. The simulation's output is
`shardsim.txt`.

## Design

- Arms: `base` = main, `s64` and `s256`, each fetched and checked by SHA
  and built from its own checkout.
- YCSB A, B, C, D, E and F at 8 client threads, 1,000,000 records and
  operations, `--settle-l0-empty`, seed = round, 8 rounds. Each round runs
  C first, then E, A, B, D, F, the three arms per workload.
- Order by round: base s64 s256; s256 s64 base; base s256 s64; s64 s256
  base; s64 base s256; s256 base s64; base s64 s256; s256 s64 base. Main
  is first in round 1, and each arm comes before each other arm in
  exactly 4 of the 8 rounds.
- Class, from main's round-1 C read p99: tail at 80 us or more, no tail
  under 40, neither between. A dispatch that is not tail stops after
  round 1's C and is not scored.
- A tail dispatch is scored only if main's median C read p99 over its 8
  rounds is also 80 us or more.
- Profile pass after the timed rounds, one per arm: a C run at 8 threads
  of 30,000,000 operations, traced for 10 seconds by `bpftrace`, placed in
  the run phase by `scripts/profile/runphase.*` (cued by the harness's
  run-start line; the script stops if the window is not inside the run
  phase, or shows any fsync or more than 200 writes). It records:
  - every contended `parking_lot` and std futex lock acquisition, timed
    and keyed by the caller it returns to (`waits.py`, as before);
  - the same acquisitions keyed also by the lock's address, which names
    the shard (`shards.py`: per cache, the waits of 32 and 512 us or
    more, the hottest shard's count and share of them, and the median
    shard's count over all the cache's shards);
  - every time a client thread is switched out while still runnable,
    split into yields (inside `sched_yield`: `parking_lot`'s spin-wait
    yields up to 7 times before it parks) and preemptions (the
    scheduler's), with how long it stays off the CPU (`offcpu.py`: per
    thousand operations, all of them and those of 32 and 512 us or
    more).
- Dispatches: a smoke run first (`SMOKE=1`, 100,000 records; must reach
  COMPLETE with RUNPHASE, WAITS, LONGWAITS, SHARDS and OFFCPU lines for
  each arm, and some yields counted), then up to 8 measured dispatches. Stop once each of the two
  Intel models seen with a tail so far (Xeon 6975P-C and Xeon Platinum
  8573C) has one scored dispatch, or as soon as both candidates have
  failed the merge rule on a scored dispatch.

All ratios are a candidate over main, as a ratio of medians over the 8
rounds, and separately over the 4 rounds where main ran before that
candidate and the 4 where it ran after.

## Predictions (each scored dispatch, each candidate)

1. C read p99: 0.3x main's or less, overall and in each order.
2. E scan p99: 0.8x to 1.25x main's, overall and in each order.
3. Throughput, A to F: 0.95x main's or more, overall and in each order.
4. Every other per-operation p99 (A read and update, B read and update,
   D read and insert, E insert, F read and read-modify-write): 1.10x
   main's or less, overall and in each order.
5. Profile, the mechanism (`SHARDS`):
   - a. The block cache's waits of 32 us or more per thousand operations:
     0.5x main's or less in `s64`, 0.3x main's or less in `s256`, and
     fewer in `s256` than in `s64`.
   - b. The table cache's waits of 32 us or more per thousand operations:
     0.3x main's or less in both candidates.
   - c. The shard counts in effect: at most 16 contended block-cache locks
     in main, 17 to 64 in `s64`, 65 to 256 in `s256`.
6. The hot-shard floor (`SHARDS site=block`): in `s256`, the hottest
   shard holds 0.25 or more of the block cache's waits of 32 us or more,
   and a larger share than main's hottest shard; the median shard holds
   0.01 or less of them.
7. Switch-outs (`OFFCPU`):
   - a. Yields per thousand operations: 0.3x main's or less in both
     candidates, and fewer in `s256` than in `s64`. (The C off-CPU study,
     `results/2026-12-11-c-offcpu/`, counted 141 switch-outs per thousand
     operations on main, 98.9% of them yields, 85% under the table cache
     and 14% under the block cache: 19.4 per thousand.)
   - b. Preemptions of 32 us or more per thousand operations: 0.7x to
     1.4x main's in both candidates, since neither changes how many
     threads want the CPUs.

## Merge rule

A candidate merges if and only if predictions 1 to 4 hold for it,
overall and in each order, on one scored dispatch on each of the two
Intel models; the full test suite passes (CI on the PR head, macOS and
Linux); and the stress workflow passes 50 iterations on Linux and macOS
of each of `db_basic concurrent_readers_through_a_small_table_cache` and
`mvcc concurrent_increments_lose_nothing`. If both candidates qualify,
`s64` merges: the same effect with fewer, larger shards. Predictions 5 to
7 are scored and reported but do not decide the merge.

If 8 dispatches give a scored dispatch on only one Intel model, or none,
there is no merge decision from this run; the outcome reports what was
measured.

## What I expect, stated before the run

Predictions 5 and 6 hold, if the model is right. Prediction 1 is the one
in doubt. In the table-cache run all long lock waits together fell to
0.59x and the C read p99 did not move. The C off-CPU study's reading
(not measured there) explains that: on 4 vCPUs shared by 8 client
threads a yield costs the yielding read on the order of 100 us, so the
p99 moves only once fewer than about 1 read in 100 yields (10 yields per
thousand operations). With the table cache on std's Mutex, which does not
yield, what is left is the block cache's: about 19 per thousand on main,
and more with the table cache on std (its long waits rose 1.19x), so
above that line, as the table-cache run's unmoved p99 fits. Under the
square-of-share model, 64 shards bring them to about 7 per thousand and
256 shards to about 3.6: below it. If prediction 7a holds and the yields
fall below 10 per thousand but the C p99 still does not move, that
reading is wrong.

Preemption alone does not force the tail: RocksDB's C read p99 at 8
threads was 9.6 us on the same runner model
(`results/2026-12-11-cache-lock-arms/`) and 9 to 12 us on a Linux runner
on Dec 11 (README), with the same 8 threads on 4 vCPUs. So if
preemptions of 32 us or more are frequent in every arm here, what matters
is what our threads hold, or spin on, when they are switched out, not
the scheduler.

## Limits, stated before the run

- The 0.95x throughput and 1.10x p99 bounds sit inside the 10% that this
  project's protocol counts as noise. A noise-level move can fail the
  rule; the rule errs toward not merging, by design.
- Smaller shards with skewed traffic can change the block cache's hit
  rate; rows do not record it, so a change shows only through the
  throughputs and p99s that the rule covers.
- Only caches of 17 MiB or more get more shards; the test suite's small
  caches keep 16, so the stress tests do not exercise 64 or 256 shards.
- AMD runners have shown no C tail so far; this run says nothing about
  them beyond the class line.
- One profile run per arm, with uretprobes and a scheduler tracepoint on;
  its counts are context, and the probes cost every arm the same work.
- The square-of-share model is a working idea, not a measured law; the
  simulation's ranges come from its hash seeds only.
