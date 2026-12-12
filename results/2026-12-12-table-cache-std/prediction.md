# std's Mutex on the table cache: a merge run against main (prediction)

Written and pushed before any run of the runner below, smoke runs
included. The candidate is main (75bf01f) with one change: the table
cache's shards sit behind `std::sync::Mutex` instead of
`parking_lot::Mutex` (`ShardedLru<u64, Table, StdMutex>` in `src/db.rs`;
`src/cache.rs` gains a lock-kind parameter that defaults to
`parking_lot`, so the block cache is unchanged). Its commit is the `CAND`
line of `runner/tcs.sh`.

## Why

In the lock split (`results/2026-12-12-clock-lock-split/`), std's Mutex on
the table cache was the arm change that removed the C read tail in the
passing smoke run (7.2 us against main's 82.6 and the CLOCK arm's 93.7),
and its profile showed why: about 0.45% of operations met a lock wait of
32 us or more with std's Mutex on the table cache, against 1.3% to 2.0%
with `parking_lot`'s. On YCSB E the same change cost nothing (0.99x,
both orders). That smoke run is a lead, not a measurement; this run
measures it against main, on every workload, as a merge candidate.

## Design

- Arms: `base` = main at 75bf01f, fetched and checked by SHA; `cand` =
  the candidate commit, built from the dispatched checkout, whose `src`,
  `Cargo.toml` and `Cargo.lock` must equal the candidate commit's.
- YCSB A, B, C, D, E and F at 8 client threads, 1,000,000 records and
  operations, `--settle-l0-empty`, seed = round, 8 rounds. Each round runs
  C first, then E, A, B, D, F, both arms per workload.
- Order, ABBA by round: main first in rounds 1, 4, 5 and 8, the
  candidate first in rounds 2, 3, 6 and 7.
- Class, from main's round-1 C read p99: tail at 80 us or more, no tail
  under 40, neither between. A dispatch that is not tail stops after
  round 1's C and is not scored.
- A tail dispatch is scored only if main's median C read p99 over its 8
  rounds is also 80 us or more.
- Profile pass after the timed rounds, one per arm: a C run at 8 threads
  of 30,000,000 operations, every contended `parking_lot` and std futex
  lock acquisition timed for 10 seconds by `bpftrace` and keyed by the
  caller it returns to. The window is placed by `scripts/profile/runphase.*`,
  which stops the script if it is not inside the run phase or shows any
  fsync or more than 200 writes. Durations are the measure, counts are
  context.
- Dispatches: a smoke run first (`SMOKE=1`, 100,000 records; must reach
  COMPLETE with a RUNPHASE, WAITS and LONGWAITS line for each arm), then up
  to 8 measured dispatches. Stop once each of the two Intel models seen
  with a tail so far (Xeon 6975P-C and Xeon Platinum 8573C) has one scored
  dispatch, or as soon as a scored dispatch fails the merge rule.

All ratios are candidate over main, as a ratio of medians over the 8
rounds, and separately over the 4 rounds in each order.

## Predictions (each scored dispatch)

1. C read p99: 0.3x main's or less, overall and in each order.
2. E scan p99: 0.8x to 1.25x main's, overall and in each order.
3. Throughput, A to F: 0.95x main's or more, overall and in each order.
4. Every other per-operation p99 (A read and update, B read and update,
   D read and insert, E insert, F read and read-modify-write): 1.10x
   main's or less, overall and in each order.
5. Profile, the mechanism: the candidate's waits of 32 us or more per
   thousand operations (`LONGWAITS ge_us=32`) are 0.5x main's or less, and
   its table-cache waits are all std (`site=table kind=std`) while main's
   are all `parking_lot`.

## Merge rule

The candidate merges if and only if predictions 1 to 4 hold, overall and
in each order, on one scored dispatch on each of the two Intel models;
the full test suite passes (CI on the PR head, macOS and Linux); and the
stress workflow passes 50 iterations on Linux and macOS of each of
`db_basic concurrent_readers_through_a_small_table_cache` (added with the
candidate: eight readers verify every key while a writer keeps flushing,
with room for four open tables) and `mvcc concurrent_increments_lose_nothing`.
Prediction 5 is scored and reported but does not decide the merge.

If a scored dispatch fails any of 1 to 4, the candidate does not merge
and no further dispatch is made. If 8 dispatches give a scored dispatch
on only one Intel model, or none, there is no merge decision from this
run; the outcome reports what was measured.

## Limits, stated before the run

- The 0.95x throughput and 1.10x p99 bounds sit inside the 10% that this
  project's protocol counts as noise. A noise-level move can fail the
  rule; the rule errs toward not merging, by design.
- AMD runners have shown no C tail so far (main on EPYC 9V45 and 7763 in
  `results/2026-12-12-cache-hit-rate/`; the CLOCK arm on EPYC 7763 and
  9V74 in the lock split); this run says nothing about them beyond the
  class line.
- One profile run per arm, with uretprobes on; its counts are context.
