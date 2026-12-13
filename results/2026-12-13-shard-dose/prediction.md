# Block-cache shard dose, with the table cache on std: a merge run against main (prediction)

Written and pushed before any run of the runner below, smoke runs
included. Main plus three arms, each main plus two changes:

- The table cache's shards sit behind `std::sync::Mutex` (the change
  measured in `results/2026-12-12-table-cache-std/`).
- The block cache, still on `parking_lot`, gets one shard per MiB of
  capacity, never fewer than 16 and at most a cap. At the harness's
  256 MiB:

  | arm   | cap | block-cache shards | MiB per shard | role                              |
  | ----- | --- | ------------------ | ------------- | --------------------------------- |
  | `s16` | 16  | 16                 | 16            | reference (not a merge candidate) |
  | `s32` | 32  | 32                 | 8             | merge candidate                   |
  | `s48` | 48  | 48                 | 5.3           | merge candidate                   |

`s16` is the table-cache run's candidate (b7ed538, not merged) applied to
current main: commit f9a8045, which `s32` and `s48` sit on through the
64-shard commit of `results/2026-12-12-block-cache-shards/` with the cap
changed. The commits are the `S16`, `S32` and `S48` lines of
`runner/dose.sh`; main is its `BASE` line.

## Why

In the shard run (`results/2026-12-12-block-cache-shards/`, Xeon Platinum
8573C), 64 and 256 shards with the std table cache cut main's C read p99
at 8 threads from 151.2 to 14.9 and 13.5 us, but raised E's scan p99 to
1.66x and 2.29x, E's insert p99 to 3.80x and 7.22x, and B's update and D's
insert p99 to 1.19x to 1.28x. Neither merged.

What that run left open, and this one measures:

1. **Std or shards.** The table cache on std alone (16 block shards) left
   E, B and D flat (E scan 0.99x, E insert 0.99x, B update 1.04x, D
   insert 1.02x) but on the other Intel model, the Xeon 6975P-C. `s16`
   measures it on the same CPU model as the shard counts, in the same
   dispatch.
2. **The dose curve.** C barely differed between 64 and 256 shards (14.9
   and 13.5 us), while every E, B and D cost was larger at 256. If C's
   gain arrives at fewer shards than E's cost, a count between 16 and 64
   may keep C at 0.3x or less with E's scan at 1.25x or less. 32 and 48
   sample that range.
3. **The mechanism.** The reading from that run, not measured there: the
   block cache's lock waits throttled the readers, and once they are gone
   the time moves to waiting for a CPU, which falls on the longest
   operations (E's scans) and on threads woken from a park (group
   commit's followers and its next leader, inside `DbInner::write`). The
   shard run's probes counted switch-outs of runnable threads only, not
   how long a woken thread waits for a CPU. This run counts that.

## Design

- Arms: `base` = main, `s16`, `s32`, `s48`, each fetched and checked by
  SHA and built from its own checkout; the runner stops if two arms build
  the same binary.
- YCSB A, B, C, D, E and F at 8 client threads, 1,000,000 records and
  operations, `--settle-l0-empty`, seed = round, 8 rounds. Each round runs
  C first, then E, A, B, D, F, the four arms per workload.
- Order by round: the four cyclic shifts of `base s16 s32 s48` and their
  reverses, interleaved: base s16 s32 s48; s48 s32 s16 base; s16 s32 s48
  base; base s48 s32 s16; s32 s48 base s16; s16 base s48 s32; s48 base
  s16 s32; s32 s16 base s48. Main is first in round 1; each arm comes
  before each other arm in exactly 4 of the 8 rounds and takes each place
  twice.
- Class, from main's round-1 C read p99: tail at 80 us or more, no tail
  under 40, neither between. A dispatch that is not tail stops after
  round 1's C and is not scored. A tail dispatch is scored only if main's
  median C read p99 over its 8 rounds is also 80 us or more.
- Two profile passes per arm after the timed rounds, each placed in the
  run phase by `scripts/profile/runphase.*` (cued by the harness's
  run-start line; the script stops if the window is not inside the run
  phase or shows an fsync):
  - C at 8 threads, 30,000,000 operations, 10 traced seconds (as in the
    shard run).
  - E at 8 threads, 1,000,000 operations (the timed rounds' count, which
    never flushed a memtable in the shard run), 6 traced seconds. E
    writes, so the pass does not cap the window's writes
    (`runphase.py --writes-ok`) and reports waits on the write path's
    lock as their own site (`waits.py --writes-ok`).
- Each pass records:
  - contended lock acquisitions per cache and per shard (`waits.py`,
    `shards.py`, as in the shard run);
  - switch-outs of runnable client threads, yields and preemptions, with
    their time off the CPU (`offcpu.py`, as in the shard run);
  - **new:** wake-to-run delays (`wake.py`). Every time a thread of the
    harness that slept is woken (`sched_wakeup`), the time until it is
    switched in, split by whether it slept inside `DbInner::write`
    (group commit and the writer lock) or anywhere else; counted in all,
    32 us or more and 512 us or more, per thousand operations and
    (write path) per thousand calls into `DbInner::write`.
- Dispatches: a smoke run first (`SMOKE=1`, 100,000 records, a 1-second
  E window; must reach COMPLETE with RUNPHASE, WAITS, LONGWAITS, SHARDS,
  OFFCPU and WAKE lines for both passes of every arm, a write-path call
  count above zero in every E pass, and some yields counted), then up to
  8 measured dispatches. Stop once each of the two Intel models seen with
  a tail (Xeon 6975P-C and Xeon Platinum 8573C) has one scored dispatch.
  If both candidates have failed the merge rule on a scored dispatch,
  stop as well, but not before one scored dispatch on the Xeon Platinum
  8573C, the model the std question (1) needs. A tail dispatch on any
  other model is scored and reported, but counts towards neither model.

All ratios are an arm over main, as a ratio of medians over the 8 rounds,
and separately over the 4 rounds where main ran before that arm and the 4
where it ran after.

## Predictions (each scored dispatch)

Merge candidates, each of `s32` and `s48`:

1. C read p99: 0.3x main's or less, overall and in each order.
2. E scan p99: 0.8x to 1.25x main's, overall and in each order.
3. Throughput, A to F: 0.95x main's or more, overall and in each order.
4. Every other per-operation p99 (A read and update, B read and update,
   D read and insert, E insert, F read and read-modify-write): 1.10x
   main's or less, overall and in each order.

The reference arm and the dose:

5. `s16` (std's table cache alone):
   - a. C read p99 0.8x to 1.25x main's, overall: no C gain without more
     block-cache shards, as on the Xeon 6975P-C (1.05x).
   - b. E scan, E insert, B update and D insert p99 each 0.9x to 1.10x
     main's, overall and in each order: std on the table cache carries
     none of the shard run's E, B and D cost. If (b) misses, std carries
     part of it.
6. The dose, overall ratios: E scan p99 rises with the shard count,
   `s16` < `s32` < `s48`; C read p99 is cut more in both `s32` and `s48`
   than in `s16`.

The profile (one pass per arm and workload):

7. C pass, the block cache's waits of 32 us or more per thousand
   operations (`SHARDS site=block`): `s16` 0.8x to 1.6x main's (the
   table-cache run saw them rise 1.19x); `s48` < `s32` < `s16`.
8. E pass, the mechanism reading:
   - a. Write-path wakes that waited 32 us or more for a CPU, per
     thousand calls into `DbInner::write`: `s48` 1.5x main's or more;
     `s16` 0.7x to 1.4x main's.
   - b. Preemptions of 512 us or more per thousand operations
     (`OFFCPU`): `s48` 1.5x main's or more; `s16` 0.7x to 1.4x main's.

   If `s48` shows the E costs (2 or 4 missed on E) while 8a and 8b both
   miss, the reading is wrong: the cost is not time spent waiting for a
   CPU, in either form measured here.

## Merge rule

A candidate merges if and only if predictions 1 to 4 hold for it,
overall and in each order, on one scored dispatch on each of the two
Intel models; the full test suite passes (CI on the PR head, macOS and
Linux); and the stress workflow passes 50 iterations on Linux and macOS
of each of `db_basic concurrent_readers_through_a_small_table_cache` and
`mvcc concurrent_increments_lose_nothing`. If both candidates qualify,
`s32` merges: fewer shards, and by the shard run's dose the smaller E
cost. `s16` is not a candidate (the table-cache run already failed it on
prediction 1). Predictions 5 to 8 are scored and reported but do not
decide the merge.

If 8 dispatches give a scored dispatch on only one Intel model, or none,
there is no merge decision from this run; the outcome reports what was
measured.

## What I expect, stated before the run

Interpolating the shard run's ratios geometrically between 16 shards
(1.0x, main's own count) and 64, in log2 of the shard count (a ratio of
r at 64 gives r^0.5 at 32 and r^0.79 at 48): E's scan p99 (1.66x at 64)
comes out near 1.29x at 32 shards and 1.49x at 48, both above the 1.25x
bound. So I expect the dial to fail on E for both candidates, and this
run's value to be the dose curve on one CPU model and the mechanism
measures. The block cache's long waits (0.48x at 64), interpolated the
same way, come out near 0.69x at 32 and 0.56x at 48. Where C's cut starts
between those is the open question; the shard run had it complete by 64
(0.099x).

**If the dial fails, the next step is not to call the trade a property
of 8 threads on 4 vCPUs.** RocksDB runs on the same runners with the same
thread count, and its C read p99 there was 9.6 us
(`results/2026-12-11-cache-lock-arms/`) and 14.7 us
(`results/2026-12-11-std-mutex/runner-tail/rocks.jsonl`, Xeon Platinum
8573C, statistics off). The next question is what RocksDB does
differently on the write path and on scans: for example, whether its
group-commit leader holds a lock across the WAL write, and how its scans
hold the blocks they read rather than taking the cache's lock per block.
That step would measure RocksDB as an arm in this harness, with its E, B
and D p99s next to ours.

One caution for that step, from data already committed: RocksDB's own
rows on the Xeon Platinum 8573C in `results/2026-12-11-std-mutex/` show
the same pairing as our shard arms, a short C tail with long E and write
tails: E scan 2,358 us, E insert 3,205, B update 1,596, D insert 1,419
(medians of 6 runs), against main's 626, 181, 758 and 712 in the shard
run. Those rows were not settled to an empty L0 (3 L0 files) and are not
a matched A/B, so they do not settle the question. But they mean the
comparison has to be measured, not assumed.

## Limits, stated before the run

- The 0.95x throughput and 1.10x p99 bounds sit inside the 10% that this
  project's protocol counts as noise. A noise-level move can fail the
  rule; the rule errs toward not merging, by design.
- Smaller shards with skewed traffic can change the block cache's hit
  rate; rows do not record it.
- Only caches of 17 MiB or more get more shards; the test suite's small
  caches keep 16, so the stress tests do not exercise 32 or 48 shards.
- AMD runners have shown a C tail once (an EPYC 7763,
  `results/2026-12-11-std-mutex/`) and none in the last two runs; the
  merge rule needs the two Intel models only.
- One profile pass per arm and workload, with uretprobes and scheduler
  tracepoints on; its counts are context, and the probes cost every arm
  the same work. The E pass's window is 6 seconds, the C pass's 10.
- Wake-to-run counts every thread of the harness seen switching out,
  which includes the background flush and compaction threads (idle in a
  settled run phase) and the main thread, not only the 8 client threads.
  The write-path split rests on a uprobe on `DbInner::write`; the runner
  stops if the symbol is not in a binary.
- `s16` is the table-cache change on current main, not the table-cache
  run's binary (b7ed538 on 75bf01f).
