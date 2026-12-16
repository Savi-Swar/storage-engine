# Why more block-cache shards cost YCSB E (outcome, measurement only)

**Under the rule fixed in the prediction, the reading is mixed: P2
failed.** So, as that rule says, I build no candidate. I propose a
narrower measurement and put one question to control (end of this file).
Six runner jobs, all 72 runs passed, commit `032a230` (the prediction's).
Scored by `score.py` into `scored.json`.

## What the run shows

Unless a line says otherwise, every figure below is a median of one arm
in one run order (3 runs), and a range spans those medians. Single runs
spread wider: for example, scan hit rate 0.626 to 0.642 and evictions
per operation 5.06 to 5.34 across all E runs, E8 scan p99 499 to 1,241
us, and C read p99 15.0 to 19.2 us with 16 shards and 7.4 to 8.3 us with
64.

**1. The E cost appears only with more client threads than vCPUs.**
`s64` against `s16`, the paired per-round ratio, both orders:

| job         | CPU             | cell | scan p99     | insert p99   | floors (scan, insert) |
| ----------- | --------------- | ---- | ------------ | ------------ | --------------------- |
| 49812470106 | Xeon 6975P-C    | E8   | 1.61x, 1.62x | 3.59x, 3.60x | 3.3%, 3.5%            |
| 49812563402 | AMD EPYC 9V74   | E8   | 1.78x, 1.83x | 4.13x, 4.41x | 8.8%, 11.8%           |
| 49812653828 | Xeon 6975P-C    | E4   | 0.98x, 1.00x | 0.99x, 1.01x | 8.6%, 8.2%            |
| 49812748295 | AMD EPYC 7763   | E4   | 0.97x, 0.98x | 1.01x, 1.02x | 2.2%, 3.3%            |

On the Xeon 6975P-C, at 8 threads on 4 vCPUs, 64 shards raise E's scan
p99 1.61x to 1.62x and its insert p99 3.59x to 3.60x. At 4 threads on
the same model, neither moves beyond its floor. E's throughput did not
change beyond its floor in any E job (0.99x to 1.03x).

**2. The cache behaves the same with 16 or 64 shards (against H1).** In
every E job, in both arms:

- blocks looked up per scan: 14.90 to 15.06;
- scan hit rate: 0.627 to 0.632;
- evictions per operation: 5.24 to 5.28, ratio 1.00x to 1.01x.

Hashing spreads blocks evenly, so 64 LRU lists of 4 MiB keep what 16
lists of 16 MiB keep.

Three single runs differ more: `r5-s16-s64` in both E8 jobs and
`r6-s64-s64` in 49812653828, all with 64 shards. Their scan hit rate is
0.641 to 0.642 and they evict 5.06 to 5.07 times per operation, about
1.2 points and 3.5% off their jobs' other runs. Each followed a load that
ran 5 compactions where every other load in those jobs ran 6.
In 49812748295, evictions per operation sat at three levels, 5.23 (the
three runs after a load with 8 compactions), 5.28 and 5.34, and each
level had runs of both arms. Scan hit rate was 0.626 to 0.628 at the 5.23
and 5.34 levels and 0.630 to 0.632 at 5.28, again in both arms. There the
level, not the arm, set both figures. I read the three odd runs the same
way, as the loaded tree's shape and not the shard count (inference: all
three 5-compaction loads happened before a 64-shard run, and three cases
cannot rule out chance).

**3. H3 does not apply to E here.** No compaction ran inside any E run
phase: 2 flushes, 0 compactions, 0 trivial moves in every E run. The
compaction share of lookups is zero because there was nothing to count.

**4. Against H2.** An E insert never touches the block cache, and at 4
threads its p99 does not move with the shard count (0.99x to 1.02x). A
per-shard cost does not slow inserts.

**5. 64 shards cut shard-lock waits in every job.** Acquisitions that
found the lock held, per 1,000 cache calls: 0.26x to 0.28x of `s16`'s,
in all 6 jobs.

The waits that remain are longer. Wait per contended acquisition, the
median per arm, 16 shards then 64:

| job         | cell | CPU           | wait (us)     | contended acquisitions per operation |
| ----------- | ---- | ------------- | ------------- | ------------------------------------ |
| 49812470106 | E8   | Xeon 6975P-C  | 44.3, 119.8   | 0.996, 0.275 |
| 49812563402 | E8   | AMD EPYC 9V74 | 58.3, 186.0   | 0.780, 0.209 |
| 49812653828 | E4   | Xeon 6975P-C  | 1.3, 1.8      | 0.944, 0.245 |
| 49812748295 | E4   | AMD EPYC 7763 | 2.1, 3.5      | 0.779, 0.201 |
| 49812839610 | C8   | AMD EPYC 7763 | 104.7, 267.8  | 0.030, 0.008 |
| 49815047292 | C8   | AMD EPYC 7763 | 104.8, 282.6  | 0.032, 0.009 |

At 8 threads, 64 shards give a quarter as many waits, each 2.6x to 3.2x
as long. Where E8's added tail comes from may be these longer waits
(inference, not measured per operation).

The table cache keeps 16 shards in both arms. In C8 its lock was found
held more often per operation than the 64-shard block cache's; the rows
record its counts under `cache_stats.table`, and this outcome does not
analyse them.

**6. P2 failed: the clients did not wait longer for a CPU in total.** At
E8, client run-queue wait per operation was 0.96x to 0.98x `s16`'s, inside
its floor. At 8 threads on 4 vCPUs the client threads spent half their
time waiting for a CPU in both arms (run-queue share 0.498 to 0.503). So
64 shards do not add CPU waiting. If the handoff explains E's tail, it
does so through how that waiting is spread over operations, which this
measure cannot see. Shard-dose's count of preemptions of 512 us or more
(2.25x to 3.51x at 64 shards) points that way, but it counted a
different thing on a different build.

**7. E's p99s are many times higher at 8 threads than at 4, in both
arms.** That this extra tail is waiting for a CPU is an inference: the
clients wait for a CPU half the time on average (item 6), but this run
did not measure how the waits fall on operations.

On the Xeon 6975P-C, the one model with both cells, E8's figures over
E4's, per arm:

| figure                             | `s16`          | `s64`          |
| ---------------------------------- | -------------- | -------------- |
| scan p99                           | 3.73x to 3.80x | 6.21x to 6.38x |
| insert p99                         | 5.93x to 6.19x | 21.38x to 22.02x |
| shard-lock wait per operation      | 34.20x to 35.13x | 72.41x to 72.92x |

Across all four E jobs, scan p99 was 503 to 1,239 us at E8 and 128 to
153 us at E4; insert p99 was 142 to 1,007 us at E8 and 23 to 28 us at
E4. A lock holder that loses its CPU keeps its waiters waiting, so lock
waits grow when clients outnumber vCPUs.

**8. C on a second CPU model.** Both C8 jobs ran on an AMD EPYC 7763.
There, 64 shards cut C's read p99 to 0.44x to 0.49x of 16 shards'
(15.6 to 17.6 us down to 7.5 to 8.1 us). The point-read hit rate stayed
at 0.828 to 0.829 and throughput did not change beyond its floor (1.00x
to 1.02x). No C job landed on the Xeon 6975P-C in this run; there, main's
C read p99 was 131 us (shard-dose).

## Predictions

| #  | prediction | held |
| -- | ---------- | ---- |
| P1 | E8: `s64` scan and insert p99 rise | yes, 2 of 2 |
| P2 | E8: `s64` client run-queue wait per operation rises | **no, 0 of 2** (0.96x to 0.98x) |
| P3 | E4 excess under half the E8 excess, same model | yes on the Xeon 6975P-C; not scored on the two AMD models (each had one cell only) |
| P4 | `s64` lock waits per 1,000 calls under half `s16`'s | yes, 6 of 6 |
| P5 | blocks per scan within 1% | yes, 4 of 4 |
| P6 | scan hit rate within 1 point | yes, 4 of 4 |
| P7 | evictions per operation do not rise or fall | yes, 6 of 6 |
| P8 | compaction share under 5% | yes, 4 of 4 (zero: no compaction in the run phase) |
| P9 | C8 off the 6975P-C: `s64` C read p99 does not rise | yes, 2 of 2 (it fell) |

What I expected and what came out:

- **P2 was wrong.** I expected the run-queue wait per operation to rise
  with 64 shards. Total client waiting is fixed when 8 busy threads share
  4 vCPUs, so the total could not rise much. The prediction should have
  measured how the waits are spread over operations, not their sum.

## Proposed next step (not started)

**A narrower measurement, before any candidate.**

- **Per-operation switch counts.** For each E operation, read the
  thread's involuntary and voluntary context-switch counts before and
  after it (`getrusage(RUSAGE_THREAD)`).
- **Split E8's p99** into operations with and without a preemption,
  `s16` against `s64`.
- **The test.** If 64 shards' extra tail is all in preempted operations,
  and the p99 of operations with no preemption does not rise, then the
  E8 cost is the scheduler's, not the engine's.
- **A histogram of shard-lock waits**, per arm, to test whether E8's
  added tail is the longer waits in item 5.
- **P3 on a second model.** Run E8 and E4 on the same non-6975P-C model.

**A question for control about the gate.** I infer, without a
per-operation measurement, that E at 8 client threads on 4 vCPUs mostly
measures CPU waiting: on the Xeon 6975P-C, E's p99s at 4 threads are
3.73x to 22.02x lower than at 8, and 64 shards cost nothing there. Any change that
removes the lock wait (more shards, or a lock-free hit path) may pay the
same E8 cost by the same route. Should the gate also be judged at
threads = vCPUs? Or should the lock-free hit path be tried against the
current gate anyway?

## Correction to the prediction

The prediction's opening gives the Xeon Platinum 8573C cost of 64 shards
as "scan 1.66x to 2.29x, insert 3.8x to 7.2x". In
2026-12-12-block-cache-shards, 1.66x and 3.80x are 64 shards; 2.29x and
7.22x are 256 shards.

## Limits

- **P3 is scored on one model.** The Xeon 6975P-C is the only model with
  both an E8 and an E4 job.
- **C ran on one model.** Both C8 jobs landed on the EPYC 7763: there is
  no Intel C job in this run.
- **Compaction's source tag was not exercised on a runner.** No compaction
  ran in a run phase. The unit tests cover `with_source`, but not the
  compaction thread's tag.
- **Both arms carry the counters' cost.** Each cache call does a
  `try_lock` and reads a thread-local; this is a comparison between
  instrumented builds, not against main's binary.
- **Test gaps in the code, left as found.** The code under `src` is kept
  as the runners built it, so these are not fixed in this PR:
  - CI does not build or test the `cache-stats` feature;
  - no test pins the default of 16 shards;
  - no test checks that the reset zeroes the contended counts.
  - `ycsb.rs` says the run-queue figure is missing "without schedstats".
    It is not: the runners have `kernel.sched_schedstats` 0 and still
    report it.
- **Run-queue time counts client threads only.** At E4 it is small and
  noisy (floors 16% to 22%).
