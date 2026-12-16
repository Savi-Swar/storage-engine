# More block-cache shards, with the table cache on std: a merge run against main (outcome)

> **Dec 16 note: RocksDB's build.** The RocksDB figure quoted here comes from `2026-12-11-std-mutex`, which built RocksDB for rustc's default x86 target, so its CRC32C ran in software. See the [audit](../../docs/rocksdb-build-audit.md).

**Together, 64 or 256 block-cache shards and std's Mutex on the table
cache cut main's C read p99 at 8 threads from 151.2 us to 14.9 us (`s64`)
and 13.5 us (`s256`): 0.099x and 0.089x, the same in both run orders.**
That matches RocksDB's 14.7 us on the same runner model
(`results/2026-12-11-std-mutex/`, the median of its 6 rounds). No arm changes the shard count
alone. Against main, the cut belongs to the bundle of "64 or 256 shards
plus the std table cache", not to the shard count. Only `s64` against
`s256` compares shard counts: 14.9 against 13.5 us.

**Neither candidate is merged.** Both failed the merge rule on the first
scored dispatch. On a Xeon Platinum 8573C, E's scan p99 rose to 1.66x
(`s64`) and 2.29x (`s256`), against a bound of 1.25x. E's insert p99 rose
to 3.80x and 7.22x, B's update p99 to 1.22x and 1.28x, and D's insert p99
to 1.19x and 1.26x, against a bound of 1.10x. Each of these failed in
both orders. The prediction's stop rule ends the run as soon as both
candidates have failed on a scored dispatch. The next dispatch
(49070291211, started 05:10:36Z, before the scored run was analysed) had
landed on an AMD EPYC 9V74. It was cancelled at 05:12:08Z, under the stop
rule, while it was still building the arms and before any YCSB run. The
Xeon 6975P-C has no scored dispatch.

Provenance:

- The candidates (`s64` 2840c71 on `claude/block-cache-shards`; `s256`
  4f94350 on `claude/block-cache-shards-256`), the prediction, the merge
  rule and the runner were pushed at 9a8c074 (02:50:56Z) before any run.
- Every dispatch below started after that: the first at 03:01:41Z.
- The runner fetches each arm by SHA and stops if any two arms build the
  same binary.
- `analyse.py` checks:
  - each row's commit, size, thread count and settle flag;
  - that the three arms ran every workload in every round in the
    runner's fixed order.
- It also recomputes the profile counts from the raw `bpftrace` output in
  the log and checks them against the `SHARDS` and `OFFCPU` lines the
  runner printed. It writes `summary.json`.

| offload run | runner model              | class                    | what happened                                              |
| ----------- | ------------------------- | ------------------------ | ---------------------------------------------------------- |
| 49059377374 | Intel Xeon 6975P-C        | (smoke, 100,000 records) | COMPLETE, every profile line for every arm: `smoke/`       |
| 49063383226 | AMD EPYC 7763             | no tail (main 15.8 us)   | stopped after round 1's C: `stopped/`                      |
| 49064224017 | Intel Xeon Platinum 8573C | tail (main 135.0 us)     | **scored**; main's 8-round median 151.2 us: `runner-tail/` |
| 49070291211 | AMD EPYC 9V74             | none                     | cancelled while building, under the stop rule; log not committed (no measured line) |

## Against the prediction (49064224017; candidate over main, ratio of medians over 8 rounds, then the 4 rounds with main first, then the 4 with the candidate first)

| prediction                       | predicted     | `s64`                                | `s256`                               | verdict      |
| -------------------------------- | ------------- | ------------------------------------ | ------------------------------------ | ------------ |
| 1. C read p99                    | 0.3x or less  | 0.099x (0.099x, 0.099x)              | 0.089x (0.091x, 0.087x)              | held, both   |
| 2. E scan p99                    | 0.8x to 1.25x | 1.66x (1.65x, 1.67x)                 | 2.29x (2.28x, 2.31x)                 | missed, both |
| 3. throughput, A to F            | 0.95x or more | 0.97x to 1.01x in every cell         | 0.96x to 1.00x in every cell         | held, both   |
| 4. every other per-operation p99 | 1.10x or less | 3 cells over (below); others ≤ 1.03x | 3 cells over (below); others ≤ 1.02x | missed, both |

The cells over 1.10x in prediction 4, in each order:

| p99      | `s64`                | `s256`               |
| -------- | -------------------- | -------------------- |
| E insert | 3.80x (3.94x, 3.71x) | 7.22x (7.23x, 7.20x) |
| B update | 1.22x (1.21x, 1.22x) | 1.28x (1.34x, 1.27x) |
| D insert | 1.19x (1.16x, 1.20x) | 1.26x (1.24x, 1.22x) |

Medians (main, `s64`, `s256`, in us):

- C read p99: 151.2, 14.9, 13.5.
- E scan p99: 625.9, 1,037.3, 1,433.6.
- E insert p99: 181.2, 689.4, 1,309.2.
- B update p99: 758.3, 927.7, 971.8.
- D insert p99: 712.2, 847.6, 895.5.
- C throughput: 928,066, 921,373 and 914,308 operations a second.

Reads elsewhere got faster:

- B read p99: 0.72x and 0.69x.
- D read p99: 0.79x and 0.76x.
- A and F read p99: 0.92x to 0.95x.

## The profile (one C run per arm, 10 traced seconds in the run phase)

Each window was placed 2.5 to 3.0 s into the run phase, with no fsync and
no write. Read p99 in the profile runs: main 88.3 us, `s64` 11.2 us,
`s256` 10.4 us.

| per thousand operations             | main  | `s64` | `s256` | predicted                                                   | verdict |
| ----------------------------------- | ----- | ----- | ------ | ----------------------------------------------------------- | ------- |
| 5a. block-cache waits ≥ 32 us       | 1.887 | 0.901 | 0.523  | `s64` ≤ 0.5x (0.48x), `s256` ≤ 0.3x (0.28x), `s256` < `s64` | held    |
| 5b. table-cache waits ≥ 32 us       | 2.145 | 1.068 | 1.735  | ≤ 0.3x in both (0.50x, 0.81x)                               | missed  |
| 5c. contended block-cache locks     | 16    | 64    | 256    | ≤ 16; 17 to 64; 65 to 256                                   | held    |
| 7a. yields                          | 4.99  | 1.38  | 0.89   | ≤ 0.3x in both (0.28x, 0.18x), `s256` < `s64`               | held    |
| 7b. preemptions off the CPU ≥ 32 us | 0.64  | 1.34  | 1.64   | 0.7x to 1.4x (2.09x, 2.56x)                                 | missed  |
| yields off the CPU ≥ 512 us         | 2.26  | 0.32  | 0.20   | (not predicted)                                             |         |
| preemptions off the CPU ≥ 512 us    | 0.34  | 0.89  | 1.09   | (not predicted)                                             |         |

The hot-shard floor (prediction 6) was not seen:

- In `s256`, the hottest block-cache shard held 0.062 of the cache's
  waits of 32 us or more, against a predicted 0.25 or more. That is
  smaller than main's hottest shard, 0.166.
- The median shard held 16 of 4,953 (0.003), within the predicted 0.01
  or less.
- So the first half of prediction 6 missed and the second held.
- The square-of-share model put about 0.43 of the long waits on the
  hottest shard at 256 shards. The long waits spread far more evenly
  than that.

## What it says

- **The C tail at 8 threads was lock waiting in the two caches, and the
  bundle removes it.** On this runner, main's long waits split between
  the block cache (1.89 per thousand operations) and the table cache
  (2.15). The bundle cut the block cache's to 0.48x and 0.28x; the table
  cache's fell too, but only to 0.50x and 0.81x. The read p99 fell by an order
  of magnitude in both orders, in the timed rounds and in the profile
  runs.
- **The yield-threshold reading from the C off-CPU study is not
  supported here.** That reading said the p99 moves only below about 10
  yields per thousand operations. On this runner main already had 4.99
  yields per thousand operations and still had a 151 us tail.
- **What fell most was the long yields.** Yields that left the thread
  off the CPU for 512 us or more fell from 2.26 per thousand operations
  to 0.32 and 0.20 (7x and 11x fewer).
- **The counted events do not cover main's whole tail.** A p99 of 88 us
  in main's profile run needs 10 reads in a thousand to take 88 us or
  more. The probes counted fewer slow events than that, and the two
  kinds overlap (a yield happens inside a lock wait):
  - lock waits of 32 us or more: 4.03 per thousand operations;
  - switch-outs that kept a thread off the CPU for 32 us or more: 4.30
    per thousand.

  Part of the tail is something these probes do not count. One profile
  run per arm cannot say what.

- **The cost lands on scans and writes.** It is larger at 256 shards
  than at 64 on every failing cell.
- **A reading, not measured: the cost comes from preemption.** In the C
  profile, preemptions that kept a thread off the CPU for 32 us or more
  rose 2.09x and 2.56x. A thread that no longer yields keeps its CPU, so
  long operations (scans, inserts behind them) are more often preempted
  in turn. The profile is C only, so it does not measure E, B or D.
- **A second reading, not measured: the hit rate.** At 256 MiB, 256
  shards are 1 MiB each, and per-shard LRU with skewed traffic can lower
  the block cache's hit rate. The rows do not record it, as the
  prediction's limits said.

## Limits

- **One scored dispatch, on one runner model.** The stop rule ended the
  run there, so the Xeon 6975P-C was not reached. AMD runners again
  showed no C tail.
- **The bundle is not decomposed.** No arm changes only the shard count.
  The table-cache run (`results/2026-12-12-table-cache-std/`, std alone,
  1.05x) was on the other Intel model, so it does not isolate the shards
  here.
- **One profile run per arm.** It has uretprobes and a scheduler
  tracepoint on, and it is not timed against anything.
- **The shard is picked by the cache's own `RandomState` hash.** It is
  seeded per process, so which blocks share a shard differs between runs
  and arms.
- **The E, B and D costs come with no mechanism measured.** Both
  readings above are untested.
