# Prediction: the spin handoff against reads and synced writes (Dec 16)

This is the second prediction for this change, written after
`outcome.md` and before any run it predicts. `prediction.md` is
unchanged.

## Why

The fill A/B (`outcome.md`) found the spin handoff faster:

- fillrandom 1.446 to 1.671 times B;
- fillseq 1.472 to 1.938 times B.

The cost was busy cores: 0.93 to 0.96 of 4 vCPUs against 0.57 to 0.64.

The change sets a default (`Options::handoff_spin`, 50 µs) and the
README publishes YCSB figures, so two cases the fill did not measure
gate the merge:

- **mixed reads and writes**, where cores the spinners keep busy are
  cores readers need;
- **synced writes**, where a group holds the writer lock through an
  fsync far longer than 50 µs, so waiters spin out the budget and then
  park: CPU spent for nothing.

## What is run

`job-reads.sh`, on 3 runner jobs (4 vCPUs each). B is the engine at
542ae64 (main) and C is the engine on this branch. Both are built on
the same runner from the same harness file (`src/bin/ycsb.rs` of this
branch, copied over B's). The job checks that every other difference
between them is in `src/db.rs` and `src/rt.rs`.

The harness gains `--sync` (this engine: `SyncPolicy::Always`, an fsync
per write group), which the published runs never set.

| Cell | Workload                                                                                      |
| ---- | --------------------------------------------------------------------------------------------- |
| A    | YCSB A: 50% reads, 50% updates, zipfian; 1,000,000 records of 1000 B and 1,000,000 operations |
| B    | YCSB B: 95% reads, 5% updates; otherwise as A                                                 |
| Y    | fillrandom with `--sync`, 50,000 records of 100 B, write path timed                           |

- A and B use the README's configuration: 8 client threads, 64 MiB
  memtable, 256 MiB cache, plus `--settle-l0-empty`, so each run phase
  starts with an empty L0.
- 6 rounds. Odd rounds run B first in every cell, even rounds C first,
  so each order has 3 rounds. Seed 1 everywhere, so B and C get the
  same keys.
- Every run's row is kept as it finishes, with its exit code.
- Ratios are C / B, paired within a round. The median per order is
  scored on each job separately.

## Noise floors, per job

- **ops/s floor:** the widest spread, (max − min) / median, of one
  binary's ops/s (writes/s for Y) over the 3 runs of one order, taken
  over cells A, B and Y, both binaries and both orders.
- **read p99 floor:** the same spread of the read p99 over cells A and B.

## Predictions

| #   | Measure                        | Range        |
| --- | ------------------------------ | ------------ |
| R1  | A ops/s, C/B                   | 0.95 to 1.20 |
| R2  | A read p99, C/B                | 0.85 to 1.25 |
| R3  | A update p99, C/B              | 0.60 to 1.10 |
| R4  | B ops/s, C/B                   | 0.97 to 1.05 |
| R5  | B read p99, C/B                | 0.90 to 1.15 |
| R6  | Y writes/s, C/B                | 0.90 to 1.10 |
| R7  | Y follower spin share, C       | 0.00 to 0.30 |
| R8  | Y process CPU per write, C/B   | 1.00 to 1.60 |
| R9  | ops/s noise floor, each job    | under 10%    |
| R10 | read p99 noise floor, each job | under 25%    |

The reasoning behind each:

- **A (R1–R3).** Half the operations are writes, so groups form and
  followers spin. Updates should gain, as in the fill, but less: A's
  writes are spread among reads. Readers lose some CPU to the spinners.
  I expect the two to roughly cancel on ops/s, with the read tail
  anywhere from slightly better to slightly worse.
- **B (R4, R5).** With 5% writes, a writer rarely queues behind a leader,
  so little spinning happens and both arms should look alike.
- **Y (R6–R8).** A group's fsync takes far longer than 50 µs, so most
  followers spin the whole budget and then park, which is extra CPU per
  write. Writes/s should hardly move, because the fsync sets the pace.

## Merge rule (the gate control set)

On every job and in both orders:

- for A and B, C/B ops/s ≥ 1 − that job's ops/s floor, and C/B read p99
  ≤ 1 + that job's read p99 floor;
- for Y, C/B writes/s ≥ 1 − that job's ops/s floor;
- every run exits 0, and C's tests pass on the runner.

If A or B misses, the spin becomes conditional (a shorter budget, or
spinning only when the writer queue is non-empty), and this is run
again before any merge. If Y misses alone, the spin is skipped for
synced writes and Y is run again.

## Reading a miss

| What happens                               | Likely cause                                                            |
| ------------------------------------------ | ----------------------------------------------------------------------- |
| R2 or R5 above its range while ops/s holds | spinners delay readers' wake-ups: the tail pays and the mean does not   |
| R1 below 0.95                              | lost reader CPU outweighs faster updates                                |
| R6 below 0.90                              | spinning slows the fsync path itself (the leader waits for a core)      |
| R7 above 0.30                              | groups finish inside 50 µs, so the runner's fsync is fast (cached disk) |
