# The Dec 8 build against main on one runner (prediction, Dec 10)

Written and committed before the run.

## Question

This engine's amplification at 10,000,000 operations was not the same on
Dec 8 and Dec 10:

|                                                     | Dec 8, paired-3 head (run 48103477576) | Dec 10, main at b6c0f44 (run 48547698810) |
| --------------------------------------------------- | -------------------------------------- | ----------------------------------------- |
| write amp, A and F, 8 configurations                | 2.72 to 3.12 (engine's count)          | 3.13 to 3.39 (operating system's count)   |
| space amp                                           | 1.53 to 1.77                           | 1.26 to 1.37                              |
| compaction's writes, fraction of the client's bytes | 1.18 to 1.58                           | 1.58 to 1.83                              |
| write stalls a run                                  | 117 to 1,649                           | 0                                         |

The runner differed, and main has changed since the Dec 8 build. The Dec
10 run did not separate the two (`docs/amplification.md`, "With RocksDB's
statistics off"). This run does: both builds on one runner, back to back.

## Setup

- **base:** 787ea63, the Dec 8 paired-3 head. Its source is the flush
  change; the commit itself only removed workflows on a profile branch.
- **head:** main (792e0c4) plus this prediction.
- **Script:** `scripts/amp_study.sh` with `BASE_BIN`, `AMP_OPS=10000000` and
  `AMP_ROCKSDB_STATS=off`. Workloads A and F, 4 rounds. Every configuration
  of this engine (1 or 4 compaction threads, round-robin or min-overlap) runs
  on both builds back to back, and the script alternates which build goes
  first. RocksDB runs once per round as the runner's reference.
- **Write amplification:** the engine's own count for both builds, since the
  base has no operating-system count. The head's rows also carry the
  operating system's count, and the ratio of the two is reported.
- **Measurement point:** both builds read the run phase right after its last
  operation, with no settle, as on Dec 8 and Dec 10.

## What changed between the builds on this path

On a single-node YCSB run, which has no exempt prefix and no shard bounds:

- Flush and compaction outputs record their first and last key outside the
  exempt prefix (`PlainTracker`, 834deca). With no prefix and no bounds,
  this changes no compaction decision.
- A failpoint in group commit is a test-only branch (d2867d9 and later).
- The harness reads its own figures first, then calls sync() and reads the
  operating system's count. The base does not call it.

None of these should change what compaction writes.

## Prediction

Head over base, medians, given separately for the rounds where the base
ran first and the rounds where the head ran first:

| measure                                             | predicted, every configuration, each order |
| --------------------------------------------------- | ------------------------------------------ |
| write amp (engine's count)                          | 0.95x to 1.05x                             |
| space amp                                           | 0.90x to 1.10x                             |
| compaction's writes, fraction of the client's bytes | 0.90x to 1.10x                             |
| write stalls                                        | the same order of magnitude in both builds |

So the Dec 8 to Dec 10 change was the runner's, not the code's. I expect
this runner to look like one of the two days for both builds, and which day
it resembles to be decided by its stall count.

## Decision rule

| result                                                               | conclusion                                                             |
| -------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| All 8 configurations inside the write and space bands in both orders | The docs say the change between Dec 8 and Dec 10 came from the runner. |
| Any configuration outside a band, on the same side in both orders    | The code changed it. The next step is to bisect 834deca and d2867d9.   |
| Otherwise                                                            | Not separated, and reported as such.                                   |

## Limits known before the run

- One runner, 4 rounds.
- If this runner does not stall, a difference that shows only when
  compaction falls behind cannot appear.
