# Write and space amplification within 20% of RocksDB's: outcome (Dec 23)

**Not met.** Write amplification at 1,000,000 operations is above 1.20x in 8 of 48
ratios, in 5 of its 8 cells. Every other cell passes: write at 10,000,000
operations in all 8 cells, and space in all 16, at both sizes. That is the
verdict the prediction expected ("not met", on 1M write, "most likely with
round-robin"); round-robin is in 3 of the 5 failing cells.

## Provenance

- **Prediction:** `prediction.md`, first pushed at `7a70c8a` (04:14Z), with
  addendum 1 at `38c4218` and addendum 2 at `a9ab58d` (04:36Z). The scorer
  `score.py` and its tests (`scripts/test_amp20_score.py`) were pushed with
  addendum 1. PR 176 merged them as
  `df1259a92aef561b24ab5424b1c31551c76f6a1a` at 05:11:14Z. The engine source
  at that commit is `28a551d`'s, and every job's `job.sh` checked that before
  running.
- **Jobs:** dispatched by that SHA from 05:15:03Z, 2 at a time, in the
  prediction's order, on offload's default `ubuntu-24.04` image (addendum 1),
  4 vCPU, with offload's timeout at 45 minutes. The last attempt ended at
  07:12:52Z. `scored/dispatch.log` is the driver's log. Each attempt's
  folder holds its rows, `runs.tsv`, `machine.txt`, `commit.txt`, `job.txt`,
  `offload.json`, `offload.log`, `job_rc.txt` and `offload_run.txt` (the
  GitHub job label and runner, read from the Actions API at collection).
- **13 attempts for 12 jobs.** All 13 ran on `ubuntu-24.04` at
  `df1259a`; `score.py --commit` lists no attempt at another commit. CPUs: Xeon
  6975P-C (a-1, a-2, f-3, f-5), EPYC 9V74 (a-3, a-4-2, f-1, f-2, f-6),
  EPYC 7763 (a-5, a-6, f-4), and Xeon 6973P-C (a-4).
- **a-4 ran nothing.** Offload run 51262695855: `job.sh` exited 101 because
  the harness's own tests failed (25 passed, 1 failed), so no measured run
  started and it contributes no ratios. The failing test is
  `no_compaction_leaves_rocksdb_with_its_flushes_in_l0`
  (`src/bin/ycsb.rs`), which asserts that RocksDB with compaction off leaves
  more than 4 files in L0. It left exactly 4 (4.85 MB), and its own table
  shows one memtable-limit stop. **Inference, not shown:** a stall merged
  two flushes, so a timing-dependent assertion failed. The same test passed
  on the other 12 attempts and in both smoke runs. As the prediction
  requires, the job was dispatched once more after the 12. That attempt,
  a-4-2 (offload 51270815422), passed the tests (26 of 26) and all 10 runs.
- **Every run counts.** No run and no attempt was dropped. The 12 attempts
  that ran give 120 runs: 96 of this engine and 24 of RocksDB, each paired
  with the RocksDB run of its own attempt.
- **Two independent scorings.** `python3 -I analyse.py --json summary.json`
  runs the frozen `score.py` over `scored/` and adds the reported figures
  below. The verifier downloaded every attempt itself and scored the raw rows
  with its own script; its 32 per-cell results matched `score.py`'s.

## Cells

A cell passes on a figure when it has a ratio from each of the 6 job
indexes, and every ratio is at most 1.20. Every cell here has all 6. The
median is reported and does not decide.

| workload | operations | configuration | write: verdict, median (min to max)    | space: verdict, median (min to max) |
| -------- | ---------- | ------------- | -------------------------------------- | ----------------------------------- |
| A        | 10,000,000 | lsm-1-rr      | pass, 1.059 (0.946 to 1.172)           | pass, 0.951 (0.893 to 1.011)        |
| A        | 10,000,000 | lsm-1-min     | pass, 1.040 (0.951 to 1.063)           | pass, 0.949 (0.902 to 1.035)        |
| A        | 10,000,000 | lsm-4-rr      | pass, 1.054 (0.979 to 1.151)           | pass, 0.876 (0.817 to 0.969)        |
| A        | 10,000,000 | lsm-4-min     | pass, 1.029 (0.981 to 1.100)           | pass, 0.882 (0.842 to 0.980)        |
| A        | 1,000,000  | lsm-1-rr      | fail (1 above), 1.160 (1.080 to 1.355) | pass, 0.980 (0.924 to 0.995)        |
| A        | 1,000,000  | lsm-1-min     | pass, 1.027 (1.007 to 1.055)           | pass, 1.028 (0.996 to 1.039)        |
| A        | 1,000,000  | lsm-4-rr      | fail (2 above), 1.126 (0.933 to 1.256) | pass, 1.035 (0.991 to 1.057)        |
| A        | 1,000,000  | lsm-4-min     | pass, 0.949 (0.933 to 1.093)           | pass, 1.055 (1.031 to 1.061)        |
| F        | 10,000,000 | lsm-1-rr      | pass, 1.105 (0.980 to 1.187)           | pass, 0.954 (0.900 to 0.979)        |
| F        | 10,000,000 | lsm-1-min     | pass, 1.029 (0.976 to 1.079)           | pass, 0.955 (0.900 to 1.016)        |
| F        | 10,000,000 | lsm-4-rr      | pass, 1.070 (0.989 to 1.157)           | pass, 0.941 (0.868 to 0.964)        |
| F        | 10,000,000 | lsm-4-min     | pass, 1.058 (1.001 to 1.096)           | pass, 0.945 (0.878 to 1.004)        |
| F        | 1,000,000  | lsm-1-rr      | fail (1 above), 1.170 (1.076 to 1.232) | pass, 0.981 (0.964 to 0.995)        |
| F        | 1,000,000  | lsm-1-min     | pass, 1.026 (0.970 to 1.058)           | pass, 1.024 (0.971 to 1.044)        |
| F        | 1,000,000  | lsm-4-rr      | fail (2 above), 1.156 (0.929 to 1.283) | pass, 1.018 (0.995 to 1.046)        |
| F        | 1,000,000  | lsm-4-min     | fail (2 above), 1.177 (1.076 to 1.244) | pass, 0.998 (0.994 to 1.019)        |

By figure and size (`passes_by_figure_and_size`): write at 10,000,000
passes; write at 1,000,000 fails; space passes at both sizes.

## Against the expected figures

| figure                    | expected cell medians | measured cell medians             | expected single ratios | measured single ratios             |
| ------------------------- | --------------------- | --------------------------------- | ---------------------- | ---------------------------------- |
| space, 1,000,000 settled  | 0.92x to 1.10x        | 0.980x to 1.055x (0 of 8 outside) | 0.88x to 1.15x         | 0.924x to 1.061x (0 of 48 outside) |
| space, 10,000,000 settled | 0.92x to 1.10x        | 0.876x to 0.955x (2 of 8 outside) | 0.85x to 1.20x         | 0.817x to 1.035x (2 of 48 outside) |
| write, 1,000,000 settled  | 1.00x to 1.30x        | 0.949x to 1.177x (1 of 8 outside) | 0.95x to 1.40x         | 0.929x to 1.355x (5 of 48 outside) |
| write, 10,000,000 settled | 0.98x to 1.18x        | 1.029x to 1.105x (0 of 8 outside) | 0.92x to 1.25x         | 0.946x to 1.187x (0 of 48 outside) |

- **Write at 10,000,000:** inside both expected ranges.
- **Write at 1,000,000:** the only cell median outside its range is below
  it: A lsm-4-min at 0.949x. The 5 single ratios outside the range are all
  below 0.95x. None is above 1.40x.
- **Space at 10,000,000:** came in lower than expected. A lsm-4-rr's and A
  lsm-4-min's medians are below 0.92x, and two single ratios are below
  0.85x, which favours this engine.
- **Space at 1,000,000:** inside both ranges.

## Why 1,000,000 operations misses: L2 writes, mostly not one-compaction granularity

The prediction says a 1M miss "that comes from compaction granularity (a run
whose engine did one more L0 to L1 or L1 to L2 compaction than RocksDB's) is
reported as that, and is still a miss". The table below covers each of the
8 ratios above 1.20. It gives the bytes the process wrote beyond RocksDB's,
and both engines' compactions and bytes written by output level, after the
settle, load and run together.

- This engine's figures are from `engine_stats.compaction_by_level`.
- RocksDB's are from its own compaction table (`cfstats`), which prints
  bytes to 0.1 GB. Whether its count includes trivial moves is not checked
  here.

| attempt       | ratio | RocksDB position | extra bytes vs RocksDB | this engine into L1 / L2 (compactions, GB written) | RocksDB into L1 / L2 (compactions, GB written, GB moved at L2) |
| ------------- | ----- | ---------------- | ---------------------- | -------------------------------------------------- | -------------------------------------------------------------- |
| a-1 lsm-1-rr  | 1.355 | 4                | 1.81 GB                | 5, 2.41 / 2, 1.66                                  | 5, 2.0 / 1, 0.1, 0.8                                           |
| f-1 lsm-1-rr  | 1.232 | 4                | 1.30 GB                | 6, 2.45 / 4, 1.64                                  | 6, 2.1 / 4, 0.5, 0.6                                           |
| a-2 lsm-4-rr  | 1.256 | 3                | 1.30 GB                | 5, 1.80 / 8, 1.76                                  | 5, 2.0 / 1, 0.1, 0.8                                           |
| a-3 lsm-4-rr  | 1.256 | 2                | 1.33 GB                | 6, 1.85 / 9, 1.85                                  | 5, 2.0 / 2, 0.2, 0.7                                           |
| f-3 lsm-4-rr  | 1.283 | 2                | 1.44 GB                | 6, 1.85 / 9, 1.85                                  | 5, 2.0 / 1, 0.1, 0.8                                           |
| f-5 lsm-4-rr  | 1.233 | 0                | 1.19 GB                | 5, 1.69 / 8, 1.76                                  | 5, 2.0 / 1, 0.1, 0.8                                           |
| f-3 lsm-4-min | 1.244 | 2                | 1.24 GB                | 6, 1.84 / 8, 1.66                                  | 5, 2.0 / 1, 0.1, 0.8                                           |
| f-5 lsm-4-min | 1.244 | 0                | 1.24 GB                | 6, 1.85 / 8, 1.66                                  | 5, 2.0 / 1, 0.1, 0.8                                           |

- **Into L1** (from L0), the two engines write about the same: 1.69 to
  2.45 GB here against RocksDB's 2.0 to 2.1 GB.
- **Into L2** is where they differ. This engine writes 1.64 to 1.85 GB, and
  RocksDB writes 0.1 to 0.5 GB and moves 0.6 to 0.8 GB there without
  rewriting it. That difference is close to each run's extra bytes, 1.19 to
  1.81 GB.
- **By the prediction's definition, only a-1's 1.355x is granularity.** It
  did one more L1-to-L2 compaction than RocksDB (2 against 1), with the
  same L0-to-L1 count.
- **The other 7 are not "one more compaction":**
  - f-1 did as many compactions into L2 as RocksDB (4 and 4), but rewrote
    more in them.
  - The 4-thread runs did 8 or 9 smaller compactions into L2 against
    RocksDB's 1 or 2.

The same pattern holds across every run, not only the 8 above the bar.
Medians, with ranges over the 12 attempts that ran, after the settle:

| configuration, operations | this engine into L1, GB | RocksDB into L1, GB | this engine into L2 and below, GB | RocksDB into L2 and below, GB |
| ------------------------- | ----------------------- | ------------------- | --------------------------------- | ----------------------------- |
| lsm-1-min, 1,000,000      | 2.37 (2.23 to 2.49)     | 2.0 (1.9 to 2.1)    | 0.22 (0.00 to 0.53)               | 0.3 (0.1 to 0.5)              |
| lsm-1-rr, 1,000,000       | 2.41 (2.35 to 2.45)     | 2.0 (1.9 to 2.1)    | 1.06 (0.39 to 1.66)               | 0.3 (0.1 to 0.5)              |
| lsm-4-min, 1,000,000      | 1.98 (1.63 to 2.02)     | 2.0 (1.9 to 2.1)    | 1.38 (0.00 to 1.81)               | 0.3 (0.1 to 0.5)              |
| lsm-4-rr, 1,000,000       | 1.87 (1.69 to 2.08)     | 2.0 (1.9 to 2.1)    | 1.69 (0.00 to 1.85)               | 0.3 (0.1 to 0.5)              |
| lsm-1-min, 10,000,000     | 6.91 (6.42 to 7.40)     | 6.1 (5.4 to 6.2)    | 0.73 (0.55 to 2.20)               | 1.4 (0.8 to 1.8)              |
| lsm-1-rr, 10,000,000      | 6.87 (6.08 to 7.42)     | 6.1 (5.4 to 6.2)    | 1.42 (0.38 to 4.10)               | 1.4 (0.8 to 1.8)              |
| lsm-4-min, 10,000,000     | 5.97 (5.48 to 6.44)     | 6.1 (5.4 to 6.2)    | 2.58 (0.88 to 3.57)               | 1.4 (0.8 to 1.8)              |
| lsm-4-rr, 10,000,000      | 5.87 (4.92 to 6.75)     | 6.1 (5.4 to 6.2)    | 2.86 (0.86 to 4.95)               | 1.4 (0.8 to 1.8)              |

At 1,000,000 operations:

- Round-robin and both 4-thread configurations write 1.06 to 1.69 GB (cell
  medians) into L2 and below, against RocksDB's 0.3 GB. Their ranges start
  at 0.00 to 0.39 GB: some runs did almost no L1-to-L2 work, and those runs
  pass.
- The configuration matched to RocksDB, 1 thread with min-overlap, writes
  0.22 GB there and passes all 8 of its cells, write medians 1.026x and
  1.027x.

At 10,000,000 operations the L2 difference is a smaller share of a larger
total, and every write ratio is inside.

**Why this engine rewrites L1 into L2 where RocksDB moves files: not
determined.** RocksDB's L2 moves are visible in its table. This engine's
pick (which L1 file goes down, and how much of L2 it overlaps) and its L1
target at the end of the settle were not instrumented in these runs. A
change to the pick is a separate study, with its own prediction.

## By RocksDB's position in the job

The configurations run in cyclic order, so RocksDB sits in each position in
at least one job per workload. Indexes 1 and 6 both put it at position 4,
which is why that column has 16 ratios. Medians of the ratios, with counts:

| operations | figure | RocksDB position 0 | 1                  | 2                  | 3                  | 4                   |
| ---------- | ------ | ------------------ | ------------------ | ------------------ | ------------------ | ------------------- |
| 10,000,000 | write  | 1.055 (8, 0 above) | 1.056 (8, 0 above) | 1.027 (8, 0 above) | 0.985 (8, 0 above) | 1.076 (16, 0 above) |
| 10,000,000 | space  | 0.959 (8, 0 above) | 0.966 (8, 0 above) | 0.897 (8, 0 above) | 0.901 (8, 0 above) | 0.971 (16, 0 above) |
| 1,000,000  | write  | 1.120 (8, 2 above) | 1.068 (8, 0 above) | 1.147 (8, 3 above) | 1.064 (8, 1 above) | 1.124 (16, 2 above) |
| 1,000,000  | space  | 1.012 (8, 0 above) | 1.003 (8, 0 above) | 0.998 (8, 0 above) | 0.999 (8, 0 above) | 1.027 (16, 0 above) |

No position stands out on space or at 10,000,000. At 1,000,000 write, the
ratios above the bar fall in 4 of the 5 positions.

## Checks (reported, not scored)

Over all 96 runs of this engine after the settle:

- the operating system's count over the engine's own was 1.0001 in every
  run (1.000087 to 1.000129), inside [0.995, 1.005];
- the bytes outside the tree's levels were 4,750 to 7,192 B, under 60 MB.

No run was flagged.

## End of the run phase, before the settle (reported, not scored)

| operations | figure | median | min to max     | above 1.20 |
| ---------- | ------ | ------ | -------------- | ---------- |
| 1,000,000  | space  | 1.094  | 0.917 to 1.512 | 14 of 48   |
| 10,000,000 | space  | 1.161  | 0.893 to 1.597 | 19 of 48   |
| 1,000,000  | write  | 1.052  | 0.945 to 1.207 | 3 of 48    |
| 10,000,000 | write  | 0.978  | 0.901 to 1.163 | 0 of 48    |

Before the settle, space is above 1.20 in 33 of 96 runs, as the earlier
studies found: this engine's directory still holds the inputs of running
compactions. After the settle, no space ratio is above 1.06x. Write at the
end of the run is above 1.20 in 3 runs, all at 1,000,000.

## Load phase and stalls (reported, not scored)

- **Load-phase write amplification** (this engine's own count; the load is
  the same 1,000,000 records of 1,000 B in every run) took one of two
  values. It was 2.69 in 85 of 96 runs and 2.22 in 11, across all four
  configurations and both sizes. The load's compaction count does not
  separate the two; the cause was not determined. RocksDB's load figure is
  null with its statistics off, and the rows hold no operating-system count
  for the load alone, so the two engines' load figures are not compared.
- **Write stalls,** counted differently by each engine and not compared:
  - this engine's own stall count was 0 to 2,782 per run (median 421.5 to
    441 by configuration);
  - RocksDB's delays plus stops (its `cfstats`) were 0 to 5 per run.

## Limits

- **One runner image and one harness.** The figures cover GitHub's
  `ubuntu-24.04` runners with 4 vCPU and this harness's settings (64 MiB
  memtables, no compression, RocksDB 8.10 with statistics off). Each job
  index is a different runner draw; no runner was repeated.
- **One size of record set.** 1,000,000 records of 1,000 B; YCSB A and F
  only.
- **RocksDB's per-level bytes** are printed to 0.1 GB, so a per-level
  difference smaller than that is not resolved.
- **The a-4 explanation is inference** (see Provenance). The test's
  threshold is a follow-up and is not changed here, since the job script
  and its commit are frozen.
