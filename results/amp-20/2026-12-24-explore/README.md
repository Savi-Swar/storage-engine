# Amplification row, retry: exploratory runs (Dec 24) — UNSCORED

UNSCORED. No prediction was written before these runs. They were run to
find why write amplification at 1,000,000 operations missed on Dec 23
(`../2026-12-23-scored/outcome.md`) and to try engine changes. They are not
a result for the row and README.md does not cite them. The scored retry is
`../2026-12-24-retry/`, whose prediction takes its expected ranges from the
tables below.

## Runs

Ten jobs on GitHub's `ubuntu-24.04` runners (4 vCPU) through
`~/Projects/bin/offload`, with the Dec 23 scored job's harness and flags
(`../2026-12-23-scored/job.sh`): `ycsb`, 1,000,000 records of 1,000 B, 8
client threads, `--settle-after-run`, RocksDB 8.10.0 with statistics off
and its CRC32C in hardware, both engines' bytes from the operating
system's count. Each job is one runner. Within a job every repetition
runs each configuration once, RocksDB included, in a rotating order with
one seed; a ratio is this engine's figure over RocksDB's in the same
repetition. Every lsm run has `--trace-picks`, which records each
compaction pick and changes none.

| Round | Folders                              | Commit    | Script        | Configurations                                                                 | Repetitions                    |
| ----- | ------------------------------------ | --------- | ------------- | ------------------------------------------------------------------------------ | ------------------------------ |
| 1     | `r1-a`, `r1-f`                       | `a70ddcd` | `explore1.sh` | the Dec 23 four, plus `-s` (`--score-less-in-flight`) for 1 rr, 4 rr and 4 min | 3 at 1M                        |
| 2     | `r2-a2`, `r2-f2`, `r2-a3`, `r2-f3`   | `a70ddcd` | `explore2.sh` | 1 rr, 1 min, 4 rr `-s`, 4 min `-s`                                             | 1 at 10M, then 6 at 1M         |
| 3     | `r3-a4`, `r3-f4`, `r3-a5`, `r3-f5`   | `92a5c99` | `explore3.sh` | the Dec 23 four, no extra flag                                                 | 1 at 10M, then 6 at 1M         |

`a70ddcd` is main. `92a5c99` is the retry branch before its last commit:
round-robin takes a file with nothing under it first and such a move
leaves its cursor alone, and levels are scored less their in-flight
compaction input by default (PR 189's option). The folder name's letter
is the workload and its digit the `JOB` value; `offload_run.txt` is the
Actions run.

`python3 -I ratios.py` prints the three tables below from the rows.

## What they show

Ratios above 1.20 at 1M, the largest 1M ratio, the 10M ratio of each job,
and the largest space ratio at either size:

| round | config | 1M write ratios above 1.20 | 1M write, max | 10M write, each job | space, max of all |
|---|---|---|---|---|---|
| r1 | lsm-1-min | 0 of 6 | 1.053 | - | 1.029 |
| r1 | lsm-1-rr | 0 of 6 | 1.115 | - | 1.021 |
| r1 | lsm-1-rr-s | 0 of 6 | 1.168 | - | 1.027 |
| r1 | lsm-4-min | 3 of 6 | 1.244 | - | 1.057 |
| r1 | lsm-4-min-s | 0 of 6 | 1.130 | - | 1.024 |
| r1 | lsm-4-rr | 3 of 6 | 1.283 | - | 1.069 |
| r1 | lsm-4-rr-s | 0 of 6 | 1.160 | - | 1.001 |
| r2 | lsm-1-min | 0 of 24 | 1.072 | 0.990 0.997 0.999 1.055 | 1.048 |
| r2 | lsm-1-rr | 7 of 24 | 1.355 | 0.995 0.992 1.036 1.205 | 1.026 |
| r2 | lsm-4-min-s | 0 of 24 | 1.097 | 0.995 1.017 1.016 1.093 | 1.048 |
| r2 | lsm-4-rr-s | 0 of 24 | 1.168 | 1.012 1.008 1.010 1.179 | 1.022 |
| r3 | lsm-1-min | 0 of 24 | 1.052 | 1.062 1.062 1.062 1.035 | 1.046 |
| r3 | lsm-1-rr | 0 of 24 | 1.113 | 1.212 1.213 1.317 1.015 | 1.039 |
| r3 | lsm-4-min | 0 of 24 | 1.097 | 1.100 1.105 1.093 1.044 | 1.063 |
| r3 | lsm-4-rr | 0 of 24 | 1.171 | 1.195 1.177 1.184 1.061 | 1.018 |

1. **Four threads at 1M: the in-flight score.** On main, 4 threads put 3
   of 6 ratios above 1.20 with either picker (round 1). With levels scored
   less their in-flight input, none of 6 (round 1) and none of 48 (round
   2) is above. This is the option PR 189 added and scored on the pick
   study; round 3 runs it as the default.
2. **One thread with round-robin at 1M: merges made while a free move was
   open.** On main it has 7 of 24 ratios above 1.20, all on F (round 2).
   The pick traces show why: where round-robin merged a level-1 file into
   level 2, another level-1 file had nothing under it and could have moved
   down with no rewrite (`best_overlap_ratio` 0 on the pick). At 10M that
   was 15 of 26 level-1 merges in round 2; one such pick at 1M read 0.83 GB
   of level 2. With free moves taken first, and a free move
   no longer advancing the cursor, round 3 has no such pick with 1 thread
   and 0 of 24 ratios above 1.20 (largest 1.113).
3. **Round-robin at 10M is not fixed by that, and depends on the
   runner.** On the runners where this engine stalled writers 400
   times or more in the run (EPYC 9V45, Xeon 6975P-C and 6973P-C), every
   configuration is within 1.07x of RocksDB at 10M. On the runners where
   it stalled under 100 times (EPYC 7763, Xeon 8370C), round-robin with 1
   thread is at 1.205x on main and 1.212x, 1.213x and 1.317x on the
   branch; with 4 threads 1.177x to 1.195x. No free move was open at
   those merges. Round-robin's level-1 merges there read 4.5 to 6.1 GB of
   level 2 for 0.81 to 0.88 GB pushed down; min-overlap's read 1.61 to 1.65 GB for
   0.54 to 0.61 GB. A round-robin file is whichever comes next, wide or
   narrow; min-overlap takes the one with the least under it. On those
   runners min-overlap is at 1.055x to 1.062x with 1 thread and 1.093x to
   1.105x with 4.
4. **Space** is at most 1.07x in every run of every round.

## What the retry does with this

- The engine change on the retry branch is items 1 and 2, and the default
  file pick becomes min-overlap (item 3; `docs/amplification.md`, "The
  default becomes min-overlap").
- The retry's prediction expects the all-configuration bar to miss again,
  on round-robin at 10M when a job lands on a runner of the second kind,
  and scores the default configuration as a secondary claim.

## Limits

- One 10M repetition per job, so each 10M ratio is one run pair.
- Rounds 1 and 2 ran main; only round 3 ran the branch, on four runners
  of three CPU models. Round 3's Xeon 8370C figure (1.317x) has no run of
  main on that model beside it.
- The rounds differ in configurations and commit, so a round-to-round
  difference is not an A/B; the per-pick traces are what tie item 2 to
  its cause.
