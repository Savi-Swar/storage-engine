# Prediction: YCSB A to F against RocksDB at threads = vCPUs, on main e833031 (Dec 30)

Written and pushed before any scored job. Verifier 1 reads `score.py`
before the pin; the pinned commit is the one that adds this directory.

## Why

The README's YCSB margin at threads = vCPUs ("RocksDB is therefore within
1.5x of this engine's ops/s on every YCSB workload at threads = vCPUs on
these CPU models, the lowest ratio 0.88x") and the resume's line ("all 6
YCSB workloads at 0.88x to 1.27x its throughput") come from 13 runner jobs
on Dec 16 and 17:

| workload | run | jobs (CPU model) | at 4 threads, this engine / RocksDB ops/s |
|---|---|---|---|
| A | `2026-12-17-aef-at-vcpus` (code e1b2f9a) | Xeon 6975P-C twice, EPYC 7763 | 0.956 to 0.998; 1.233 to 1.237 |
| B | `2026-12-16-bd-at-vcpus` (code ebe3179) | Xeon 6975P-C, EPYC 9V45 | 0.885 to 0.888; 1.009 to 1.100 |
| C | `2026-12-16-c-at-vcpus` (code 2f222e3) | Xeon 6975P-C, Xeon Platinum 8573C | 0.892 to 0.929; 0.938 to 0.939 |
| D | `2026-12-16-bd-at-vcpus` (code ebe3179) | Xeon 6975P-C, EPYC 9V74 | 0.901 to 0.933; 1.128 to 1.130 |
| E | `2026-12-17-aef-at-vcpus` (code e1b2f9a) | Xeon 6975P-C, Xeon Platinum 8370C | 1.104 to 1.127; 1.256 to 1.274 |
| F | `2026-12-17-aef-at-vcpus` (code e1b2f9a) | Xeon 6975P-C, EPYC 9V74 | 0.949 to 0.950; 1.041 to 1.076 |

Each figure is a job's median paired ratio in each run order, unrounded.

Since then main changed this engine's write path (PR 194, 197, 201) and
its compaction: the default pick went from round-robin to min-overlap and
L1's score now leaves out bytes already being compacted (PR 189, 193), so
the shape of the tree after a load is different. The 100 B fill rerun
(`fillbench/2026-12-30-rocksdb-h2h-main`) measured the write path. This
run measures the six YCSB workloads on main's code.

The site's "never by more than 1.55x" is the Dec 10 laptop run (Apple M4,
RocksDB's statistics off). This run does not repeat it and does not change
that figure.

## What runs, unchanged from Dec 16 and 17

- **Job scripts:** the three Dec 16–17 scripts, byte for byte, one
  workload per job:
  - `results/2026-12-17-aef-at-vcpus/job.sh` with `W=A`, `W=E` or `W=F`;
  - `results/2026-12-16-bd-at-vcpus/job.sh` with `W=B` or `W=D`;
  - `results/2026-12-16-c-at-vcpus/job.sh` for C.
  Each runs its workload at 4 client threads (cell W4) and at 8 (W8), 6
  rounds, both run orders, 1,000,000 records of 1000 B loaded fresh for
  every run, seed 1, each run phase starting on an empty L0, RocksDB's
  statistics off. Operations per run phase: A and F 17,000,000, E
  4,000,000, B, C and D 40,000,000.
- **Build:** both engines built `hwcrc` (x86-64-v3 + PCLMULQDQ); the
  scripts stop unless RocksDB's LOG reports hardware CRC32C and `nproc`
  is 4.
- **Toolchain:** every Dec 16–17 job built with rustc 1.100.1 and GCC
  13.3.0. The runner's default toolchain has moved on, so each job
  installs 1.100.1 and builds with it, as the fill rerun did.
- **RocksDB:** `librocksdb-sys` 0.16.0+8.10.0 (RocksDB 8.10.0) and the
  `rocksdb` crate 0.22.0, unchanged in `Cargo.lock` at all four commits.
  The `mod rocks` block of `src/bin/ycsb.rs`, which opens RocksDB and sets
  every option, is byte-identical at 2f222e3, ebe3179, e1b2f9a and
  e833031. All 13 Dec 16–17 jobs report the same LOG option lines and
  OPTIONS file; the scorer requires each job here to report them too.
- **Driver:** in `src/bin/ycsb.rs` the run phase (`run`), the workload
  specs (`spec`) and both engines' `Store` implementations are identical
  at all four commits. `load` now also records each client thread's id
  for the CPU accounting; the load is not timed into ops/s. The driver's
  defaults for this engine follow the engine's new defaults (min-overlap,
  score less in-flight bytes): these are this engine's changes, which is
  what this run measures.
- **Summaries:** `scripts/h2h_table.py`, `scripts/h2h_aef_table.py` and
  `scripts/h2h_reads_table.py` give the per-order medians, floors and
  verdicts. They are unchanged since e1b2f9a; `h2h_reads_table.py` gained
  the B and D cells after 2f222e3 and C's summary is the same.

The jobs run at the commit that adds this directory to e833031. `score.py`
refuses to score unless that commit's `src/`, `Cargo.toml`, `Cargo.lock`,
the three job scripts and the three summary scripts equal e833031's. Over
those paths e833031 equals c199890, the code the 100 B fill rerun ran
(PRs 203 to 205 changed no code path), so both reruns measure the same
engine.

## Runners, and how the CPU mix differs from Dec 16–17

GitHub assigns each runner's CPU model; it cannot be chosen. On Dec 16–17
every workload had one Xeon 6975P-C job and one job on another model (A
had a second Xeon job). This run has one job per workload, so each
workload is measured on one model, whichever GitHub assigns:

- a workload whose job lands on a model it ran on Dec 16–17 gets a
  like-for-like comparison (Y4, Y5);
- a workload whose job lands on another model gets this run's ratio only,
  with no before;
- the six jobs will not reproduce Dec 16–17's mix, so the spread across
  A to F mixes the code's change with the runners'. The outcome and the
  README say so.

## Jobs and the stopping rule

1. Dispatch 6 jobs at once, one per workload, A to F, with
   `score.COMMAND[w]` verbatim, `-t 90`. Offload's in-flight cap may hold
   some back; the dispatch times are recorded.
2. Every job that completes is scored and reported, whatever CPU it drew.
   No job is dropped or rerun because of its CPU or its numbers.
3. A job that fails (a nonzero exit, a failed run, missing rows, or Y7
   failing) is replaced once, by a job of the same workload, dispatched
   after the failure is known. A workload whose replacement also fails is
   reported as not measured. At most 8 jobs in all; at most 6 are scored,
   one per workload.
4. `dispatched.txt` lists every job as `<workload> <run id>`, appended as
   each goes out.

A cell whose shortest run phase is under 20 s is reported, not scored (as
on Dec 17).

## Predictions (this engine / RocksDB ops/s, the median paired ratio of each run order)

- **Y1. RocksDB within 1.5x, the README's and resume's claim:** in every
  scored job, both orders' W4 ratios are at least 1/1.5 (0.667).
- **Y2. The lowest W4 ratio** across the scored jobs is at least 0.80.
- **Y3. Bands per workload at 4 threads, on whatever model is drawn:**
  both orders' W4 ratio inside
  A 0.85 to 1.50, B 0.75 to 1.25, C 0.75 to 1.10, D 0.75 to 1.30,
  E 0.95 to 1.45, F 0.85 to 1.50.
- **Y4. Like for like** (a workload whose job lands on a model that
  workload ran on Dec 16–17): with m the larger of the two jobs' W4 rate
  floors,
  - B, C and D (95 to 100% reads): both orders' W4 ratio within a factor
    1 ± m of the Dec 16 job's median W4 ratio on that model;
  - A, E and F: both orders' W4 ratio at least (1 − m) times the Dec 16–17
    median W4 ratio on that model (not lower beyond the noise).
- **Y5. RocksDB did not change:** on each like-for-like pair, RocksDB's
  median W4 ops/s is within m of its Dec 16–17 median.
- **Y6. Read tails on the read workloads:** in the B, C and D jobs, both
  orders' W4 read p99 ratio is at most 1.50.
- **Y7. Same build and options:** every job is built `hwcrc` with rustc
  1.100.1 and GCC 13.3.0, reports `Supported on x86`, runs its command
  verbatim at one commit, and its RocksDB LOG option lines and OPTIONS
  file equal the Dec 16 B job's on the Xeon 6975P-C (`49898032217`).

The 8-thread cells (W8), the other read and write p99s and E's scan p99
are reported, not predicted.

## Scoring and what is published

`score.py` scores Y1 to Y7 from the committed runner folders and writes
`scored.json`. The outcome reports every prediction, held or missed.

**README rule.** The row 12 sentence giving RocksDB's margin at threads =
vCPUs (from "With B, C and D, RocksDB is therefore within 1.5x" to the
lowest ratio) is replaced by this run's figures, dated Dec 30, led by the
job with the lowest W4 ratio (its workload and CPU model), whether it is
higher or lower than Dec 16–17's 0.88x. If Y1 fails, the sentence says
which workload on which model RocksDB beat by more than 1.5x. The per-workload Dec 16–17
figures in that row stay, marked as Dec 16–17 on their commits; for a workload
this run measured like for like, the Dec 30 figure is given beside its
Dec 16–17 figure. Ratios of this engine round down, Dec 16–17's figures
as the "before" of a change round up, read p99 ratios round up.

## Addendum, Dec 30 05:00 UTC (before the pin)

Control approved the plan with three conditions. None changes a band, the
scorer or a scored command.

1. **Raw results after every round.** Each job script already writes every
   run's row (`rows/<run>.json`), log and `runs.tsv` line as that run ends,
   and offload runs the command under `timeout` and uploads `$OUT` in a step
   that runs whatever the command did. A job stopped by its `-t 90` limit or
   by a failure therefore keeps every run it finished. A runner lost outright
   uploads nothing; that job is a failed job under the replacement rule.
2. **A dry run first.** `dry.sh` runs as one unscored offload job at the
   pinned commit, with `score.TOOLCHAIN` in front and `-t 40`. It runs each
   of the three job scripts once (W=A, W=B and C) from a copy changed in two
   lines only: `ROUNDS=1`, and 1,000,000 operations for A and 2,000,000 for
   B and C. It prints one RESULT line per script. The scored jobs go out only
   after all three lines read `rc=0 rows=4 runs_failed=0 summary=ok`. The dry
   run is not in `dispatched.txt`, counts towards neither the 6 scored jobs
   nor the 8 in all, and none of its figures is published. If it fails, any
   fix is a new commit before the scored jobs, and the three job scripts are
   never changed.
3. **Room in the offload pool.** A scored job is dispatched only if at least
   2 of the pool's 6 slots stay free after it, so the six go out in waves
   (A to F, in that order) rather than all at once. When a job is dispatched
   changes nothing in how it is scored.

## Addendum, Dec 30 05:10 UTC (before the pin, after Verifier 1's read)

Three clarifications. No band, threshold or scored command changes.

- **Which commit the jobs run at.** This directory came in 67aa146, and
  test and addendum commits followed. The dry run and the scored jobs run
  at the head Verifier 1 clears. Where this file says "the pinned commit"
  or "the commit that adds this directory", read that head. `score.py`
  checks that its code paths equal e833031's either way.
- **Y4's "before".** The Dec 16–17 median W4 ratio in Y4 is the median
  over both orders of every Dec 16–17 job of that workload on that model.
  For A on the Xeon 6975P-C that pools four per-order ratios from two
  jobs. Y5's RocksDB rate before is pooled the same way.
- **Y7 counts every job that ran.** That includes a job that failed Y7 and
  was replaced, so a passing replacement still leaves Y7 missed. A
  replacement restores the workload's figures for Y1 to Y6, not Y7.

## Addendum, Dec 30 05:15 UTC (before the pin, Verifier 1's read of cf23344)

Two corrections to the first addendum. No band, threshold or scored
command changes.

- **The dry run runs two rounds, not one.** Each job script alternates
  which engine runs first by round, and the summary scripts need both
  orders, so one round can never produce a summary. Verifier 1 confirmed
  this on the Dec jobs' round-1 rows. `dry.sh` now copies each job script
  with `ROUNDS=2` (still two changed lines, with the same operation counts),
  and passes when all three RESULT lines read
  `rc=0 rows=8 runs_failed=0 summary=ok`.
- **Replacements come after all six first jobs.** The waves of point 3 go
  out A to F, and a replacement for a failed job is dispatched only after
  all six first jobs are out. The first six in `dispatched.txt` are then
  A to F once each, as `check_stopping` requires.
