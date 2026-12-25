# Prediction: the amplification row, retried (Dec 24, before any scored job)

Written and pushed before any scored job is dispatched. Once pushed, this
file is not edited; anything it left open goes in a dated addendum at the
end, before the first scored job if it changes a rule. `job.sh` in this
directory is the scored job and `score.py` the scorer; both are pushed
with this file.

The row missed on Dec 23 (`../2026-12-23-scored/outcome.md`): write
amplification at 1,000,000 operations was above 1.20x of RocksDB's in 8 of
48 ratios, in 5 of 8 cells. That result stays as it is. This is a new
attempt on a changed engine, with the same harness, the same bar, and the
same 12 jobs.

## Question

The Dec 23 question, unchanged: is this engine's write and space
amplification within 20% of RocksDB's on YCSB A and F, measured after a
settle, at both a 1,000,000- and a 10,000,000-operation run phase, in all
four of its compaction configurations, in every run?

## Claims

One primary claim and two secondary ones, all scored by `score.py` from
the same 12 jobs.

1. **Primary: the row.** All 16 cells pass on write and on space: the Dec
   23 bar, with the Dec 23 rules for a ratio, a cell and a pass (below).
   The row is met only if this claim is met.
2. **Secondary, the default configuration.** The 4 cells of 1 compaction
   thread with min-overlap (`lsm-1-min`: workloads A and F at both sizes)
   pass on write and on space. This is the engine's default configuration
   at the scored commit, and RocksDB's file pick.
3. **Secondary, write at 1,000,000 operations.** The 8 cells at 1,000,000
   operations pass on write: the figure and size that missed on Dec 23, in
   all four configurations.

A secondary claim that is met is reported as "met for the default
configuration" or "met for write at 1,000,000 operations", never as the
row met. If the primary claim is not met, the row is reported as not met,
whatever the secondary claims do.

## Code

- **Engine:** the source at `1e093d7b79046c2feeef89522e6d3b0273500acb` (`src/`, `Cargo.toml`,
  `Cargo.lock`), a commit of this PR's branch. `job.sh` checks that the
  engine source at the commit it runs is byte-identical to that commit's,
  and stops before any run if not.
- **What changed in the compaction path since the Dec 23 pin
  (`28a551d`):**
  - A level is scored by its bytes less the input of the compactions in
    flight out of it (`Options::score_less_in_flight`, PR 189's option),
    now the default. With 1 compaction thread nothing is in flight when a
    pick is made, so this changes the 4-thread configurations only.
  - Round-robin takes first a file with nothing under it in the next
    level, which moves down with no rewrite, and such a move leaves the
    round-robin cursor where it was.
  - The default file pick is min-overlap (it was round-robin). Every
    scored run names its pick and its thread count, so this changes no
    scored run; it changes which configuration is "the default" in claim
    2.
  The rest of the difference from `28a551d` is main's own history to
  `a70ddcd` (backup, the replicated store's indexes, raft's election seed,
  two clippy fixes), none of it in the compaction or write path.
- **Grandparent-boundary cuts** (`Options::align_compaction_outputs`) are
  off, the default, in every run, as on Dec 23.
- **RocksDB, build and harness tests:** as on Dec 23. RocksDB 8.10.0
  through `librocksdb-sys 0.16`, statistics off, its byte count from the
  operating system; `cargo build --release --features rocksdb-bench --bin
  ycsb` with `RUSTFLAGS="-C target-cpu=x86-64-v3 -C
  target-feature=+pclmulqdq"`; then `cargo test --release --features
  rocksdb-bench --bin ycsb`, and a job whose build or tests fail runs
  nothing.

## Runners and jobs

As on Dec 23 with its addenda, except the dispatch width and the commit:

- **Runner:** GitHub `ubuntu-24.04`, 4 vCPU, through
  `~/Projects/bin/offload` without `-L` (RocksDB 8.10 does not build on
  `ubuntu-latest`, now Ubuntu 26.04). Each job records `lscpu`, `uname
  -a`, `nproc`, memory, disk and `rustc -V`, and `/proc/loadavg` before
  every run. The job's runner image is read from the Actions API when its
  results are collected (`offload_run.txt`).
- **12 jobs:** 6 for workload A and 6 for F, index 1 to 6. Each job is
  one round: the 5 configurations at 10,000,000 run-phase operations,
  then the same 5 at 1,000,000, in cyclic order starting at configuration
  (index - 1) mod 5 of: 1 thread round-robin, 1 thread min-overlap, 4
  threads round-robin, 4 threads min-overlap, RocksDB.
- **Seed:** the job index, for every run in the job.
- **Commit:** every job, and any second attempt, is dispatched by the full
  SHA of the head of this PR's branch that the verifier cleared, before
  the PR merges. That SHA is recorded in each job's `commit.txt` and
  named in the outcome. Commits after `1e093d7b79046c2feeef89522e6d3b0273500acb` on the branch
  change no engine source, and `job.sh` checks that.
- **Dispatch:** in the order A1, F1, A2, F2, ... A6, F6, up to 4 jobs in
  flight at a time, fewer when offload's shared cap leaves less room.
  Offload's timeout is 45 minutes.

## Every runner counts

Unchanged from Dec 23:

- A job that ran counts, whatever CPU it landed on. No run and no job is
  dropped for its value or its runner.
- A job that did not finish all 10 runs is dispatched once more with the
  same workload and index, after the 12. Both attempts are named in the
  outcome, and every ratio from every attempt counts.

## Each run

```
ycsb <engine flags> --workload <a|f> --records 1000000 --value-size 1000
  --threads 8 --ops <10000000|1000000> --seed <job index> --settle-after-run
  --dir ../work --json <rows file>
```

Engine flags: this engine `--engine lsm --compaction-threads <1|4>
--compaction-pick <rr|min>`; RocksDB `--engine rocksdb --rocksdb-stats
off`. No other flag. Every other setting is the harness's, as on Dec 23.
A fresh directory per run, deleted after it.

## What is scored

The Dec 23 rules, applied by the Dec 23 scorer, which `score.py` loads
and calls unchanged:

- **Write amplification:** `run.after_settle.process_write_amplification`.
- **Space amplification:** `run.after_settle.space_amplification`.
- **Ratio:** one run of this engine over RocksDB's run at the same size in
  the same job attempt.
- **Cell:** one configuration of this engine, one workload, one size: 16
  cells. A cell's ratios are every ratio of every attempt of every job for
  that workload.
- **Pass, per cell and per figure:** the cell has a ratio from each of the
  6 job indexes, and every one of its ratios is at most 1.20. A NaN ratio
  fails its cell. A cell missing a job index's ratio and with no ratio
  above 1.20 is "incomplete", which is not a pass.
- **A claim is met** when every cell verdict in its scope is "pass":
  claim 1 over 16 cells on both figures, claim 2 over the 4 `lsm-1-min`
  cells on both figures, claim 3 over the 8 cells at 1,000,000 operations
  on write.
- **Rows are checked against the scored setup** as on Dec 23 (engine,
  workload, operations, records, value size, client threads, seed,
  compaction configuration, RocksDB statistics off, one JSON line), and
  one check more: a row of this engine must say `score_less_in_flight:
  true`. A refused row stops the scoring with an error.

## Checks, reported and not scored

As on Dec 23, for every run of this engine after the settle: the operating
system's count over the engine's own between 0.995 and 1.005; bytes
outside the tree's levels under 60 MB. A run that fails a check is flagged
in the outcome and still counts.

## Reported, not scored

- Both figures at the end of the run phase, at both sizes.
- For each run of this engine: compactions, trivial moves, write stalls
  and stall time, and bytes by output level; for RocksDB its own tables.
- Each job's CPU model, and this engine's write stalls per 10M run beside
  its 10M ratios (see "Expected").
- Throughput is not a result.

## Expected (before any run under this protocol)

From the unscored runs of Dec 24 (`../2026-12-24-explore/README.md`).
Round 3 there ran the engine change, less the default-pick switch that
changes no scored run, with this job's flags: 4 jobs, each with one run
pair at 10M and six at 1M.

| Figure and cells                | Expected median of a cell's ratios | Expected range of single ratios |
| ------------------------------- | ---------------------------------- | ------------------------------- |
| write at 1M, all 8 cells        | 1.01x to 1.15x                     | 0.90x to 1.20x                  |
| write at 10M, min-overlap cells | 0.98x to 1.10x                     | 0.94x to 1.15x                  |
| write at 10M, round-robin cells | 1.00x to 1.22x                     | 0.93x to 1.36x                  |
| space, all 16 cells             | 0.86x to 1.06x                     | 0.80x to 1.10x                  |

Expected verdicts:

- **Claim 1, the row: not met**, on write at 10M with round-robin. In the
  unscored runs, round-robin's 10M ratio depended on the runner: where
  this engine stalled writers 400 times or more in the run it was within
  1.07x, and where it stalled under 100 times it was 1.205x to 1.317x
  with 1 thread (4 of 4 such runs above 1.20) and 1.177x to 1.195x with 4
  threads (none above). Three of the four round-3
  jobs landed on a runner of the second kind. With 12 jobs, at least one
  1-thread round-robin ratio above 1.20 at 10M is expected, most likely
  several; a 4-thread one may follow. If every job lands on a runner
  where the engine stalls, the claim can be met; that is not expected.
  On Dec 23 the same cells passed with a largest ratio of 1.19x.
- **Claim 2, the default configuration: met.** 1 thread with min-overlap
  passed its 4 cells on Dec 23 (write 0.95x to 1.08x) and nothing in its
  path changed: with 1 thread no compaction is in flight at a pick, and
  the round-robin change does not touch it. Round 3: 1M write at most
  1.052x in 24 ratios, 10M write 1.035x to 1.062x.
- **Claim 3, write at 1,000,000 operations: met.** Round 3 had 0 of 96
  ratios above 1.20 across the four configurations, the largest 1.171x (4
  threads, round-robin). That cell is the one most likely to fail the
  claim: a single ratio above 1.20 in 12 fails it, and 1.171x leaves
  0.03x of room.
- **Space:** every cell passes, as on Dec 23.

## What would count against the engine change

- A 1M write ratio above 1.20 in any configuration: claim 3 is then not
  met, and the outcome says which change did not hold up on which runner.
- Any `lsm-1-min` ratio above 1.20: claim 2 is not met, although its code
  path is the Dec 23 one, and the outcome treats it as runner-to-runner
  spread the Dec 23 jobs did not show.
- The outcome compares each cell's largest ratio with its Dec 23 value. A
  cell that passed on Dec 23 and fails now is reported as a regression in
  that cell, beside whatever it gained elsewhere.

## Limits known before the run

- One round per job: each ratio is one run pair, and within-runner
  repeats are not measured.
- The runner's CPU model is not controlled. The expected miss on claim 1
  is a statement about which runners the 12 jobs draw as much as about
  the engine.
- Claim 2's scope is one configuration. It is the default because of the
  evidence above, and it would have been met on Dec 23 had it been the
  default then; what the retry adds for it is a second set of 12 jobs.
