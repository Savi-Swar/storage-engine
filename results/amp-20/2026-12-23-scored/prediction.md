# Prediction: write and space amplification within 20% of RocksDB's (Dec 23, before any scored job)

Written and pushed before any scored job is dispatched. It freezes the
draft in `results/amp-20/PREDICTION-DRAFT.md` (at `28a551d`), with its open
choices settled below; the reasoning is in `docs/amp-20.md`. `job.sh` in
this directory is the scored job. `score.py` will be pushed before the
first scored job is dispatched, and must apply the rules below as written.
Once pushed, this file is not edited; anything it left open goes in a dated
addendum at the end, before the first scored job if it changes a rule.

## Question

Is this engine's write and space amplification within 20% of RocksDB's on
YCSB A and F, measured after a settle, at both a 1,000,000- and a
10,000,000-operation run phase, in all four of its compaction
configurations, in every run? This is the roadmap row "Write and space
amplification measured and within 20% of RocksDB's at the same workload"
under control's rule of Dec 22: every settled ratio at most 1.20, both
sizes, both figures, each run paired with RocksDB on the same runner.

## Code

- **Engine:** the source of main at
  `28a551d7d544e97d6cd87fe962bfe3699bb96ea7` (`src/`, `Cargo.toml`,
  `Cargo.lock`), with its defaults except the configuration flags below.
  The jobs run at the merge commit of the PR that adds this file; `job.sh`
  checks that the engine source there is byte-identical to `28a551d` and
  stops before any run if not.
- **Grandparent-boundary cuts** (`Options::align_compaction_outputs`) are
  off, the default, in every run. No run passes `--align-outputs`.
- **RocksDB** 8.10.0 through `librocksdb-sys 0.16`, statistics off
  (`--rocksdb-stats off`), its byte count from the operating system.
- **Build:** `cargo build --release --features rocksdb-bench --bin ycsb`
  with `RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"`,
  so RocksDB's CRC32C runs in hardware (`docs/rocksdb-build-audit.md`); the
  same binary runs both engines. Then the harness's own tests
  (`cargo test --release --features rocksdb-bench --bin ycsb`); a job whose
  build or tests fail runs nothing.

## Runners and jobs

- **Runner:** GitHub `ubuntu-latest`, 4 vCPU, through
  `~/Projects/bin/offload -L`. Each job records `lscpu`, `uname -a`,
  `nproc`, memory, disk and `rustc -V` (`machine.txt`), and
  `/proc/loadavg` before every run (`runs.tsv`).
- **12 jobs:** 6 for workload A and 6 for workload F, job index 1 to 6 for
  each. Each job is one round: the 5 configurations at 10,000,000
  run-phase operations, then the same 5 at 1,000,000.
- **Dispatch:** 2 jobs at a time, the offload budget, all at the same
  commit, in the order A1, F1, A2, F2, ... A6, F6. The draft's "dispatched
  together" is replaced by this, because at most 2 of this session's
  offload runs may be in flight.
- **Time per job:** the build about 6 to 7 minutes (6 m 17 s on Dec 10);
  at 10M this engine 43 to 54 s per run and RocksDB 88 to 208 s (the Dec
  10 statistics-off runner rows), plus each settle; under 2 minutes for
  the five 1M runs. About 14 to 20 minutes per job; offload's timeout is
  set to 45. Every run's JSON line is written as soon as the run ends, so a
  runner killed midway keeps what it finished.
- **Order within a job:** the configurations 1 thread round-robin, 1
  thread min-overlap, 4 threads round-robin, 4 threads min-overlap and
  RocksDB run in cyclic order starting at configuration (index - 1) mod 5,
  the same order at both sizes, so RocksDB runs in each of the five
  positions in at least one job of each workload. Ratios are also reported
  by RocksDB's position.
- **Seed:** the job index, for every run in the job, so both engines in a
  job see the same key sequence.

## Every runner counts

- A job that ran counts, whatever CPU it landed on. No run and no job is
  dropped for its value or its runner.
- A job that did not finish all 10 runs (the runner never came, was
  cancelled, or a build, test or run failed) is dispatched once more with
  the same workload and index, after the 12. Both attempts are named in the
  outcome.
- Every ratio from every attempt counts (see "Cell"): a second attempt
  adds ratios, it does not replace the first's.

## Each run

```
ycsb <engine flags> --workload <a|f> --records 1000000 --value-size 1000
  --threads 8 --ops <10000000|1000000> --seed <job index> --settle-after-run
  --dir ../work --json <rows file>
```

Engine flags: this engine `--engine lsm --compaction-threads <1|4>
--compaction-pick <rr|min>`; RocksDB `--engine rocksdb --rocksdb-stats
off`. Every other setting is the harness's (64 MiB memtables, 256 MiB L1,
multiplier 10, 64 MiB files, no compression, RocksDB with static level
targets and `max_background_jobs = 2`). A fresh directory per run, deleted
after it.

## What is scored

- **Write amplification:** `run.after_settle.process_write_amplification`,
  the operating system's count of the bytes the process wrote over the
  client's bytes, load and run together; the same field for both engines.
- **Space amplification:** `run.after_settle.space_amplification`, the
  directory's bytes after the settle over the live logical bytes.
- **Ratio:** one run of this engine over RocksDB's run at the same size in
  the same job attempt.
- **Cell:** one configuration of this engine, one workload, one size: 4 x 2
  x 2 = 16 cells. A cell's ratios are every ratio of every attempt of every
  job for that workload: at least 6, one per job index, when every job
  finished.
- **Pass, per cell and per figure:** the cell has a ratio from each of the
  6 job indexes, and every one of its ratios is at most 1.20. A cell
  missing a job index's ratio does not pass; it is reported as incomplete.
  The median is reported beside the verdict and does not decide.
- **The row is met** only when all 16 cells pass on write and on space.
  Met on one figure, or at one size, is reported as that and the row is
  not met. A miss at 1M that comes from compaction granularity (a run
  whose engine did one more L0 to L1 or L1 to L2 compaction than
  RocksDB's) is reported as that, and is still a miss.

## Checks, reported and not scored

For every run of this engine, after the settle:

- the operating system's count over the engine's own count
  (`run.after_settle.process_bytes_written_total` over
  `run.after_settle.bytes_written_total`) between 0.995 and 1.005;
- bytes outside the tree's levels (`run.after_settle.disk_bytes` minus the
  sum of the bytes, the second element of each (file count, bytes) entry,
  of `run.after_settle.engine_stats.levels`, as in
  `results/compaction/2026-12-10-offtree/`) under 60 MB.

A run that fails a check is flagged in the outcome and still counts.

## Reported, not scored

- Both figures at the end of the run phase (`run`, before the settle), at
  both sizes.
- Load-phase write amplification per configuration, and this engine's
  bytes by output level (`engine_stats.compaction_by_level`).
- Compactions per level for this engine, and write stalls per run for both
  engines. Throughput is not a result.

## Expected figures (ranges, before any run under this protocol)

Copied from the draft, unchanged. At 10M settled no study has run; the
ranges start from the 10M end-of-run figures in `docs/amplification.md`
(write 0.96x to 1.17x across the Dec 8 and Dec 10 runners; space 0.95x to
1.03x on the stall-free Dec 10 runner and up to 1.39x on a stalling one)
and widen them by what a settle can add: at 10M one compaction is about
0.06 of write amplification, about 2% of the ratio.

| Figure             | Expected median of the ratios, every cell | Expected range of single ratios |
| ------------------ | ----------------------------------------- | ------------------------------- |
| write, 10M settled | 0.98x to 1.18x                            | 0.92x to 1.25x                  |
| space, 10M settled | 0.92x to 1.10x                            | 0.85x to 1.20x                  |
| write, 1M settled  | 1.00x to 1.30x                            | 0.95x to 1.40x                  |
| space, 1M settled  | 0.92x to 1.10x                            | 0.88x to 1.15x                  |

Expected verdict under the every-run rule: **not met**. Write at 1M is
expected to put at least one run above 1.20 (the Dec 10 settled 1M runs
had cell medians of 1.11x to 1.28x, 5 of 8 above, and single runs up to
1.36x), most likely with round-robin. Write at 10M is expected inside in
most cells, with round-robin closest to the line (its 10M end-of-run
medians were 1.15x to 1.17x on Dec 10). Space is expected inside at both
sizes.

## Choices the draft left open, settled here

- **Sizes and rule** (control, Dec 22): both sizes scored, every run at
  most 1.20, the grandparent-boundary option off.
- **Configurations:** all four of this engine's are scored. Scoring only
  the default and the RocksDB-matched one (1 thread, min-overlap) would be
  easier to meet and is not used.
- **Jobs:** 6 jobs per workload with one round each, for runner-to-runner
  spread, rather than 3 jobs with 2 rounds. Each job index is a different
  runner draw; within-runner repeats are not measured.
- **Dispatch, re-dispatch and incomplete cells:** as above. These were not
  in the draft.

## Addendum, 2026-12-23 (before any scored job)

Added after the verifier's first read of `7a70c8a` and an unscored smoke
run of `job.sh`, before any scored job was dispatched. The text above is
unchanged; where this addendum differs, it rules.

1. **Runner image: `ubuntu-24.04`, not `ubuntu-latest`.** The smoke run
   (offload 51245391747 at `7a70c8a`: `job.sh` with records and
   operations shrunk in the runner, workload F, index 2, on
   `ubuntu-latest`) stopped at the build with exit 100: RocksDB 8.10's
   `trace_replay/trace_record.cc` does not compile with that image's C++
   compiler (`ubuntu-latest` is now Ubuntu 26.04). Every scored job is
   therefore dispatched with offload's default image, `ubuntu-24.04`
   (`~/Projects/bin/offload` without `-L`), still 4 vCPU. That is the image
   the Dec 10 settled study ran on (`results/compaction/2026-12-10-offtree/`,
   offload run 48569308608), whose figures the expected ranges start from.
   Nothing else about the jobs changes.
2. **Time per job, corrected.** RocksDB's 10M runs with statistics off took
   87.5 to 96.0 s on the Dec 10 runner
   (`results/compaction/2026-12-10-linux-statsoff/runner/ycsb-10m.jsonl`);
   the 160 to 208 s rows quoted above as "88 to 208 s" include runs with
   statistics on, which no scored job uses. The Dec 10 runner builds took
   6 m 17 s, 6 m 39 s and 8 m 04 s, not "6 to 7 minutes". The estimate is
   about 15 to 17 minutes per job plus the settles; offload's timeout stays
   at 45.
3. **The commit, by SHA.** Every scored job, and any second attempt, is
   dispatched by the full SHA of the merge commit of the PR that adds this
   file, not by a branch name. A later commit on main does not change
   which commit a job runs.
4. **Merge order.** PR 175 changes `src/replicated/`. It merges only after
   the merge commit of this PR exists, so the engine source at that commit
   is `28a551d`'s and `job.sh`'s source check passes.
5. **`score.py`** is in this directory, pushed with this addendum, with its
   tests in `scripts/test_amp20_score.py`. The tests use made-up rows: two
   attempts of one index, a cell missing an index, a run with no RocksDB
   pair, a failed check that still counts, a single run above the bar
   failing a cell whose median is inside, and space scored apart from
   write. One more test runs committed Dec 10 settled rows through it.
   Whether a 1M miss comes from compaction granularity is decided in the
   outcome from the per-level counts it reports; it does not decide that.

## Addendum 2, 2026-12-23 (before any scored job)

After the verifier's read of `38c4218`. No scoring rule changes.

1. **`score.py` reports what the prediction lists as reported, not
   scored.** At `38c4218` it did not, although addendum item 5 said the
   granularity question is decided from "the per-level counts it
   reports". It now copies, under `reported` and without the verdict
   reading them: each run's load-phase write amplification; for this
   engine after the settle, its compactions, trivial moves, write stalls,
   stall time and `compaction_by_level`; for RocksDB after the settle, its
   own `cfstats` and `dbstats` tables (compaction per level and write
   stalls, as text). The outcome decides granularity from these.
2. **Rows are checked against the scored setup.** `score.py` refuses a row
   whose engine, workload, operations, records (1,000,000), value size
   (1,000 B), client threads (8), seed (the job index), compaction
   configuration or RocksDB statistics level (`off`) is not the run its
   file name and `job.txt` say, and a row file that is not exactly one
   JSON line. A refused row stops the scoring with an error rather than
   being skipped; it is a fault in the collection, not a result.
3. **A NaN ratio fails its cell** (`not ratio <= 1.20`), where at
   `38c4218` it could not fail one.
4. **The commit and the runner image are recorded per attempt.** `job.sh`
   writes `commit.txt`; `score.py --commit <merge SHA>` lists any attempt
   whose commit differs, without changing the verdict. When each job's
   results are collected, its GitHub job label (the runner image) is read
   from the Actions API and saved with them as `offload_run.txt`, since
   `job.sh` itself does not record the image.
5. **Tests.** `scripts/test_amp20_score.py` gains a test for each of the
   verifier's six surviving mutants (wrong records, other workload, other
   engine, a two-line row file, the process check at exactly 0.995 and
   1.005, an unpaired run that is still checked) and for items 2 to 4.
   Thirteen hand mutants of these checks were each killed; a control that
   changes only a comment survived.
