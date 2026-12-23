# DRAFT, NOT FROZEN: scored protocol for the amplification row

This is a draft for review. It is not a prediction: nothing has been run
under it, and its rules and figures may change before it is frozen. When it
is frozen it will be copied to a dated directory as `prediction.md` and
pushed before the first job is dispatched; this file stays a draft. The
reasoning is in `docs/amp-20.md`; the unscored laptop runs behind the
expected figures are in `results/amp-20/2026-12-22-explore/`.

## Question

Is this engine's write and space amplification within 20% of RocksDB's on
YCSB A and F, measured after a settle, at both a 1,000,000- and a
10,000,000-operation run phase, in all four of its compaction
configurations, in every run? (Control's rule, Dec 22: every settled ratio
at most 1.20, both sizes, both figures, each paired with RocksDB on the
same runner.)

## Code and build

- This engine at one fixed commit of main (named when frozen), with its
  defaults except the configuration flags below. `--align-outputs` off
  (default), unless a separate frozen A/B has changed the default first.
- RocksDB 8.10.0 through `librocksdb-sys 0.16`, built with
  `RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"` so its
  CRC32C runs in hardware (`docs/rocksdb-build-audit.md`); statistics off
  (`--rocksdb-stats off`).
- `cargo build --release --features rocksdb-bench --bin ycsb`, then the
  harness's own tests (`cargo test --release --features rocksdb-bench --bin
ycsb`) in the job before any run; a job whose tests fail produces no rows.

## Runners and jobs

- GitHub `ubuntu-latest`, 4 vCPU, dispatched through `~/Projects/bin/offload`
  (`-L`, ubuntu 26.04). Each job records `/proc/cpuinfo` model, `nproc`,
  `/proc/loadavg` before every run, kernel and `rustc -V`.
- **12 jobs**: 6 for workload A and 6 for workload F, dispatched together.
  Each job is one round: 5 configurations at 10,000,000 operations, then the
  same 5 at 1,000,000 operations. Measured time per job, from the Dec 10
  runner rows: this engine 43 to 54 s per 10M run (median 48), RocksDB
  with statistics off 88 to 208 s (median 128), so about 5 to 8 minutes at
  10M and under 1 at 1M, plus the build.
- **Order**: the 5 configurations (1 thread round-robin, 1 thread
  min-overlap, 4 threads round-robin, 4 threads min-overlap, RocksDB) run in
  a cyclic order starting at configuration `k mod 5` in job `k` (k = 0..5
  per workload), so RocksDB runs first, second, third, fourth and fifth in
  at least one job of each workload. Ratios are also reported by RocksDB's
  position.
- **Every job counts.** A job that produced rows counts in full, whatever
  its runner. A job that produced no rows (runner never came, build or test
  failure) is dispatched again once and both are recorded; the second
  attempt's rows count. No row is dropped for its value.

## Each run

`ycsb --workload <a|f> --records 1000000 --value-size 1000 --threads 8
--ops <10000000|1000000> --settle-after-run --seed <job index>` plus, for
this engine, `--compaction-threads <1|4> --compaction-pick <rr|min>`, and
for RocksDB `--rocksdb-stats off`; a fresh directory per run, deleted after
it. The raw JSON line of every run is kept (written after every run, so a
killed runner keeps what it finished), with error counts.

## What is scored

- **Write amplification**: `run.after_settle.process_write_amplification`,
  the operating system's count of bytes the process wrote over the
  client's bytes, load and run together; the same field for both engines.
- **Space amplification**: `run.after_settle.space_amplification`.
- **Per-run ratio**: this engine's run over RocksDB's run in the same job.
- **Cell**: one configuration on one workload at one size: 4 x 2 x 2 = 16
  cells, each with 6 runs (one per job of that workload).
- **Pass, per cell and per figure**: every one of the 6 per-run ratios is at
  most 1.20. The median is reported beside it but does not decide.
- **Row**: met only when all 16 cells pass on write and on space. A miss at
  1M that comes from compaction granularity is reported as that, and the
  row is still not met. Met on one figure or one size only is reported as
  such.
- **Checks, reported and not scored**: this engine's process count within
  0.5% of its own count after the settle; bytes outside the tree's levels
  after the settle under 60 MB for this engine; any run failing a check is
  flagged in the outcome, and still counts.

## Reported, not scored

- Both sizes at the end of the run phase (`run`, before the settle).
- Load-phase write amplification per configuration, and this engine's bytes
  by output level (`engine_stats.compaction_by_level`).
- Write stalls per run for both engines; throughput is not a result.

## Expected figures (ranges, before any run under this protocol)

At 10M settled no study has run. The ranges start from the 10M end-of-run
figures in `docs/amplification.md` (write 0.96x to 1.17x across the Dec 8
and Dec 10 runners; space 0.95x to 1.03x on the stall-free Dec 10 runner and
up to 1.39x on a stalling one) and widen
them by what a settle can add: at 10M one compaction is about 0.06 of
write amplification, about 2% of the ratio.

| Figure             | Expected median of the 6 ratios, every cell | Expected range of single ratios |
| ------------------ | ------------------------------------------- | ------------------------------- |
| write, 10M settled | 0.98x to 1.18x                              | 0.92x to 1.25x                  |
| space, 10M settled | 0.92x to 1.10x                              | 0.85x to 1.20x                  |
| write, 1M settled  | 1.00x to 1.30x                              | 0.95x to 1.40x                  |
| space, 1M settled  | 0.92x to 1.10x                              | 0.88x to 1.15x                  |

Expected verdict under the every-run rule: **not met**. Write at 1M is
expected to put at least one run above 1.20 (the Dec 10 settled 1M runs
had cell medians of 1.11x to 1.28x, 5 of 8 above, and single runs up to
1.36x), most likely with round-robin; write at
10M is expected inside in most cells, with round-robin closest to the line
(its 10M end-of-run medians were 1.15x to 1.17x on Dec 10). Space is
expected inside at both sizes.

## Open choices for review

- Settled (Dec 22, control): both sizes are scored, under the every-run
  rule above; the grandparent-boundary option is off in every scored run.
- All four configurations are scored; scoring only the default and the
  RocksDB-matched configuration (1 thread, min-overlap) is the alternative.
- 6 jobs per workload with one round each gives runner-to-runner spread
  but no within-runner repeat; 3 jobs with 2 rounds each is the
  alternative at the same cost.
