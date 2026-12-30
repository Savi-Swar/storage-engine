# Prediction: the 100 B fills against RocksDB again, on main c199890 (Dec 30)

Written and pushed before any scored job is dispatched. One dry run came
first (offload 52642555321, `CELLS=none` under the same rustc pin, files in
`dry-run/52642555321/`). It builds both engines, runs the bench's tests and
reads RocksDB's own report, and measures nothing. On an AMD EPYC 7763 it
built main with rustc 1.100.1 (also the runner's default) and GCC 13.3.0,
passed the bench's 34 tests, and RocksDB reported
`Fast CRC32 supported: Supported on x86`. Its RocksDB LOG option lines and
OPTIONS file equal the Dec 16 Xeon job's, by the scorer's own comparison.

## Why

The README's write row and the resume's random-write line (1.3x RocksDB's
rate with fillrandom, 2.1x with fillseq) come from the Dec 16 run
(`../2026-12-16-rocksdb-h2h-hwcrc/`), measured at main c7fab2f. Since then
PR 194 (batched and hinted memtable inserts), PR 201 (the leader waits for
the writer lock busy), PR 193 (min-overlap compaction by default) and PR 197
(an all-or-nothing WAL batch) have merged. The Dec 29 runs of this engine
alone suggest its fillrandom rate rose by about half on the runners. The
ratio against RocksDB has not been measured since. This run measures it.
If it comes out lower, that is the result.

## What runs, unchanged from Dec 16

- **Harness:** `results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh`, byte
  for byte as committed, run with the Dec 16 command
  `CELLS='S1 R1' bash results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh`
  behind a rustc pin (below). Each job's whole command is
  `rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 && RUSTUP_TOOLCHAIN=1.100.1 CELLS='S1 R1' bash results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh`,
  and the scorer checks each offload log shows exactly that.
  It builds both arms with
  `RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"`, runs
  the bench's own tests, stops unless RocksDB's LOG reports
  `Fast CRC32 supported: Supported on x86`, and runs 4 rounds (2 per run
  order) of the two cells, with the arms interleaved in each round:
  - S1 fillseq, 8,000,000 records of 100 B;
  - R1 fillrandom, 8,000,000 records of 100 B;
  - 8 client threads, seed 1, RocksDB's statistics off.
- **RocksDB:** `librocksdb-sys` 0.16.0+8.10.0 (RocksDB 8.10.0), unchanged in
  `Cargo.lock` since c7fab2f. The function in `src/bin/ycsb.rs` that opens
  RocksDB and sets every option is identical at c7fab2f and c199890.
  The scorer also checks RocksDB's own report: each job's LOG option lines
  and OPTIONS file must equal the Dec 16 Xeon 6975P-C job's (49752082702).
- **Durability, compression, cache, level shape:** as the Dec 16 prediction
  lists them, from the same code (WAL on and no fsync for both, no
  compression, 64 MiB memtables, 256 MiB block cache, the same level shape).
- **Compilers:** Dec 16 used rustc 1.100.1 and the runner's GCC 13.3.0. Each
  job here installs rustc 1.100.1 and runs the harness under it
  (`RUSTUP_TOOLCHAIN=1.100.1`), so the Rust side's compiler matches too, even
  if the runner image's default changes. The dry run checked that main
  builds with it. `compile.txt` records both
  compilers, and the scorer requires 1.100.1 and 13.3.0.
- **This engine:** main c199890's code with its defaults, as Dec 16 used
  main's. That includes min-overlap compaction (PR 193), so this engine's
  write amplification may move as well as its rate.

The only code these jobs run that Dec 16 did not is this engine's own
changes since c7fab2f. The commit the jobs run is the one that adds this
directory to c199890, so its engine and harness code are c199890's.

## Runners and the stopping rule

GitHub assigns the runner, and the CPU model cannot be chosen. On Dec 16
the 100 B fills ran in 3 jobs, which drew an Intel Xeon 6975P-C once and an
AMD EPYC 7763 twice. The README led with the Xeon 6975P-C, the model with
the smallest ratios.

1. Dispatch 3 jobs at once, as on Dec 16.
2. If none of them ran on a Xeon 6975P-C, dispatch 3 more. Repeat until a
   batch contains a Xeon 6975P-C job, up to 9 jobs in all.
3. Every job that completes is scored and reported, whatever CPU it drew.
   No job is dropped or rerun because of its CPU or its numbers.
4. A job that fails (a nonzero exit: the build, the bench's tests, the
   CRC32C check, or a failed run) is reported with its failure and replaced
   by one more job. The replacement counts toward the 9.
5. If 9 jobs bring no Xeon 6975P-C, the comparison on that CPU is "not
   measured". The README then leads with the CPU with the smallest ratios
   among those drawn, says the Xeon 6975P-C was not drawn, and keeps the
   Dec 16 Xeon figures only as dated figures.

`dispatched.txt` lists every job id with its batch, appended as each job is
dispatched. The scorer refuses to score if any listed job is missing, or if
the batches break rule 2.

## Estimates the bands come from

- **RocksDB on Dec 16 (100 B, per-order medians):**
  - Xeon 6975P-C: fillseq 373k and 387k writes/s, fillrandom 312k and 313k.
  - EPYC 7763: fillseq 107k to 111k, fillrandom 90k to 94k.
  - No other CPU model ran the 100 B fills against RocksDB.
- **This engine at main c199890**, built without the x86-64-v3 flags, from
  the Dec 29 runs (`../2026-12-29-wal-out-of-lock/explore/`,
  `../2026-12-29-leader-spin/scored/`):
  - Xeon 6975P-C: fillrandom 583k to 630k, fillseq 832k (one run). On Dec 16
    it ran 404k and 813k.
  - EPYC 7763: fillrandom 452k to 489k, fillseq 669k to 703k (the Dec 29
    leader-spin runs' C arm, bb7562d, whose code differs from c199890 only
    in `src/replicated/server.rs`, which the bench does not use).
- So, if RocksDB is where it was, the Xeon 6975P-C ratios come to about 1.9
  to 2.0 for fillrandom and 2.15 to 2.25 for fillseq. On the 7763 they come
  to about 4.8 to 5.4 and 6.0 to 6.6.
- The bands allow for runner-to-runner spread and for the build flags:
  Dec 16's 100 B Xeon job had a 9.3% noise floor, its 1000 B Xeon job
  28.3%, and the Dec 29 figures for this engine come from builds without
  the x86-64-v3 flags.

## Predictions (this engine / RocksDB, the median of each run order)

- **P1. Xeon 6975P-C:** fillrandom 1.55 to 2.40 and fillseq 1.80 to 2.60.
  This engine is faster beyond the noise in both.
- **P2. Random writes went up against RocksDB.** In every Xeon 6975P-C
  job, both run orders' fillrandom ratios exceed Dec 16's highest Xeon
  fillrandom ratio (1.297) by a factor of more than 1 + m, where m is the
  larger of that job's noise floor and Dec 16's Xeon job's (9.3%). Both
  orders' fillseq ratios lie within a factor of 1 ± m of Dec 16's median
  Xeon fillseq ratio (2.142).
- **P3. EPYC 7763, if drawn:** fillrandom 4.0 to 6.5, fillseq 5.0 to 7.8.
- **P4. Any other CPU model:** this engine is faster beyond the noise in
  both cells. There is no Dec 16 RocksDB baseline at 100 B for these models,
  so no band is given.
- **P5. RocksDB did not change.** On each CPU model that ran in both runs,
  RocksDB's median rate per cell is within the larger of the two runs'
  noise floors of its Dec 16 median.
- **P6. This engine's fillrandom rate rose:** on each CPU model in both
  runs, its median is at least 1.25 times its Dec 16 median.
- **P7. Write amplification** is 0.9 to 1.7 times RocksDB's in every cell
  and job.
- **P8. Same build and options:** every job is built `hwcrc` with rustc
  1.100.1 and GCC 13.3.0, and reports `Supported on x86`. Its RocksDB LOG
  option lines and OPTIONS file equal the Dec 16 Xeon job's.

## Scoring and what is published

- **Verdict rule:** Dec 16's (`../2026-12-16-rocksdb-h2h/score.py`
  `verdict`). "Faster" or "slower" holds only if both run orders' medians
  lie beyond that job's noise floor (the widest rate spread of one engine
  in one order). Otherwise it is "no difference". Jobs are reported per CPU
  model, never pooled.
- **P8 failing for a job** means the comparison is not like for like: that
  job is reported with the mismatch and is not used for the README.
- **README:** the 100 B fill figures in the write row are replaced by this
  run's, dated Dec 30, led by the CPU model with the smallest fillrandom
  ratio. Dec 16's figures stay in their outcome as the earlier measurement.
  The parts of that row this run does not repeat (1000 B, YCSB, read
  tails) stay, marked as Dec 16 figures on c7fab2f. The new figures are
  published whether they are higher or lower than Dec 16's. Any EPYC 7763
  figure appears with RocksDB's own slowdown on that CPU beside it, as on
  Dec 16.
- Missed bands are reported as misses, with the measured value.

## Addendum, Dec 30, before the pin (01:20 UTC)

Written after Verifier 1's pre-pin read of `36867ae` and before any scored
job is dispatched. The text above is unchanged; no band moved. What the
scorer does now, and how the rules above are read:

1. **A job that fails before `job.sh` runs** (a failed toolchain install,
   say) has no `machine.txt`. The scorer records its CPU as unknown and
   counts it failed under rule 4, where it used to raise.
2. **Batch sizes are exact.** Each batch holds exactly the smaller of
   (3 new jobs, until an earlier batch drew a Xeon 6975P-C job that is not
   failed, plus one per failed job not yet replaced) and (9 less the jobs
   before it). Rules 1 and 2 meant this; the scorer now checks it.
3. **The jobs run main c199890's code.** The scorer records whether the
   jobs' commit equals c199890 over `src/`, `Cargo.toml`, `Cargo.lock`,
   `scripts/h2h_table.py`, the Dec 16 `job.sh` and the Dec 16 first
   `score.py` (`git diff --quiet`), and refuses to write `scored.json` if
   not. The dispatch commit is this branch's head, which also carries
   main's later docs and results commits.
4. **Band source.** `../2026-12-29-wal-out-of-lock/explore/` came from
   PR 203 (offload run 52638611854, one Xeon 6975P-C job), merged to main
   as `318cfd2` after this prediction was first pushed; its B rows are the
   Xeon figures quoted above.
5. **Rule 2's Xeon is one that is not failed**, and **rule 4 covers every
   job not used for the README**: a nonzero exit, no runs, a failed run,
   or P8 failing (a job built or configured unlike Dec 16's). Such a job is
   reported with its failure and replaced by one more, within the 9. A
   Xeon 6975P-C job that fails P8 therefore does not end the search.

Tests added for these and for P1's verdict, P4, P7's lower bound, P2's
margin and orders, P5's boundary, each P8 field, a nonzero exit with runs,
the one-commit check, and the estimates above, read from the data.
