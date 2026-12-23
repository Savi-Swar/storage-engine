# Prediction: score a level less its bytes in flight (pick study, Dec 23, before any scored job)

Written and pushed before any scored job is dispatched, with `job.sh`
(the scored job), `score.py` (the scorer) and its tests
(`scripts/test_pick_study_score.py`). Once pushed, this file, `score.py`
and `job.sh` are not edited; anything left open goes in a dated addendum at
the end, before the first scored job if it changes a rule.

## Question

The explore (`results/pick-study/2026-12-23-explore/README.md`, unscored)
found that with 4 compaction threads, 3 or 4 of the 7 to 9 merges from L1
into L2 in a run were **over-picks**: picks made when L1, less the bytes of
L1 already being compacted by compactions in flight, was under its target.
They read 0.407 to 0.639 GB of the 0.950 to 1.447 GB of L2 those runs read.
The cause: `level_score` counts a level's bytes whole, including files
already being compacted out of it.

Does scoring a level by its bytes less those in flight
(`Options::score_less_in_flight`, as RocksDB does) remove the over-picks,
and does it cut the L2 bytes that merges from L1 read, at 1,000,000
operations, in both 4-thread configurations, on YCSB A and F?

## Code

- **Engine:** commit `485325e70060c91a5f680ce21ccf242fd47f2bc0` (main
  `951fa53` plus the pick trace `e4f6506` plus the option). `job.sh` checks
  the tree hashes of `src`, `Cargo.toml` and `Cargo.lock` against that
  commit's and exits 103 before any run if they differ.
- **The change:** `level_score` subtracts from a level's bytes (L0: its
  file count) the `input_size` of every compaction in flight from that
  level, when `score_less_in_flight` is on. Off is the default and is the
  base arm. Both arms run the same binary; `ycsb --score-less-in-flight`
  turns it on and the row records it (`score_less_in_flight`).
- **Tests:** `tests/pick_trace.rs`. With the option on, no background pick
  is made from a level under its target once its in-flight bytes are taken
  off (0 in each of 5 local runs, about 48 picks from L1 or below each).
  With it off, the same workload made 30 to 36 such picks per pick policy,
  so a mutant that ignores the option, or subtracts the wrong level's bytes,
  fails (both checked). `job.sh` runs these tests first, and a job whose
  build or tests fail runs nothing.
- **Build:** `cargo build --release --bin ycsb` with
  `RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"`, as
  the explore. No RocksDB in this study.

## Runners and jobs

- **Runner:** offload's default image (`ubuntu-24.04`, as the explore),
  4 vCPU. Each job records `lscpu`, `uname -a`, `nproc`, memory, disk and
  `rustc -V` (`machine.txt`), and `/proc/loadavg` before every run
  (`runs.tsv`).
- **12 jobs:** workload A and F, job index 1 to 6 each. The job index is
  the seed of every run in the job.
- **One job:** both 4-thread configurations (`lsm-4-rr`, `lsm-4-min`),
  each run 4 times: twice per arm. Odd index: rr first, arms base, change,
  change, base. Even index: min first, arms change, base, base, change.
  Every run has the pick trace on (`--trace-picks`).
- **Dispatch:** at the pushed commit that adds this file, 2 jobs at a time,
  in the order A1, F1, A2, F2, ... A6, F6, offload timeout 40 minutes (a
  job is about 11: build 6 to 7, tests about 1, 8 runs of 15 to 23 s).
- **Every runner counts.** A job that did not finish all 8 runs (no
  runner, cancelled, build, test or run failure) is dispatched once more,
  after the 12, with the same workload and index. Every run of every
  attempt counts; a second attempt adds runs, it does not replace the
  first's. No run or attempt is dropped for its value or its CPU.

## Each run

```
ycsb --engine lsm --compaction-threads 4 --compaction-pick <rr|min>
  [--score-less-in-flight] --trace-picks --workload <a|f>
  --records 1000000 --value-size 1000 --threads 8 --ops 1000000
  --seed <job index> --settle-after-run --dir ../work --json <row>
```

Every other setting is the harness's (64 MiB memtables, 256 MiB L1,
multiplier 10, 64 MiB files, no compression). A fresh directory per run.

## What is scored

All figures after the settle (`run.after_settle`), so every pick has
finished and been counted.

- **L2 reads of a run:** `engine_stats.compaction_by_level[2].read_parent_bytes`.
  The scorer refuses a row whose trace's merging picks from L1 disagree
  with that counter in count or bytes.
- **Over-pick:** a merging pick from L1 into L2 with `level_size -
level_in_flight < level_target`, strictly. Picks with that exactly equal
  are counted apart and reported (the change still allows them: a level is
  due at a score of 1.0).
- **Cell:** one workload and one configuration: 4 cells. A cell is
  complete when every job index 1 to 6 has an attempt with 2 base and 2
  change runs.
- **C1 (mechanism):** no over-pick in any change run, all cells.
- **C2 (primary), per cell:** R = the L2 reads of every change run over
  those of every base run, summed over all attempts. A noise check first:
  R_AA = the summed L2 reads of each attempt's first base run over its
  second; it must lie in [0.90, 1/0.90]. C2 is **met** when the cell is
  complete, its base runs read something from L2, the noise check passes,
  and R <= 0.90. A cell that fails the noise check, or whose base arm read
  nothing from L2, is **inconclusive**, not met. Since the noise check
  admits at most an 11% split, the 0.90 bar is at or past any noise it
  lets through.
- **C3 (secondary), per cell:** per attempt, the mean write amplification
  (`process_write_amplification`) of its change runs over that of its base
  runs; met when the median over attempts is at most 1.00.
- **The study's result:** C1 met, and C2 met in all 4 cells, is "the
  change removes the over-picks and cuts L2 reads". Anything less is
  reported as what it is, per cell.

## Reported, not scored

- Per cell: runs that merged into L2 at all, per arm; over-picks in the
  base arm (the contrast for C1); at-target picks in change runs.
- Per run: write stalls and stall time (`engine_stats.stalls`,
  `stall_micros`), compactions per level, L1 bytes at the end of the run
  phase. The change also scores L0 less its files in flight; if it delays
  L0 compactions, that shows as stalls. Throughput is not a result.
- R and the write amplification ratio by job index and by run position.

## Expected figures (before any run under this protocol)

From the explore's 3 seeds per cell (base only): summed L2 reads 1.386
(A rr), 2.365 (A min), 2.765 (F rr) and 3.083 GB (F min); over-picks were
36%, 54%, 39% and 47% of them. If the over-picks' reads went away with
nothing in their place, R would be about 0.64, 0.46, 0.61 and 0.53. A
skipped over-pick can be needed later, once L1 grows again, so some of it
comes back; and a run that merged into L2 only through over-picks may not
merge at all (the explore's runs are bimodal: 6 of 12 four-thread runs
merged nothing into L2, and their write amplification was about 3.17
against 3.9 to 4.3 for runs that did).

| Claim      | Expected                                                                                                                                                                                                                                               |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| C1         | met: 0 over-picks in change runs (the tests show it on a small tree; this checks it at 1M)                                                                                                                                                             |
| R per cell | 0.30 to 1.00; about 0.65; lowest in the min cells, where over-picks were the larger share                                                                                                                                                              |
| C2         | met in at least 3 of the 4 cells; the likeliest miss is an rr cell, where excess overlap (not over-picks) was most of what was read                                                                                                                    |
| R_AA       | inside [0.90, 1.11] in every cell: which runs merge into L2 looked set by the seed (A rr: seed 1 merged, 2 and 3 did not), and both base runs of a job share it. A seed that merges in one base run and not the other would make its cell inconclusive |
| C3         | met in all 4 cells; median ratio 0.75 to 1.01                                                                                                                                                                                                          |

A miss on C2 with C1 met would mean the over-picks' reads are mostly paid
back later, a negative result reported as such.

## Smoke run (plumbing only, before this file was written)

Offload run 51391150750 at `485325e`, `job.sh` with `SMOKE=1` (20,000
records and operations), workload A, index 2: tree check passed, the
pick_trace tests passed, 8 of 8 runs exit 0 in the even-index order, each
row's `score_less_in_flight` matching its arm. At that size nothing
reaches L2; the scorer refuses such rows (`records` and `ops` must be
1,000,000). No figure from it is used.

## Addendum, 2026-12-23: withdrawn unscored

This prediction is withdrawn unscored on 2026-12-23, superseded by
`results/pick-study/2026-12-23-v2/prediction.md`. Reason: the verifier's
simulation showed a 0.4% chance of meeting all cells under a true x0.65
cut (its rules could not separate the effect from whether a run merged
into L2, which the load decides). No scored job was dispatched; only the
unscored 20k smoke ran (offload 51391150750, SMOKE=1, at 485325e). The
text above is kept byte for byte as the record.
