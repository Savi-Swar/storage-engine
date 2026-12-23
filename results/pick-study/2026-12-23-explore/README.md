# Pick study, explore (Dec 23, unscored)

The question left open by the amp-20 outcome
(`results/amp-20/2026-12-23-scored/outcome.md`): why do this engine's
compactions into L2 read so much of L2 at 1,000,000 operations? Nothing
here is scored. No prediction covers these runs, and no figure in them is
a claim about the roadmap row.

## What ran

- Engine: `e4f6506` (main 951fa53 plus the pick trace: `Db::trace_picks`,
  `ycsb --trace-picks`, `tests/pick_trace.rs`).
- `job.sh`: the amp-20 1,000,000-operation runs of this engine (same flags,
  no RocksDB) with the trace on. 4 configurations x 3 seeds, one offload job
  per workload, on `ubuntu-24.04`, 4 vCPU, Intel Xeon 6975P-C both times.
  Offload runs 51358330867 (A) and 51358357883 (F), both exit code 0, 0
  failed runs. Rows, logs, `runs.tsv`, `machine.txt` in `a/` and `f/`.
- `analyse.py` reads each row's stats after the settle
  (`run.after_settle.engine_stats`, as amp-20 did) and decomposes the picks
  from L1 into L2. It checks the merging picks' count and parent bytes
  against `compaction_by_level[2]` for every row. `a/summary.json` and
  `f/summary.json` are its output.

Definitions, per merging pick from L1 into L2:

- **over-pick:** made when L1's bytes, less those of L1 already being
  compacted by compactions in flight, were at or under L1's target;
- **excess overlap:** parent bytes beyond what the best file of L1 offered
  in the same version: `parent_bytes - best_overlap_ratio * input_bytes`.

## What the traces show

Merging picks into L2 per seed (1, 2, 3), with the L2 bytes they read:

| workload | configuration | merging picks | over-picks | L2 bytes read, GB | of which by over-picks, GB | excess overlap, GB |
| --- | --- | --- | --- | --- | --- | --- |
| A | lsm-1-rr | 2, 2, 2 | 0, 0, 0 | 0.272, 0.272, 0.272 | 0, 0, 0 | 0.272, 0.272, 0.272 |
| A | lsm-1-min | 1, 0, 1 | 0, 0, 0 | 0.068, 0, 0.068 | 0, 0, 0 | 0, 0, 0 |
| A | lsm-4-rr | 9, 0, 0 | 4, 0, 0 | 1.386, 0, 0 | 0.504, 0, 0 | 0.377, 0, 0 |
| A | lsm-4-min | 8, 0, 8 | 4, 0, 4 | 1.182, 0, 1.182 | 0.639, 0, 0.639 | 0.175, 0, 0.175 |
| F | lsm-1-rr | 3, 3, 2 | 0, 0, 0 | 0.536, 0.536, 0.672 | 0, 0, 0 | 0.536, 0.536, 0.672 |
| F | lsm-1-min | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |
| F | lsm-4-rr | 8, 0, 8 | 3, 0, 3 | 1.447, 0, 1.318 | 0.632, 0, 0.436 | 0.939, 0, 0.411 |
| F | lsm-4-min | 7, 8, 7 | 3, 4, 3 | 0.950, 1.182, 0.950 | 0.407, 0.639, 0.407 | 0.079, 0.175, 0.079 |

Two mechanisms, one per setting:

1. **Round-robin on one thread takes overlapping files when a free one
   exists.** Every L2 byte lsm-1-rr's merges read is excess overlap: in each
   of those picks some L1 file overlapped nothing in L2, and a min-overlap
   pick would have moved it down without a rewrite. lsm-1-min merged into
   L2 at most once per run.
2. **Several threads start compactions of a level that is no longer over
   its target.** The score counts L1's bytes whole, including files already
   being compacted out of it (`level_score` ignores `running`). In every
   4-thread run that merged into L2, 3 or 4 of its 7 to 9 merges were
   over-picks, and they read 0.407 to 0.639 GB of the 0.950 to 1.447 GB of
   L2 those runs read. With min-overlap, excess overlap is small (0.079 to
   0.175 GB), so over-picks are the larger part there. One thread had no
   over-pick in any run (none is possible: nothing else is in flight).

The 4-thread runs are bimodal: 6 of the 12 merged nothing into L2 (only
trivial moves), as in amp-20, where those configurations' ranges started at
0.00 GB.

## Not determined here

- How much of the 4-thread runs' L2 reads would go away without the
  over-picks: a skipped over-pick can be needed later, once L1 grows again,
  and the later pick may overlap more or less.
- Whether the effect holds at 10,000,000 operations (only 1,000,000 ran).
- Seeds give near-identical runs in some cells (A lsm-1-rr is the same in
  all 3), so these are 24 runs but fewer independent ones.

## Next

One change, with its own frozen prediction before any scored run: score
a level by its bytes less those already being compacted out of it, as
RocksDB does. That targets mechanism 2. Mechanism 1 is a configuration
choice that amp-20 already measured: lsm-1-min passes all 4 of its cells.
