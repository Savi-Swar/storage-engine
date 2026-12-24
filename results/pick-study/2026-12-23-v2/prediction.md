# Pick study v2: scoring a level less its bytes in flight (prediction, 2026-12-23)

Frozen when pushed. This file, `score.py`, `job.sh` and `power.py` are
not edited after the push: corrections go in a dated addendum below, and
the pushed text stays a byte prefix. v2 replaces v1
(`../2026-12-23-scored/prediction.md`), withdrawn unscored on 2026-12-23
(its addendum says why). There is one withdrawal only: if v2 turns out
unscoreable after its push, it is run and reported as written.

## Question

At 4 compaction threads, the engine scores a level by its whole size, so
a compaction already moving bytes out of L1 does not lower L1's score,
and a second merge from L1 into L2 can be picked when L1, less those
bytes, is already under its target (an over-pick). Does
`Options::score_less_in_flight` (subtract the bytes in flight from the
level's size before scoring) remove the over-picks, and with them the L2
parent bytes they read and rewrite?

## What is measured

Each run opens a copy of a database that was loaded with 1,000,000
records of 1,000 bytes and settled, with the option off (`ycsb
--workload load --keep`), and runs 1,000,000 operations of YCSB A or F
on 8 client threads (`ycsb --existing`), then settles. The engine's
counters and pick trace start at that open, so every figure covers the
run phase and its settle only, not the load. Write amplification is the
run's process bytes written over its logical writes (A: updates; F:
read-modify-writes).

## Design

- Unit: one loaded database, per workload (a, f), job index (1 to 24,
  also the seed) and configuration (`lsm-4-rr`, `lsm-4-min`): 96 units,
  2 base and 2 change runs each, every run on a fresh copy.
- One job per index runs its 4 units (`job.sh`). Order inside a job:
  odd index a then f, rr then min, arms base, change, change, base; even
  index f then a, min then rr, change, base, base, change.
- The job refuses to run (exit 103) unless the engine source is
  dcdfeff's by tree hash, and runs `tests/pick_trace.rs` and ycsb's tests
  first (exit 101 on a failure).
- Dispatch: offload at the pushed commit, `-t 40`, at most 2 jobs in
  flight, in index order 1 to 24, command `IDX=<i> bash job.sh` (OUT is
  offload's, never set in the command). A job that does not finish is
  re-dispatched once. Every attempt's artifact is kept; `score.py` uses,
  per unit, the first attempt in name order that has all 4 of its runs.

## Claims

`score.py` decides each one; this is what it does.

- **C2-w** (w = a, f), fewer L2 parent bytes. Eligible units: those in
  which any of the 4 runs merged from L1 into L2 (one rule for both arms,
  so with no effect the arms are exchangeable). Per unit, d = mean change
  L2 parent bytes - mean base. R = the sum over eligible units of the
  change means / the sum of the base means. Inconclusive with fewer than
  MIN_ELIGIBLE eligible units; met if the one-sided exact sign test on d
  (zeros dropped) gives p <= ALPHA and R <= R_BAR; otherwise not met.
- **C3-w**, lower write amplification. Every unit of w; d = mean change
  write amplification - mean base, r = their ratio. Met if the sign test
  on d gives p <= ALPHA and the mean of r <= WA_BAR.
- **C1**, no over-pick. No merging pick from L1, in any change run, made
  when L1's size less its bytes in flight was under its target (strict),
  with at least C1_MIN_PICKS picks from L1 (trivial or merging) recorded
  in change runs; fewer is vacuous.
- Every claim of a workload is incomplete unless all 24 indexes have a
  complete unit for both configurations. `all`: every claim met.
- Every row is checked before it counts: its workload, configuration,
  arm and sizes; `existing` true and `load` null; a pick trace; every
  pick's recorded engine score equal to its arm's formula (so a row whose
  option did not reach the engine is refused); and the trace's merges
  from L1 equal to `compaction_by_level[2]`.

| constant     | value |
| ------------ | ----- |
| N_INDEXES    | 24    |
| R_BAR        | 0.90  |
| WA_BAR       | 1.00  |
| ALPHA        | 0.05  |
| MIN_ELIGIBLE | 6     |
| C1_MIN_PICKS | 20    |
| BASE_SPREAD  | 0.10  |

BASE_SPREAD only sets a reported count (eligible units whose 2 base runs
differ by more than 10% of their mean); it gates nothing.

## Pilot (unscored, base arm only) and power

`../2026-12-23-pilot/` ran v2's design with the base arm alone, 4 seeds
per workload (offload 51405803448 and 51405829787, EPYC 7763, commit
dcdfeff): 16 loaded databases, 3 base runs each.

- Within a database, L2 parent bytes were identical in all 3 runs, every
  time (48 runs). Write amplification moved only when a run made one
  extra pick (3.83 against 4.26). The noise that sank v1 came from the
  load, not the run.
- Whether the run merges into L2 is set by the loaded database: A rr 0
  of 4 databases merged, A min 4 of 4, F rr 2 of 4, F min 3 of 4. So A's
  C2 is expected to rest on A min alone.
- Over-picks carried 0.646 (A min), 0.522 (F rr) and 0.647 (F min) of
  base L2 parent bytes, pooled.

`power.py` simulates these rules, scored by `score.py`'s own functions,
from the pilot databases, with noise the pilot did not show: each run
flips mode with probability FLIP and its L2 parent bytes get a jitter of
sd 0.11 (the largest within-database spread of any pilot figure). FLIP =
0.06 is about the 95% upper bound from 0 flips in 48 runs; 0.15 is a
stress case. 4,000 studies each (`power-flip0.06.json`,
`power-flip0.15.json`, seed 20261223):

|                           | all of C2-a, C2-f, C3-a, C3-f met | any one claim met, at most |
| ------------------------- | --------------------------------- | -------------------------- |
| no effect, FLIP 0.06      | 0.000                             | 0.030 (C3-a)               |
| no effect, FLIP 0.15      | 0.000                             | 0.030 (C3-f)               |
| true x0.65 cut, FLIP 0.06 | 0.979                             |                            |
| true x0.65 cut, FLIP 0.15 | 0.820                             |                            |

C1 is not simulated: it holds whenever the option reaches the engine
(below). 24 indexes were chosen over fewer: in 1,000-study runs
(`python3 -I power.py --sims 1000 --indexes K [--flip 0.15]`), all four
met under x0.65 at 12 indexes in 0.63 to 0.65 of studies (FLIP 0.06),
and at 16 in 0.86 to 0.87 (FLIP 0.06) but 0.51 (FLIP 0.15).

## Expected

- R: if every over-pick's merge is removed and nothing replaces it, R is
  about 0.35 (A) and 0.35 to 0.48 (F); a merge picked later, once the
  in-flight one lands, raises it. Expected R in 0.30 to 0.85 in both
  workloads, about 0.50. C2-a and C2-f met.
- Write amplification falls by the parent bytes removed: at R 0.35 to
  0.65 the pilot databases give a mean ratio of 0.91 to 0.95 (A) and 0.88
  to 0.94 (F). Expected mean r 0.88 to 0.97. C3-a and C3-f met.
- C1 met, with well over 20 picks from L1 in change runs.
- A rr: expected 0 to 3 eligible units of 24.
- The likeliest miss: C3-a, if A's merges are few enough that the extra
  pick (above) outweighs them.

## Limits, stated before the data

- C1 holds by construction: the score and the pick record read the same
  version and in-flight list under one lock. It shows the option reached
  the engine and changed what it picked, not a separate finding.
- The bytes in flight are counted until the running compaction's guard
  drops, which is just after its new version is installed; for that
  moment a level's own size has already shrunk and the in-flight bytes
  are still subtracted, so the change arm can briefly under-score a
  level. That is part of the change as built.
- Subtracting in-flight L0 files cannot change a pick: an L0 compaction
  takes every L0 file.
- One database size, one value size, 8 clients, 4 compaction threads,
  and two workloads. Hosted runners' CPU can vary; each attempt records
  its CPU and the study does not stratify by it.
- Results are reported whatever they are, misses included.

## Files

`job.sh`, `score.py`, `power.py`, `power-flip0.06.json`,
`power-flip0.15.json`; tests in `scripts/test_pick_study_v2_score.py`;
engine change and its tests at 485325e and dcdfeff (`src/compaction.rs`,
`src/db.rs`, `src/bin/ycsb.rs`, `tests/pick_trace.rs`).

## Addendum, 2026-12-23: before any scored job

Written after Verifier 2's review of the pushed head (2540faa) and
before any scored job was dispatched: no change-arm run at 1,000,000
records exists. The text above stays a byte prefix.

1. **Overall verdicts.** `all_c2_c3` (C2-a, C2-f, C3-a, C3-f) and `all`
   (those and C1) are "met" when every claim they cover is met, "not
   called" when any of them is incomplete, inconclusive or vacuous, and
   "not met" otherwise. As pushed, `all` read "not met" for an undecided
   study, which looks like a miss.
2. **Too few differences.** C2-w and C3-w are inconclusive, not "not
   met", when their sign test has fewer than MIN_NONZERO nonzero
   differences: with 4 or fewer, p cannot reach 0.05 (at best 1/16).
3. **Reported, not scored.** Per workload: runs that merged into L2, and
   over-picks, per arm. A C2 result can then be read as fewer runs
   merging or fewer bytes per merge; with no effect the arms are
   exchangeable, so either is an effect of the option.
4. **Attempt folders.** The scored directory holds one folder per
   offload run, named by its run id (the artifact folder offload
   downloads to `~/Projects/.offload/<run id>/`, copied as `<run id>`).
   Run ids of equal length sort in dispatch order, so "first in name
   order" is the earliest attempt.
5. **What changed in the files.** `score.py` changes for items 1 to 3
   only, so the pushed `score.py` is no longer a byte prefix of the
   scored one; the diff from 2540faa is those rules. Tests added in
   `scripts/test_pick_study_v2_score.py` for them and for rules the
   verifier's mutants showed untested. `power.py`, `job.sh` and the power
   files are unchanged; the amended scorer reproduces
   `power-flip0.06.json` byte for byte (items 1 and 2 never turn a "met"
   into anything else).
6. **Power at other cuts** (`power_cuts.py`, `power-cuts.json`, power.py's
   model, 2,000 studies each): all four C2/C3 claims met in

   | true cut | FLIP 0.06 | FLIP 0.15 |
   |---|---|---|
   | x0.65 | 0.980 | 0.814 |
   | x0.75 | 0.974 | 0.764 |
   | x0.85 | 0.538 | 0.380 |
   | x0.90 | 0.181 | 0.137 |

   So "met" is likely only for a true R at or below about 0.75; near
   0.85, the top of the expected range, it is about even or worse.
7. **One CPU model.** The pilot ran on an AMD EPYC 7763 only. That
   L2 parent bytes repeat within a loaded database, and the 0.06 bound
   on flips, are shown for that CPU, not for the others hosted runners
   use.

| constant | value |
|---|---|
| MIN_NONZERO | 5 |
