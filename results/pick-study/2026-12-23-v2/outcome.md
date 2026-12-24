# Pick study v2: outcome (2026-12-23)

Scored against `prediction.md` as frozen at 2540faa plus its addendum of
2026-12-23 (pushed at 3bb3921 before any scored job), with `score.py` at
3bb3921 unchanged: `python3 -I score.py ../2026-12-23-v2-runs`. Its JSON is
`score.json`. Every table below is printed by `outcome.py` from the
committed runs; `scripts/test_pick_study_v2_outcome.py` checks the block is
equal to that output.

## What ran

- 24 jobs, IDX 1 to 24 in order, at most 2 in flight, offload `-t 40` at
  3bb39210c0ea3d76c5d096d470dfba6f9f22b3dd, command
  `IDX=<i> bash results/pick-study/2026-12-23-v2/job.sh` with no OUT,
  19:44:44Z to 21:12:50Z. Cleared by Verifier 2 before the first dispatch.
- Every job ran once and returned 0. No host failure, no timeout, so no
  job was re-dispatched. `../2026-12-23-v2-runs/attempts.txt` and
  `dispatch.txt` are the dispatch record; the folders are the attempts,
  named by offload run id (addendum item 4), each with its rows, logs,
  `runs.tsv`, `commit.txt`, `machine.txt` and offload's own log
  (`offload.txt`) and `offload.json`.
- Re-dispatch rule: the first dispatcher (`dispatch.zsh.txt`) would have
  re-dispatched any attempt whose rc was not 0, after the first pass.
  Control narrowed it at 19:59Z, before any re-dispatch could fire, to the
  frozen text, "A job that does not finish is re-dispatched once": a host
  failure (no `--- rc=` line) or a `-t 40` kill (rc 124 or 137), never a
  job that ran and returned. The first dispatcher was stopped (its own
  process only; IDX 4 had finished and IDX 5 kept running) and
  `dispatch2.zsh.txt` adopted IDX 4 and 5 and dispatched 6 to 24;
  `timeout-pass.zsh.txt` then found no timeout. Neither rule changed any
  attempt: all 24 returned 0 on their first try.

## Result

All five claims are met, and so are `all_c2_c3` and `all`.

<!-- BEGIN GENERATED (outcome.py) -->
| claim | verdict |
|---|---|
| C1 | met |
| C2-a | met |
| C2-f | met |
| C3-a | met |
| C3-f | met |
| all_c2_c3 | met |
| all | met |

C1: 0 over-picks in change runs; 148 picks from L1 in change runs.

| workload | units | eligible (min, rr) | R | C2 sign test: change < base, > base, p | mean WA ratio | C3 sign test: change < base, > base, p | merging runs base, change | over-picks base, change | base pairs over 10% apart |
|---|---|---|---|---|---|---|---|---|---|
| a | 48 | 27 (17, 10) | 0.531 | 25, 2, 2.8e-06 | 0.926 | 36, 12, 0.00036 | 54, 54 | 90, 0 | 3 |
| f | 48 | 25 (14, 11) | 0.533 | 23, 1, 1.5e-06 | 0.937 | 31, 17, 0.03 | 50, 50 | 86, 0 | 1 |

| workload | L1 to L2 merges, base | change | parent bytes per merge, base | change |
|---|---|---|---|---|
| a | 158 | 78 | 189.2 MB | 203.6 MB |
| f | 141 | 70 | 185.6 MB | 199.4 MB |

| IDX | offload run | commit | rc | seconds | CPU | units | base pairs with equal L2 bytes | change pairs with equal L2 bytes |
|---|---|---|---|---|---|---|---|---|
| 1 | 51422313905 | 3bb3921 | 0 | 437 | INTEL(R) XEON(R) PLATINUM 8573C | 4 | 3 | 3 |
| 2 | 51422380891 | 3bb3921 | 0 | 327 | AMD EPYC 9V45 96-Core Processor | 4 | 4 | 4 |
| 3 | 51423634258 | 3bb3921 | 0 | 354 | AMD EPYC 9V74 80-Core Processor | 4 | 4 | 4 |
| 4 | 51424003700 | 3bb3921 | 0 | 339 | Intel(R) Xeon(R) 6975P-C | 4 | 4 | 2 |
| 5 | 51424934266 | 3bb3921 | 0 | 388 | AMD EPYC 9V74 80-Core Processor | 4 | 4 | 4 |
| 6 | 51425370959 | 3bb3921 | 0 | 347 | AMD EPYC 9V45 96-Core Processor | 4 | 4 | 4 |
| 7 | 51426653144 | 3bb3921 | 0 | 308 | AMD EPYC 7763 64-Core Processor | 4 | 4 | 4 |
| 8 | 51426715596 | 3bb3921 | 0 | 395 | AMD EPYC 9V74 80-Core Processor | 4 | 3 | 4 |
| 9 | 51427983120 | 3bb3921 | 0 | 423 | INTEL(R) XEON(R) PLATINUM 8573C | 4 | 2 | 2 |
| 10 | 51428357230 | 3bb3921 | 0 | 359 | AMD EPYC 9V45 96-Core Processor | 4 | 4 | 4 |
| 11 | 51429688426 | 3bb3921 | 0 | 348 | AMD EPYC 9V45 96-Core Processor | 4 | 3 | 3 |
| 12 | 51430051073 | 3bb3921 | 0 | 336 | Intel(R) Xeon(R) 6975P-C | 4 | 4 | 3 |
| 13 | 51430887086 | 3bb3921 | 0 | 303 | AMD EPYC 7763 64-Core Processor | 4 | 4 | 3 |
| 14 | 51431337287 | 3bb3921 | 0 | 287 | Intel(R) Xeon(R) 6975P-C | 4 | 4 | 4 |
| 15 | 51432092601 | 3bb3921 | 0 | 395 | AMD EPYC 9V74 80-Core Processor | 4 | 4 | 4 |
| 16 | 51432553262 | 3bb3921 | 0 | 290 | AMD EPYC 7763 64-Core Processor | 4 | 4 | 4 |
| 17 | 51433664666 | 3bb3921 | 0 | 396 | AMD EPYC 9V74 80-Core Processor | 4 | 2 | 3 |
| 18 | 51433831642 | 3bb3921 | 0 | 390 | AMD EPYC 9V74 80-Core Processor | 4 | 3 | 3 |
| 19 | 51435237953 | 3bb3921 | 0 | 309 | AMD EPYC 7763 64-Core Processor | 4 | 4 | 4 |
| 20 | 51435402803 | 3bb3921 | 0 | 356 | AMD EPYC 9V45 96-Core Processor | 4 | 3 | 3 |
| 21 | 51436402273 | 3bb3921 | 0 | 388 | INTEL(R) XEON(R) PLATINUM 8573C | 4 | 3 | 4 |
| 22 | 51436557242 | 3bb3921 | 0 | 297 | AMD EPYC 7763 64-Core Processor | 4 | 4 | 3 |
| 23 | 51437766396 | 3bb3921 | 0 | 394 | AMD EPYC 9V74 80-Core Processor | 4 | 3 | 4 |
| 24 | 51438034239 | 3bb3921 | 0 | 295 | AMD EPYC 7763 64-Core Processor | 4 | 4 | 4 |

Within a loaded database, the 2 base runs read equal L2 parent bytes in 85 of 96 units and the 2 change runs in 84 of 96.

| CPU | attempts | base pairs equal | change pairs equal | base pairs over 10% apart | change pairs over 10% apart | A rr units eligible |
|---|---|---|---|---|---|---|
| AMD EPYC 7763 64-Core Processor | 6 | 24 of 24 | 22 of 24 | 0 | 0 | 1 of 6 |
| AMD EPYC 9V45 96-Core Processor | 5 | 18 of 20 | 18 of 20 | 1 | 2 | 1 of 5 |
| AMD EPYC 9V74 80-Core Processor | 7 | 23 of 28 | 26 of 28 | 1 | 2 | 5 of 7 |
| INTEL(R) XEON(R) PLATINUM 8573C | 3 | 8 of 12 | 9 of 12 | 2 | 2 | 2 of 3 |
| Intel(R) Xeon(R) 6975P-C | 3 | 12 of 12 | 9 of 12 | 0 | 1 | 1 of 3 |

Unequal pairs on the EPYC 7763: IDX 13 f lsm-4-rr change, 3,152 bytes apart; IDX 22 a lsm-4-rr change, 4,184 bytes apart.

Exploratory, not a claim: C2's rule on only the units whose 2 base runs and 2 change runs each read equal L2 parent bytes.

| workload | units with both pairs equal | eligible | R | change < base, > base, p |
|---|---|---|---|---|
| a | 36 | 15 | 0.361 | 15, 0, 3.1e-05 |
| f | 44 | 21 | 0.444 | 20, 0, 9.5e-07 |

Exploratory, not a claim: C3's sign test on subsets.

| subset | workload | units | WA change < base, > base, p |
|---|---|---|---|
| both pairs equal | a | 36 | 27, 9, 0.002 |
| both pairs equal | f | 44 | 30, 14, 0.011 |
| EPYC 7763 attempts | a | 12 | 9, 3, 0.073 |
| EPYC 7763 attempts | f | 12 | 7, 5, 0.39 |
<!-- END GENERATED -->

## Reading it

- **C2 came from fewer merges per merging run, each slightly larger; not
  from fewer runs merging.** The change arm had exactly as many runs
  merging into L2 as the base arm (54 and 54 in A, 50 and 50 in F). Inside
  them it made about half as many merges from L1 into L2 (158 to 78 in A,
  141 to 70 in F), each reading 7% to 8% more parent bytes (189.2 to 203.6
  MB in A, 185.6 to 199.4 MB in F). Base merges less the over-picks (90 and
  86 in base runs, 0 in change runs) is 68 and 55; the change arm's 78 and
  70 are those plus later picks once the in-flight compaction landed, the
  case the prediction's "Expected" names as raising R. Together that cut
  about 47% of L2 parent bytes (R 0.531 and 0.533).
- **Against what the prediction expected:**
  - R expected 0.30 to 0.85, about 0.50: measured 0.531 (A) and 0.533 (F).
  - Mean write amplification ratio expected 0.88 to 0.97: measured 0.926
    (A) and 0.937 (F).
  - C1 expected met with well over 20 picks from L1: 148.
  - A rr expected 0 to 3 eligible units of 24: **10**. The pilot had 0 of
    4 on the EPYC 7763. Here the 7763 had 1 of 6 and the other four CPU
    models 9 of 18 (per-CPU table), so most of the gap came with CPUs the
    pilot did not use, though one eligible unit was on the 7763. The
    prediction's expected count was wrong.
  - The likeliest miss named in advance, C3-a, did not happen (36 units
    lower, 12 higher, p 0.00036). C3-f is the weakest result (31 lower,
    17 higher, p 0.030, against ALPHA 0.05).
- **Determinism held less well than on the pilot's CPU** (addendum item
  7). The pilot showed equal L2 parent bytes in all 48 runs of 16
  databases, all on an AMD EPYC 7763. Here the 2 base runs of a database
  were equal in 85 of 96 units, and the 2 change runs in 84 of 96. On the
  7763 attempts the base pairs were equal in 24 of 24 and the change pairs
  in 22 of 24, and those 2 differ by only 4,184 and 3,152 bytes: not mode
  flips. Pairs more than 10% apart (a mode flip) happened only off the
  7763: 4 base pairs and 7 change pairs, on the 9V45, 9V74, 8573C and
  6975P (per-CPU table; the 6975P's base pairs were equal in 12 of 12, as
  on the 7763). So "the mode is set by the loaded database" held on the
  pilot's CPU and not on every runner. The design does not need equal
  runs: each unit's base and change runs come from one copied database on
  one runner, and the sign test pairs them, so a flip adds noise to both
  arms, not bias. It does mean the pilot's noise model (FLIP 0.06 from 0
  flips in 48 runs) understated the noise on mixed hosted CPUs. The study
  met its bars anyway. Exploratory tables: keeping only units whose pairs
  repeat exactly, no eligible unit read more L2 parent bytes in its
  change runs than in its base runs (15 lower and 0 higher in A, 20 and 0
  in F), and C3 is
  stronger than scored (A 27 lower and 9 higher, F 30 and 14); on the 7763
  alone (12 units per workload) C3 is weak (A p 0.073, F p 0.39).
- C2's sign tests had 27 (A) and 24 (F) nonzero differences, well above
  the addendum's floor of 5.

## Limits

- One database size (1,000,000 records of 1,000 bytes), one value size, 8
  clients, 4 compaction threads, two workloads, hosted 4-vCPU runners.
- Every figure covers the run phase and its settle on a copy of a loaded,
  settled database; the load itself is excluded (prediction, "What is
  measured").
- C1 holds by construction (prediction, "Limits"): it shows the option
  reached the engine and changed its picks.
- The runners were five CPU models, not stratified; the per-attempt table
  lists each.
- `score.py` at 3bb3921 has a dead `return out` after `_overall` (found by
  Verifier 2, harmless: it is unreachable). It is left as frozen.
- Not checked here: any workload other than A and F, any thread count
  other than 4, and whether the change should become the engine's default.
  This outcome makes no claim about either.

## Corrections after review (Verifier 2, against f4acd76)

- The first version said C2 "came from fewer bytes per merge". That was
  backwards: bytes per merge rose 7% to 8%, and the count of merges halved
  (Reading it, first item; the merge table is now generated and tested).
  The commit message of f4acd76 repeats the wrong wording; this file is the
  correction.
- The first version said the share of equal pairs was lower "on the other
  four CPU models". The 6975P's base pairs were equal in 12 of 12, like the
  7763's. The paragraph now states the per-CPU counts and that real flips
  happened only off the 7763.
- f4acd76's commit message says the dispatch log's home path was scrubbed;
  `dispatch.txt` never held one, so nothing was changed.
