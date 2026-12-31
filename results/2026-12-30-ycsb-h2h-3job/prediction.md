# Prediction: YCSB A to F against RocksDB at threads = vCPUs, three jobs per workload, on main 306ff06 (Dec 30)

Written on Dec 30 (15:27 UTC) before any job of this run exists, the dry run
included. Nothing in this file above the `## Outcome` line is edited after
it is pushed; a correction goes in a dated addendum directly above that
line, before the first scored job, and never after it.

## Why

The Dec 30 rerun (`../2026-12-30-ycsb-h2h-main/`) ran one job per workload.
Each workload therefore saw one CPU model, and its two figures are the two
run orders of one runner. The README's range across the six workloads,
0.83x to 1.34x, mixes three things that one job cannot separate: the
workload, the CPU model GitHub happened to assign, and the runner-to-runner
noise. Three jobs per workload give each workload a range over three
runners, and, wherever a model repeats, a direct read of how much two
runners of one model differ. The engine and the protocol do not change.

## What runs

Dec 30's YCSB protocol, unchanged, three times per workload.

- **Job scripts:** the three Dec 16–17 scripts, byte for byte as committed
  at the pinned commit, one workload per job, with Dec 30's commands:
  - `results/2026-12-17-aef-at-vcpus/job.sh` with `W=A`, `W=E` or `W=F`;
  - `results/2026-12-16-bd-at-vcpus/job.sh` with `W=B` or `W=D`;
  - `results/2026-12-16-c-at-vcpus/job.sh` for C.
  Each runs its workload at 4 client threads (cell W4) and at 8 (W8), 6
  rounds, both run orders, 1,000,000 records of 1000 B loaded fresh for
  every run, seed 1, each run phase starting on an empty L0, RocksDB's
  statistics off. Operations per run phase: A and F 17,000,000, E
  4,000,000, B, C and D 40,000,000.
- **Build, toolchain, RocksDB, options:** as Dec 30's prediction lists
  them: both engines built `hwcrc` with rustc 1.100.1 and the runner's GCC
  13.3.0, `librocksdb-sys` 0.16.0+8.10.0; the scripts stop unless
  RocksDB's LOG reports hardware CRC32C and `nproc` is 4.
- **Summaries:** `scripts/h2h_reads_table.py` (B, C, D) and
  `scripts/h2h_aef_table.py` (A, E, F), unchanged.
- **Runners:** GitHub's 4-vCPU `ubuntu-24.04` runners through
  `~/Projects/bin/offload`. GitHub assigns the CPU model.

## The commit under test, and how a job gets its script

The commit under test is main
`306ff0617a03b187de0c60291451f6931022d04a`. Every job, the dry run
included, is dispatched at that commit, and `job.sh` refuses to run (exit
97) unless `git rev-parse HEAD` prints exactly that hash and no tracked file
differs from it.

Over `src/`, `Cargo.toml` and `Cargo.lock`, 306ff06 differs from the code
Dec 30's YCSB jobs ran (e833031) in `src/replicated/server.rs`,
`src/replicated/transport.rs`, `src/bin/tpcc.rs` and one added unit test in
`src/bin/ycsb.rs` (`git diff --stat e833031 306ff06 -- src Cargo.toml
Cargo.lock`). None is on the path a YCSB run takes, so a job here measures
the engine Dec 30's jobs measured. The three job scripts and the three
summary scripts are unchanged.

On Dec 30 the scored jobs ran at the branch head that carried the
prediction, and the scorer compared that head's code with main's. Here the
jobs run at main itself, so this directory's scripts are not in the
checkout. `dispatch.sh` puts `job.sh` in the offload command, gzipped and
base64-encoded, with `W=<workload>` in front of it. The scorer decodes the
command recorded in each job's `offload.log` and requires it to be this
directory's `job.sh` byte for byte, run for the workload the job is listed
under.

Running at main loses one thing Dec 30 had: the job's commit no longer
contains the prediction. To keep that link, `job.sh` carries the sha256 of
this file's text above `## Outcome` and prints it as its first line, so
each `offload.log` names the frozen text the job ran under. A unit test
pins the hash in `job.sh` and `dry.sh` to this file, and the scorer voids a
job whose log names another.

## Do the Dec 30 jobs count as one of the three?

No. Each workload gets three fresh jobs. The Dec 30 job of each workload is
reported beside them and is in no range, band or verdict of this run. It
ran under another prediction, at another commit and with another command,
and it was seen before this file was written; counting it would let a
figure that is already known into a result that is not.

It is used in one place, as a fixed reference: Z4 asks whether a fresh job
on the Dec 30 job's CPU model reproduces it.

## What Dec 16–17 and Dec 30 measured

This engine's ops/s over RocksDB's at 4 client threads (W4), the median
paired ratio of each run order, rounded down. Noise floors are rounded up.

| workload | Dec 30 job | its CPU model | its W4 ratio | its W4 rate floor | Dec 16–17 jobs, by model | band (Z3) |
|---|---|---|---|---|---|---|
| A | 52690836365 | EPYC 9V45 | 0.83 to 0.84 | 17.7% | Xeon 6975P-C 0.95 to 0.99; EPYC 7763 1.23 | 0.75 to 1.40 |
| B | 52691045923 | EPYC 9V45 | 1.02 to 1.04 | 15.0% | Xeon 6975P-C 0.88; EPYC 9V45 1.00 to 1.09 | 0.78 to 1.25 |
| C | 52691288841 | EPYC 7763 | 1.33 to 1.34 | 8.1% | Xeon 6975P-C 0.89 to 0.92; Xeon Platinum 8573C 0.93 | 0.80 to 1.50 |
| D | 52691510468 | Xeon 6975P-C | 0.92 to 0.93 | 8.2% | Xeon 6975P-C 0.90 to 0.93; EPYC 9V74 1.12 to 1.13 | 0.80 to 1.30 |
| E | 52694479021 | Xeon 6975P-C | 1.04 to 1.08 | 18.0% | Xeon 6975P-C 1.10 to 1.12; Xeon Platinum 8370C 1.25 to 1.27 | 0.92 to 1.45 |
| F | 52695259186 | Xeon 6975P-C | 1.00 to 1.01 | 13.9% | Xeon 6975P-C 0.94; EPYC 9V74 1.04 to 1.07 | 0.85 to 1.25 |

Sources: `../2026-12-30-ycsb-h2h-main/scored.json`, `jobs.<id>.cells.<W>4`
(`ratios.rate`, `floors.rate`) for Dec 30 and `baseline.<id>.cells.<W>4`
for the 13 Dec 16–17 jobs (measured on that week's code).

## Predictions

W4 ratios, this engine's ops/s over RocksDB's, both run orders of every
valid job (36 figures when the run is complete).

**What I expect.** At threads = vCPUs this engine is level with RocksDB or
behind it on the Xeon 6975P-C, by up to about 12%, on A, B, C, D and F, and
level or slightly ahead there on E. It is ahead on some AMD EPYC models (C
on the EPYC 7763 near 1.33, A there near 1.2, D on the EPYC 9V74 near 1.1).
The lowest figure of the run is most likely A or B on a Xeon 6975P-C or an
EPYC 9V45, between 0.80 and 0.88. I do not expect this engine to be faster
than RocksDB beyond the noise at 4 threads on a Xeon 6975P-C on any
workload.

- **Z1. RocksDB within 1.5x**, the README's claim: every W4 ratio is at
  least 1/1.5 (0.667).
- **Z2. The lowest W4 ratio** of the run is at least 0.75. With 36 figures
  where Dec 30 had 12, a lowest figure under Dec 30's 0.83 is likely; one
  under 0.75 would mean a runner behaves unlike any measured so far.
- **Z3. Bands per workload,** on whatever models are drawn: every W4 ratio
  of the workload's three jobs is inside the band in the table above. Each
  band contains every Dec 16–17 and Dec 30 figure of its workload, and its
  upper end is at least (1 + f) / (1 − f) times its lower end, f being the
  Dec 30 job's W4 rate floor: no band is finer than the instrument.
- **Z4. Dec 30 reproduces on its model.** For each fresh job that draws the
  CPU model its workload's Dec 30 job drew: both orders' W4 ratio is within
  a factor 1 ± m of the Dec 30 job's median W4 ratio (the median of its two
  orders), m being the larger of the two jobs' W4 rate floors. Not measured
  for a workload none of whose jobs draws that model.
- **Z5. Two runners of one model agree.** No two fresh jobs of one workload
  on the same CPU model differ beyond the noise, by the rule under
  "Combining a workload's jobs". Not measured if no model repeats within
  any workload.
- **Z6. Read tails on the read workloads:** in every B, C and D job, both
  orders' W4 read p99 ratio (this engine's over RocksDB's) is at most 1.60.
  The highest so far are 1.34 (B on the Xeon 6975P-C, Dec 16) and 1.31 (D
  on the Xeon 6975P-C, Dec 30, where that figure's floor was 15.5%).
- **Z7. Same build and options.** Every job that produced its files passes
  every check under "Void jobs", items 2 to 6. A replaced job still counts,
  so one job with a wrong build leaves Z7 missed.

The 8-thread cells (W8), the other p99s and E's scan p99 are reported, not
predicted, as on Dec 30.

## Combining a workload's jobs

Fixed here, before any job:

1. **The claim for a workload** is the range over all its valid jobs' W4
   order ratios: 3 jobs, 2 run orders, 6 figures, lowest to highest. No
   median or mean across jobs is published, and no job is weighted.
2. **Rounding.** Written as a spread, the range is rounded outward (the
   low end down, the high end up). Quoted as this engine's rate over
   RocksDB's, each end is rounded down. Read p99 ratios round up.
3. **A job's noise** is its W4 rate floor, as on Dec 16, 17 and 30: the
   widest spread, (max − min) / median, of one engine's ops/s within one
   run order of that cell (`floors.rate` in the summary scripts). A verdict
   inside one job still needs both orders beyond that floor.
4. **"Differs beyond the noise"** between two groups of jobs of one
   workload: with m the largest W4 rate floor among the jobs of both
   groups, the first group is higher beyond the noise when its lowest order
   ratio is more than (1 + m) times the second group's highest. Otherwise
   the two do not differ beyond the noise. A group is all the workload's
   jobs on one CPU model; the same test compares two single jobs of one
   model.
5. **What may be said about the CPU model**, per workload:
   - one model drawn: nothing about models; the range is that model's;
   - no two models differ beyond the noise: "no difference between models
     beyond the noise";
   - two models differ beyond the noise, a model has two or more jobs, and
     no two jobs of one model differ beyond the noise: "models differ
     beyond the noise", with both groups' ranges;
   - two models differ but no model repeats, or two jobs of one model also
     differ: "jobs differ beyond the noise; the model is not separated from
     the runner".
   Three jobs can show a model effect only when a model repeats. A workload
   that draws three different models gets a range and no statement about
   models.
6. **The README's sentence** on the margin at threads = vCPUs gives each
   workload's range over its three jobs with the models drawn, led by the
   workload and model with the lowest ratio. The Dec 30 single-job figures
   stay beside it, dated. Across A to F the lowest and highest figure are
   given with their workload and model, and are not called a spread of the
   engine.

## Void jobs

A job is void, gives no figure and is listed with its reasons, when any of
these holds:

1. its command's exit code in `offload.json` is not 0. That covers a
   refusal at another commit (97), a failed toolchain install (98), a
   failed build (100), a failed test of the bench (101), a failed probe
   (104), a RocksDB that does not report hardware CRC32C (105), a runner
   without 4 vCPUs (106), too little disk (107), any failed run (the job
   script exits with their number) and offload's timeout (124, or 137 when
   it has to kill the command);
2. `offload.json` or any row names a commit other than the pinned one;
3. the command in `offload.log` is not this directory's `job.sh` carried
   whole with the job's workload, or the log does not name this file's
   frozen hash;
4. `build.txt` is not the `hwcrc` line, rustc is not 1.100.1, the C++
   compiler is not GCC 13.3.0, or RocksDB's LOG does not say
   `Supported on x86`;
5. RocksDB's LOG option lines or OPTIONS file differ from the Dec 16 B
   job's on the Xeon 6975P-C (49898032217), the reference Dec 30 used;
6. the runner does not have 4 vCPUs, `cells.txt` is not the workload's two
   cells, `ops.txt` is not the workload's operation count, or a round is
   missing (the rows are not exactly the 24 of 6 rounds, 2 cells and 2
   engines);
7. a run failed (`runs.tsv`), the summary script refuses the rows, or the
   job's own `summary.json` is not what its rows give.

A dry run's folder is void by items 3 and 6: it carries another command,
8 rows and another operation count. A job is never void for its CPU model
or for its figures.

A W4 cell whose shortest run phase is under 20 s is reported, not scored,
as on Dec 17 and Dec 30. Such a job is not void and is not replaced; its
workload is then incomplete. On Dec 30 the shortest W4 run phase was 25 s
(B).

## Jobs, replacements and the stopping rule

1. Eighteen scored jobs, three per workload, each one run of `job.sh` at
   the pinned commit with offload's `-t 90`. They go out in three rounds of
   A to F, so a workload's three jobs are spread over the run. At most 2
   are in flight at a time.
2. `dispatched.txt` lists every job as `<workload> <offload run id>`,
   appended as it is dispatched. The scorer refuses to score if a listed
   job has no folder, if a folder is not listed, or if a run id is listed
   twice.
3. Every valid job is scored and reported, whatever CPU it drew. No job is
   rerun because of its CPU or its numbers.
4. A void job is replaced once, by one more job of its workload. There are
   4 replacements in all. They are dispatched only after all eighteen
   first jobs have finished, and they go to the first void jobs in dispatch
   order. A void replacement is not replaced. So at most 22 jobs run.
5. The run stops when every workload has three valid jobs, or all 4
   replacements are used, or every void first job has had its replacement.
6. A workload left with fewer than three valid, scored jobs is incomplete.
   Its range is reported from the jobs it has, with their number. A missing
   job is not a pass: with any workload incomplete, a prediction that is
   not missed is scored "incomplete", never "held".

Dec 30's six jobs took 1,398 to 2,209 s each (`offload.json`, `seconds`):
about 23 to 37 minutes a job, 9 runner-hours for eighteen.

## The dry run

One unscored job runs first, `dry.sh` at the pinned commit with `-t 40`. It
runs Dec 30's dry script as committed at the pin
(`results/2026-12-30-ycsb-h2h-main/dry.sh`): each of the three job scripts
once (W=A, W=B and C) from a copy that differs in two lines, 2 rounds and
1,000,000 operations for A and 2,000,000 for B and C. It proves the commit
refusal passes at the pin, the build, the bench's tests, the hardware
CRC32C check, the row files of both run orders, the summaries and the
artifact layout. It passes when all three lines read
`RESULT W=<W> rc=0 rows=8 runs_failed=0 summary=ok` and, on its download
kept under `dry-run/<run id>/`, `score.py --dry dry-run/<run id>` passes:
the pinned commit, `dry.sh` carried whole, this file's hash in the log, and
for each of the three folders the build, toolchain, CRC32C, option, vCPU,
cell, row and summary checks of "Void jobs" read by the scorer's own
parser, with the dry run's 8 rows and operation counts.

The dry run's numbers are short runs of a different size. Nobody reads them
for direction, they are in no table, and no band, rule or script changes
because of them. If the dry run fails, the fix is a new commit before the
first scored job, with an addendum here; the three job scripts are never
changed.

## Scoring

`score.py` reads `protocol.json`, this file, `job.sh`, `dispatched.txt` and
`runner/` in this directory and writes `scored.json`. `protocol.json`
holds the constants below and the Dec 30 figures Z4 compares with; unit
tests pin each to this file or to its committed source. Every prediction is
reported as held, missed, not measured or incomplete, with the measured
figures.

## Constants

| constant | value |
|---|---|
| pinned commit | `306ff0617a03b187de0c60291451f6931022d04a` |
| jobs per workload | 3 |
| replacements in all | 4 |
| jobs in flight at most | 2 |
| offload timeout, scored job (minutes) | 90 |
| offload timeout, dry run (minutes) | 40 |
| rounds per job | 6 |
| rows per job | 24 |
| Z1: RocksDB within | 1.5 |
| Z2: lowest W4 ratio at least | 0.75 |
| Z6: W4 read p99 ratio at most | 1.60 |
| a W4 cell is scored from a shortest run phase of (seconds) | 20 |

## Outcome

Not run yet. Nothing has been dispatched.

## Addendum, 2026-12-31 (before any run): what the pre-pin scorer reads changed

Two independent reads of the scorer at 00edb67, before the pin, asked for
the changes below. Nothing had been dispatched, not even the dry run. The
text above stays as it was first pushed. No band, bound or combining rule
changes here; what changes is what is reported beside them, and that
rules the text already stated are now held by code.

**A1. A run that leaves no artifact (void item 8).** A dispatched run that
ends with no downloaded `offload.json` and `offload.log` (a lost runner,
a cancelled run) is void. `dispatch.sh collect` then writes
`no-artifact.json` in the job's folder: GitHub's status, conclusion,
creation and end times for the run, and the exit code of `offload wait`.
The job is listed with the reason, and it is replaced like any void first
job. Stop bound: a scored run still queued or running 180 minutes after
GitHub created it (a dry run: 80 minutes) is cancelled with `dispatch.sh
cancel` and collected as void. The bound is twice offload's timeout:
offload ends the command at the timeout, so a run not over at twice it
has spent at least the timeout outside the command. `cancel` refuses a
run younger than its bound. A run cancelled before its bound is void and
is not replaced, because a run's log can be read while it runs and an
early cancel could choose which runs count. That rule can leave a
workload incomplete; it can never add a job.

**A2. A W4 cell under the 20 s cut-off is reported against every bound.**
The cut-off stays as it is. A W4 cell whose shortest run phase is under it
is in no range and no prediction, and a runner where RocksDB is fastest is
the one most likely to fall under it, which is where the ratio is lowest.
So such a cell's two order ratios are printed beside its workload's range
in the outcome, and are to be printed beside it in the README. The scorer
reports for each bound whether the cell lies outside it: Z1 (1/1.5), Z2
(the lowest at least), Z3 (its workload's band) and, on B, C and D, Z6
(the read p99). This changes no status: a workload with such a cell is
still incomplete, not missed.

**A3. The margin beside every model statement.** The outcome and the
README print the margin m beside "no difference beyond the noise" and
every other statement of "Combining a workload's jobs": a margin of 8% to
18% (the W4 rate floors on Dec 30) makes "no difference beyond the noise"
a weak statement.

**A4. A replacement asks the scorer.** `dispatch.sh job <W> --replace`
first asks `score.py --replace <W>`, and is refused unless the stopping
rule calls for a replacement of that workload: it has a void first job,
not cancelled before its bound, among the first 4 void first jobs in
dispatch order, and fewer replacements so far than such jobs.

**A5. Three rounds of A to F, held by code.** Rule 1 of "Jobs,
replacements and the stopping rule" says the first eighteen jobs go out in
three rounds of A to F. It is held now: `dispatch.sh` refuses a first job
out of turn (job n must be the (n − 1) mod 6 + 1th of A to F), and the
scorer's stopping rule is broken unless the first eighteen lines of
`dispatched.txt` read A to F three times, in that order.

**A6. Known about the Dec 30 runs this follows.** The Dec 30 job scripts
did not refuse a run at another commit; their scorers compared the commit
each job recorded. The jobs here refuse one (void item 1, exit code 97).
None of the 13 Dec 30 job logs (7 fills, the dry run among them, and 6
YCSB) has a `crc32c.cc` compile line: each says "no crc32c.cc compile line
in cc's output". Each has RocksDB's LOG line `Fast CRC32 supported:
Supported on x86`, and that line is the gate here (void item 4).

**A7. The hash.** The frozen hash that `job.sh` and `dry.sh` carry, and
that void item 3 checks, is now that of this file above its last
"## Outcome" line: the text as first pushed and this addendum.

## Outcome

Not run yet. Nothing has been dispatched.
