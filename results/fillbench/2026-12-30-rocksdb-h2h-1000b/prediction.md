# Prediction: the 1000 B fills against RocksDB again, on main 306ff06 (Dec 30)

Written on Dec 30 (15:27 UTC) before any job of this run exists, the dry run
included. Nothing in this file above the `## Outcome` line is edited after
it is pushed; a correction goes in a dated addendum directly above that
line, before the first scored job, and never after it.

## Why

The README's write row gives two record sizes. The 100 B figures were
measured again on Dec 30 (`../2026-12-30-rocksdb-h2h-main/`). The 1000 B
figures are still Dec 16's (`../2026-12-16-rocksdb-h2h-hwcrc/`, cells S2 and
R2, main c7fab2f): level with or behind RocksDB on two Xeon models, ahead on
a third. A reader of the Dec 30 result cannot tell whether the write-path
changes since Dec 16 moved the 1000 B cells. This run measures them on
main's code as it is. No engine change is part of it. If this engine is
behind, that is the result.

## What runs

Dec 30's fill protocol with two more cells in each job.

- **Harness:** `results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh`, byte
  for byte as committed at the pinned commit, the harness of Dec 16 and of
  Dec 30. Dec 30's command was
  `rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 && RUSTUP_TOOLCHAIN=1.100.1 CELLS='S1 R1' bash results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh`.
  This run's `job.sh` does the same with `CELLS='S2 R2 S1 R1'`.
- **Cells**, in this order in every round, 8 client threads, seed 1,
  RocksDB's statistics off, a fresh directory for every run:
  - S2 fillseq, 1,000,000 records of 1000 B;
  - R2 fillrandom, 1,000,000 records of 1000 B;
  - S1 fillseq, 8,000,000 records of 100 B (the anchor);
  - R1 fillrandom, 8,000,000 records of 100 B (the anchor).
  The record counts are Dec 16's. The harness fixes them and
  `scripts/h2h_table.py` refuses a row with any other count, so Dec 30's
  protocol fixes the same counts and there was nothing to choose.
- **Rounds:** 4 per job, 2 per run order (odd rounds run RocksDB first in
  every cell, even rounds this engine), the arms interleaved in each round.
- **Build, RocksDB, options, durability:** as Dec 30's prediction lists
  them. Both arms are built `hwcrc`
  (`RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"`) with
  rustc 1.100.1 and the runner's GCC 13.3.0; the harness runs the bench's
  own tests and stops unless RocksDB's LOG reports
  `Fast CRC32 supported: Supported on x86`. RocksDB is `librocksdb-sys`
  0.16.0+8.10.0. WAL on and no fsync for both, no compression, 64 MiB
  memtables, a 256 MiB block cache.
- **Runners:** GitHub's 4-vCPU `ubuntu-24.04` runners through
  `~/Projects/bin/offload`. GitHub assigns the CPU model; it cannot be
  chosen.

Two things differ from Dec 16's 1000 B jobs, and neither can be avoided:

1. Dec 16 ran the 1000 B cells in a job with YCSB A and B
   (`CELLS='S2 R2 A B'`). Here they share a job with the 100 B cells. The
   1000 B cells still lead every round, as they did on Dec 16.
2. The 100 B cells now run after the 1000 B cells in each round. On Dec 30
   they ran alone. That is why they are an anchor with a tolerance (F9) and
   not a second measurement of the 100 B result.

## The commit under test, and how a job gets its script

The commit under test is main
`306ff0617a03b187de0c60291451f6931022d04a`. Every job, the dry run
included, is dispatched at that commit, and `job.sh` refuses to run (exit
97) unless `git rev-parse HEAD` prints exactly that hash and no tracked file
differs from it.

Over `src/`, `Cargo.toml` and `Cargo.lock`, 306ff06 differs from the code
Dec 30's fills ran (c199890) in `src/replicated/server.rs`,
`src/replicated/transport.rs`, `src/bin/tpcc.rs` and one added unit test in
`src/bin/ycsb.rs` (`git diff --stat c199890 306ff06 -- src Cargo.toml
Cargo.lock`). None is on the path a fill takes. The harness and
`scripts/h2h_table.py` are unchanged.

On Dec 30 the scored jobs ran at the branch head that carried the
prediction, and the scorer compared that head's code with main's. Here the
jobs run at main itself, so this directory's scripts are not in the
checkout. `dispatch.sh` puts the script in the offload command, gzipped and
base64-encoded, as Dec 30's fill dry run carried its script (base64, at
main c199890). The scorer decodes the command recorded in each job's
`offload.log` and requires it to be this directory's `job.sh` byte for
byte.

Running at main loses one thing Dec 30 had: the job's commit no longer
contains the prediction. To keep that link, `job.sh` carries the sha256 of
this file's text above `## Outcome` and prints it as its first line, so
each `offload.log` names the frozen text the job ran under. A unit test
pins the hash in `job.sh` and `dry.sh` to this file, and the scorer voids a
job whose log names another.

## What Dec 16 and Dec 30 measured

Ratios are this engine's rate over RocksDB's, the median of each run order,
rounded down. Noise floors are rounded up.

**1000 B, Dec 16, main c7fab2f**
(`../2026-12-16-rocksdb-h2h-hwcrc/scored.json`, `jobs.<id>.cells.S2` and
`.R2`, `l_over_o.rate`, and `jobs.<id>.noise_floor`):

| CPU model | job | fillseq (S2) | fillrandom (R2) | job's noise floor | verdict in both cells |
|---|---|---|---|---|---|
| Xeon 6975P-C | 49752005139 | 0.95 to 1.12 | 0.78 to 0.93 | 28.4% | no difference beyond the noise |
| Xeon Platinum 8573C | 49751843601 | 0.92 to 0.94 | 0.86 to 0.90 | 19.9% | no difference beyond the noise |
| Xeon Platinum 8370C | 49754708499 | 1.84 to 1.86 | 1.40 to 1.44 | 8.3% | this engine faster |

No AMD EPYC model ran the 1000 B cells against a RocksDB with hardware
CRC32C. The first Dec 16 run (`../2026-12-16-rocksdb-h2h/scored.json`,
RocksDB's CRC32C in software) drew an EPYC 9V74 twice: fillseq 1.77 to
1.95, fillrandom 1.31 to 1.33.

**1000 B random loads, Dec 30, main e833031.** The Dec 30 YCSB jobs
(`../../2026-12-30-ycsb-h2h-main/`) loaded 1,000,000 records of 1000 B with
hashed keys before every run phase, through the same `load` function
fillrandom times (`src/bin/ycsb.rs`), and their 8-thread cells loaded with 8
client threads. That is the R2 cell's timed phase, on main's code of that
day. Nobody scored it then. Per run order, the median over 3 rounds of this
engine's `load.ops_per_sec` over RocksDB's, from
`runner/<job>/rows/*8.json`:

| CPU model | job and cell | load ratio, RocksDB first / this engine first |
|---|---|---|
| Xeon 6975P-C | 52691510468 D8 | 0.80 / 0.78 |
| Xeon 6975P-C | 52694479021 E8 | 0.89 / 0.97 |
| Xeon 6975P-C | 52695259186 F8 | 0.81 / 0.80 |
| EPYC 9V45 | 52690836365 A8 | 1.28 / 1.32 |
| EPYC 9V45 | 52691045923 B8 | 0.99 / 1.17 |
| EPYC 7763 | 52691288841 C8 | 2.85 / 2.95 |

So on the Xeon 6975P-C this engine loaded 1000 B records at 0.78 to 0.97
times RocksDB's rate on Dec 30, where Dec 16's R2 cell gave 0.78 to 0.93.
The write-path changes that raised the 100 B fillrandom ratio there from
1.30 to 1.93 did not move the 1000 B load. These figures are why the bands
below sit where they do; they were read before this prediction was
written, and they are an estimate, not a baseline the scorer compares with.

**100 B, Dec 30, main c199890** (`../2026-12-30-rocksdb-h2h-main/scored.json`,
`by_cpu.<model>.S1` and `.R1`, and the largest `jobs.<id>.noise_floor` on
the model): the anchor table under F9.

## Predictions

This engine's rate over RocksDB's, the median of each run order. A band
holds when both orders of every valid job on that model are inside it. A
model no job draws is "not measured".

| | CPU model, as `lscpu` prints it | fillseq 1000 B (S2) | fillrandom 1000 B (R2) | verdict |
|---|---|---|---|---|
| F1 | `Intel(R) Xeon(R) 6975P-C` | 0.75 to 1.35 | 0.62 to 1.12 | never this engine faster |
| F2 | `INTEL(R) XEON(R) PLATINUM 8573C` | 0.74 to 1.13 | 0.70 to 1.07 | never this engine faster |
| F3 | `Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz` | 1.45 to 2.30 | 1.10 to 1.80 | no prediction |
| F4 | `AMD EPYC 7763 64-Core Processor` | no band | 2.20 to 3.80 | always this engine faster |
| F5 | `AMD EPYC 9V45 96-Core Processor` | no band | 0.85 to 1.60 | no prediction |
| F6 | `AMD EPYC 9V74 80-Core Processor` | 1.35 to 2.20 | 0.95 to 1.60 | no prediction |

- **F1 and F2 are the expected result on the Xeons that were level or
  behind on Dec 16: level or behind again.** I expect fillseq near 1.0 and
  fillrandom near 0.85 on the Xeon 6975P-C, and near 0.93 and 0.88 on the
  Xeon Platinum 8573C. "Never this engine faster" means no 1000 B cell of
  any job on that model gets the verdict "this engine faster"; "RocksDB
  faster" and "no difference beyond the noise" both fit the prediction.
  Whether the gap clears the noise depends on the job's floor, which was
  28.4% and 19.9% there on Dec 16, so I do not predict which of the two.
- **No band is finer than the instrument.** Each F1 to F3 band's upper end
  is at least (1 + f) / (1 − f) times its lower end, f being that model's
  Dec 16 noise floor: a job that measures the Dec 16 centre again, anywhere
  inside its own noise, stays in the band.
- **F3:** the Xeon Platinum 8370C was not drawn on Dec 30. If it is drawn,
  I expect Dec 16's lead to hold.
- **F4 and F5** take their fillrandom band from the Dec 30 loads above and
  have no fillseq band, because no fillseq figure at 1000 B exists for
  those models. On the EPYC 7763, RocksDB itself ran 100 B fillseq at under
  a third of its Xeon rate on Dec 16 and Dec 30, so I expect this engine
  faster beyond the noise in both 1000 B cells there.
- **F6** rests on the first Dec 16 run, whose RocksDB used software CRC32C,
  less the few percent hardware CRC32C gave RocksDB.
- **Any other CPU model:** reported, with no prediction.
- **F7. RocksDB did not change at 1000 B.** On each CPU model that ran the
  1000 B cells on Dec 16 and runs them here, RocksDB's median rate per cell
  is within m of its Dec 16 median. m is the largest noise floor among the
  Dec 16 job and this run's jobs on that model.
- **F8. Neither did this engine.** The same comparison for this engine's
  median rate per 1000 B cell, with the same m. This is the prediction that
  the Dec 16 to Dec 30 write-path gains (1.49 times at 100 B fillrandom on
  the Xeon 6975P-C) do not carry to 1000 B.
- **F9. The 100 B anchor.** In every valid job on a model Dec 30 drew, both
  orders' ratios in S1 and in R1 lie between Dec 30's lowest ratio for that
  model and cell times (1 − m) and its highest times (1 + m). m is the
  larger of Dec 30's largest noise floor on that model and this job's floor
  over its two 100 B cells alone (the quantity Dec 30's floor was).

  | CPU model, as `lscpu` prints it | S1 on Dec 30 | R1 on Dec 30 | largest floor on Dec 30 |
  |---|---|---|---|
  | `INTEL(R) XEON(R) PLATINUM 8573C` | 2.28 to 2.48 | 1.74 to 1.84 | 12.6% |
  | `Intel(R) Xeon(R) 6975P-C` | 2.21 to 2.29 | 1.93 to 1.97 | 6.7% |
  | `AMD EPYC 9V45 96-Core Processor` | 2.83 to 3.35 | 2.36 to 2.39 | 27.3% |
  | `AMD EPYC 9V74 80-Core Processor` | 4.52 to 4.53 | 3.66 to 3.86 | 7.8% |
  | `AMD EPYC 7763 64-Core Processor` | 5.92 to 5.97 | 4.58 to 4.94 | 4.1% |

  A job whose anchor is off is not void and is not replaced: no job is
  dropped for its numbers. It is marked, and the outcome gives its 1000 B
  figures with the mark, so a runner that did not behave like Dec 30's can
  be seen.
- **F10. Write amplification**, this engine's over RocksDB's, both orders
  of every valid job: 0.85 to 1.35 in the 1000 B cells (Dec 16: 0.98 to
  1.13) and 0.90 to 1.70 in the 100 B cells (Dec 30's band; it measured
  1.08 to 1.54).
- **F11. Same build and options.** Every job that produced its files
  passes every check under "Void jobs", items 2 to 6. A replaced job still
  counts, so one job with a wrong build leaves F11 missed.

## Noise floor and verdict

As on Dec 16 and Dec 30, unchanged:

- A job has one noise floor: the widest spread, (max − min) / median, of
  one engine's rate within one run order, over every cell the job ran
  (`scripts/h2h_table.py`, `noise_floor`).
- "This engine faster" holds for a cell only if both run orders' median
  ratios are above 1 by more than that floor; "RocksDB faster" only if both
  are below 1 by more than it; otherwise "no difference beyond the noise".
- Jobs are reported per CPU model and never pooled across models.

A job here runs four cells where a Dec 30 job ran two, so the floor that
judges its 100 B cells can be set by a 1000 B cell. On Dec 16 the 1000 B
fillseq cell set both wide floors; its runs lasted 4 to 10 s in those two
jobs. The scorer
records the floor over the 1000 B cells alone and over the 100 B cells
alone beside the job's floor. Verdicts use the job's one floor, as the
rule says.

## Void jobs

A job is void, gives no figure and is listed with its reasons, when any of
these holds:

1. its command's exit code in `offload.json` is not 0. That covers a
   refusal at another commit (97), a failed toolchain install (98), a
   failed build (100), a failed test of the bench (101), a failed probe
   (104), a RocksDB that does not report hardware CRC32C (105), any failed
   run (the harness exits with their number) and offload's timeout (124, or
   137 when it has to kill the command);
2. `offload.json` or any row names a commit other than the pinned one;
3. the command in `offload.log` is not this directory's `job.sh` carried
   whole, or the log does not name this file's frozen hash;
4. `build.txt` is not the `hwcrc` line, rustc is not 1.100.1, the C++
   compiler is not GCC 13.3.0, or RocksDB's LOG does not say
   `Supported on x86`;
5. RocksDB's LOG option lines or OPTIONS file differ from Dec 16's Xeon
   6975P-C job's (49752082702), the reference Dec 30 used;
6. the runner does not have 4 vCPUs, `cells.txt` is not `S2 R2 S1 R1`, a
   round is missing (the rows are not exactly the 32 of 4 rounds, 4 cells
   and 2 engines), or `runs.tsv` has a nonzero exit code;
7. `scripts/h2h_table.py` refuses its rows. It refuses any record count but
   the scored ones, so a dry run's rows are void by this item even if
   someone copies them into `runner/`.

A job is never void for its CPU model or for its figures.

## Jobs, replacements and the stopping rule

1. Six scored jobs, slots 1 to 6, each one run of `job.sh` at the pinned
   commit with offload's `-t 60`. At most 2 are in flight at a time, so
   they go out in three waves of 2.
2. `dispatched.txt` lists every job as `<slot> <offload run id>`, appended
   as it is dispatched. The scorer refuses to score if a listed job has no
   folder, if a folder is not listed, or if a run id is listed twice.
3. Every valid job is scored and reported, whatever CPU it drew. No job is
   rerun because of its CPU or its numbers.
4. A void job is replaced once, by one more job in its slot. There are 2
   replacements in all. They are dispatched only after all six first jobs
   have finished, and they go to the first void jobs in dispatch order. A
   void replacement is not replaced. So at most 8 jobs run.
5. The run stops when every slot has a valid job, or both replacements are
   used, or every void first job has had its replacement.
6. A slot left without a valid job is missing. A missing slot is not a
   pass: with any slot missing, a prediction that is not missed is scored
   "incomplete", never "held".
7. Dec 30's rule 2 (three more jobs until a batch draws a Xeon 6975P-C, up
   to 9) is not carried over: this run has a fixed budget of 6 jobs. If no
   job draws a Xeon 6975P-C or a Xeon Platinum 8573C, F1 or F2 is "not
   measured", the Dec 16 figures stay in the README as dated figures, and
   the outcome says the model was not drawn.

Dec 30's six fill jobs took 730 to 1,285 s each (`offload.json`,
`seconds`); the 1000 B cells of a Dec 16 job took 113 to 191 s of run time
on the three Xeons (`runs.tsv`, `secs`). Together that is about 14 to 25
minutes a job, 2 runner-hours for six.

## The dry run

One unscored job runs first, `dry.sh` at the pinned commit with `-t 25`. It
runs the harness from a copy that differs in four lines, the four record
counts divided by 100, with 2 rounds. It proves the commit refusal passes
at the pin, the build, the bench's tests, the hardware CRC32C check, the
row files of both run orders and the artifact layout. The harness's last
step, the summary, must refuse those rows; the dry run passes when it
prints `RESULT rc=1 rows=16 runs_failed=0 summary=refused`. Its download is
kept under `dry-run/<run id>/`, and `score.py --dry` reads it with the
scorer's own row parser.

The dry run's numbers are tiny runs of a different size. Nobody reads them
for direction, they are in no table, and no band, rule or script changes
because of them. If the dry run fails, the fix is a new commit before the
first scored job, with an addendum here; the harness itself is never
changed.

## Scoring and what is published

`score.py` reads `protocol.json`, this file, `job.sh`, `dispatched.txt` and
`runner/` in this directory and writes `scored.json`. `protocol.json`
holds the constants below and the Dec 16 and Dec 30 figures the predictions
compare with; unit tests pin each to this file or to its committed source.

- Every prediction is reported as held, missed, not measured or
  incomplete, with the measured figures.
- Per CPU model the outcome gives the range of each cell over that model's
  jobs: as a spread, rounded outward (the low end down, the high end up);
  quoted as this engine's rate over RocksDB's, each end rounded down. Write
  amplification rounds up.
- **README rule.** The write row's 1000 B sentence ("At 1000 B the result
  depends on the CPU: ...") is replaced by this run's figures, dated Dec 30
  on main 306ff06, led by the CPU model with the smallest fillrandom ratio,
  whether the figures are higher or lower than Dec 16's. Where the verdict
  is "RocksDB faster", the README says RocksDB is faster there. A model
  that is not measured keeps its Dec 16 figures, marked as Dec 16's. The
  100 B figures in the README stay Dec 30's: the anchor cells here are not
  published as a new 100 B result.

## Constants

| constant | value |
|---|---|
| pinned commit | `306ff0617a03b187de0c60291451f6931022d04a` |
| cells, in each round's order | `S2 R2 S1 R1` |
| rounds per job | 4 |
| scored jobs (slots) | 6 |
| replacements in all | 2 |
| jobs in flight at most | 2 |
| offload timeout, scored job (minutes) | 60 |
| offload timeout, dry run (minutes) | 25 |
| write amplification band, 1000 B cells | 0.85 to 1.35 |
| write amplification band, 100 B cells | 0.90 to 1.70 |

## Outcome

Not run yet. Nothing has been dispatched.

## Addendum, 2026-12-31 (before any run): what the pre-pin scorer reads changed

Two independent reads of the scorer at 00edb67, before the pin, asked for
the changes below. Nothing had been dispatched, not even the dry run. The
text above stays as it was first pushed. Where a rule here changes a
result, the scorer reports both: the result under the text as first pushed
is the primary score (`status`, `held` and `first_pushed` in
`scored.json`), and the addendum's is beside it (`addendum`, and `readme`
for what the README prints).

**A1. A run that leaves no artifact (void item 8).** A dispatched run that
ends with no downloaded `offload.json` and `offload.log` (a lost runner,
a cancelled run) is void. `dispatch.sh collect` then writes
`no-artifact.json` in the job's folder: GitHub's status, conclusion,
creation and end times for the run, and the exit code of `offload wait`.
The job is listed with the reason, and it is replaced like any void first
job. Stop bound: a scored run still queued or running 120 minutes after
GitHub created it (a dry run: 50 minutes) is cancelled with `dispatch.sh
cancel` and collected as void. The bound is twice offload's timeout:
offload ends the command at the timeout, so a run not over at twice it
has spent at least the timeout outside the command. `cancel` refuses a
run younger than its bound. A run cancelled before its bound is void and
is not replaced, because a run's log can be read while it runs and an
early cancel could choose which runs count. That rule can leave a slot
missing; it can never add a job.

**A2. Each 1000 B verdict under the 1000 B floor too.** Each 1000 B cell's
verdict is also given under the floor of that job's 1000 B cells alone
(`floor_1000b`, which the scorer already recorded), beside the verdict
under the job's one floor. F1 and F2 ("never this engine faster") are
scored under the 1000 B floor as well: a 100 B cell can widen the job's
floor and turn "RocksDB faster" or "this engine faster" into "no
difference beyond the noise", which makes "never this engine faster"
easier to hold. F4 ("always this engine faster") keeps the job's floor,
the wider of the two. The README rule changes the same way: the README
says RocksDB is faster in a 1000 B cell wherever the 1000 B floor says
so, and says this engine is faster only where the job's floor says so.

**A3. The floor beside every verdict.** The outcome table and the README
give the floor beside every verdict, "no difference beyond the noise"
included: with floors as wide as Dec 16's (F1 to F3 above), that verdict
says little. The outcome also says, in words, that a held 100 B anchor
(F9) proves nothing about the 1000 B cells.

**A4. A replacement asks the scorer.** `dispatch.sh job <slot> --replace`
first asks `score.py --replace <slot>`, and is refused unless the stopping
rule calls for a replacement in that slot: its first job is void, was not
cancelled before its bound, is among the first 2 void first jobs in
dispatch order, and has no replacement yet.

**A5. What F7 and F8 compare.** "Median rate per cell" is the median, over
that model's valid jobs and both run orders, of each run order's median
rate in the cell. It is compared with the Dec 16 rate in `protocol.json`
(`dec16_1000b`).

**A6. A correction to "No band is finer than the instrument".** Its second
sentence is false at two ends. Take the Dec 16 centre as the midpoint of
the two run orders' ratios. A job that measures that centre times
(1 − f) falls below F1's lower end by 0.0046 in S2 (1.0401 × (1 − 0.2834)
= 0.7454, against 0.75) and by 0.0039 in R2 (0.6161, against 0.62). The
other ten ends of F1 to F3 hold. The first sentence holds: each upper end
is at least (1 + f) / (1 − f) times its lower end. No band changes.

**A7. Known about the Dec 30 runs this follows.** The Dec 30 job scripts
did not refuse a run at another commit; their scorers compared the commit
each job recorded. The jobs here refuse one (void item 1, exit code 97).
None of the 13 Dec 30 job logs (7 fills, the dry run among them, and 6
YCSB) has a `crc32c.cc` compile line: each says "no crc32c.cc compile line
in cc's output". Each has RocksDB's LOG line `Fast CRC32 supported:
Supported on x86`, and that line is the gate here (void item 4).

**A8. The hash.** The frozen hash that `job.sh` and `dry.sh` carry, and
that void item 3 checks, is now that of this file above its last
"## Outcome" line: the text as first pushed and this addendum.

## Outcome

Not run yet. Nothing has been dispatched.
