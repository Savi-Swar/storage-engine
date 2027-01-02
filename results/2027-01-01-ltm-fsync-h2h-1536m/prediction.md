# Prediction: RocksDB head-to-head with more data than memory, and with fsync, at a 1.5 GiB limit (Jan 1)

Written on Jan 1 (01:07 UTC), before any job of this version exists, its dry
run included. Nothing in this file above the last `## Outcome` line is edited
after it is pushed; a correction goes in a dated addendum directly above that
line, before the first scored job, and never after it.

## This is the second version, and why

The first version (`../2026-12-31-ltm-fsync-h2h/`) had a 1 GiB limit. **It was
stopped by its own rule before any scored job, and the cause was this
engine:** in the dry run (offload run 53060355810) its own memory peaked at
869.6 MiB in the 1000 B fill, over that text's 800 MiB. RocksDB's peak in the
same cell was 378.4 MiB. Under the same settings this engine needs more than
twice RocksDB's memory there. That is a limit of this engine, and the outcome
of this version and the README say so, whatever the figures here are.

**The first dry run's rates had been seen when this was written.** Its rule
was not to read them for direction; they were printed in the log all the
same. This engine's over RocksDB's, one short unscored pair each, rounded
down: FR1000L 3.27x; C100 0.87x and 0.89x; An100 0.74x and 1.16x. So this is
not a blind prediction. **The bands, floors, headline predictions and rules
for a figure are the first version's, unchanged,** although FR1000L's pair
was far above its band (B4, 0.60 to 1.20): I now expect B4 to miss high, and
it counts as a miss if it does.

This second version, its one dry run and the rule that no third follows were
approved on Jan 1 by the session that coordinates this repository's runs.

What changed from the first version:

| | first | this one |
|---|---|---|
| memory limit | 1 GiB | 1.5 GiB |
| records of the cells over the limit | 48,000,000 and 5,600,000; 10,000,000 | 1.5 times as many |
| stop bound on an engine's own memory | 800 MiB | 1,200 MiB |
| who checks that bound | read by hand | `score.py --dry` |
| the dry run's fills at the scored size | FR1000L | FR1000L and FR100L |
| time limits | | longer; RocksDB's FR1000L took 628 s of 1,080 s |
| free disk asked for | 45 GiB | 50 GiB at the start, 16 GiB before each run |
| jobs in flight | 2 | 1 |

## Why

Every published comparison with RocksDB in this repository ran on data that
fits in memory, with no fsync. This engine's best figures (100 B fills at
1.7x RocksDB's rate or more on Dec 30, YCSB A to F at 0.83x to 1.34x) may
hold only there. This run asks two questions:

1. Is this engine still faster on 100 B writes when every write group is
   fsynced, or when the data is 5 times the memory?
2. Is RocksDB still within 1.5x on YCSB A, B and C when the data is 5 to 10
   times the memory?

A loss is the likely answer to parts of both, and is published as it is.

## What runs

Two engines, matched settings: 64 MiB memtables, a 256 MiB block cache, 4 KiB
blocks, a Bloom filter of 10 bits per key, no compression, one flush and one
compaction thread, buffered I/O, the WAL on, RocksDB's statistics off, seed 1.

**The memory limit.** Every measured run starts the bench in its own cgroup
with `memory.max` at 1.5 GiB (1,610,612,736 bytes) and `memory.swap.max` at 0,
after a `sync` and a drop of the page cache. In cgroup v2 the limit counts
page cache too, so 1.5 GiB is all the memory the engine and its cached files
have. The job proves the limit before it measures anything: an allocation of
2.25 GiB inside the same wrapper must be killed.

| cell | workload | records | threads | fsync | over the limit |
|---|---|---|---|---|---|
| FS100s, FR100s | fillseq, fillrandom | 300,000 of 100 B | 8 | every write group | no |
| FS1000s, FR1000s | fillseq, fillrandom | 300,000 of 1000 B | 8 | every write group | no |
| FR100L | fillrandom | 72,000,000 of 100 B | 8 | none | yes, 5.3x |
| FR1000L | fillrandom | 8,400,000 of 1000 B | 8 | none | yes, 5.3x |
| C100, C1000 | YCSB C | 72,000,000 of 100 B, 15,000,000 of 1000 B | 4 | no writes | yes, 5.3x and 9.4x |
| Bs100, Bs1000 | YCSB B | the same | 4 | every write group | yes |
| As100, As1000 | YCSB A | the same | 4 | every write group | yes |
| An100, An1000 | YCSB A | the same | 4 | none | yes |

"Over the limit" is keys and values over 1.5 GiB; keys are 20 bytes. The two
parts of the question are kept apart on purpose: an fsync waits long enough
to hide a cache miss, so the synced fills test fsync alone, the L fills, C
and An test memory alone, and Bs and As both.

| job type | cells | rounds | time limit (`-t`) |
|---|---|---|---|
| W | FS100s, FR100s, FS1000s, FR1000s | 4 | 75 min |
| L100 | FR100L | 2 | 220 min |
| L1000 | FR1000L | 2 | 180 min |
| YR100 | C100, Bs100 | 4 | 120 min |
| YR1000 | C1000, Bs1000 | 4 | 120 min |
| YW100 | As100, An100 | 4 | 140 min |
| YW1000 | As1000, An1000 | 4 | 155 min |

- **Rounds.** Each round runs every cell once per engine. W and Y jobs run
  RocksDB first in rounds 1 and 3 and this engine first in rounds 2 and 4;
  the cell order is reversed in rounds 3 and 4. L jobs have one round per
  order: job 1 starts with RocksDB, job 2 with this engine.
- **The Y load** is one per engine per job, in key order, not synced, not
  under the limit and not scored (job 1 loads RocksDB first, job 2 this
  engine). A synced load of 72,000,000 records would take 25 to 116 minutes
  per engine at the synced rates measured on Dec 16. Then each run opens the
  loaded database under the limit, warms up for 15 s (not recorded) and
  measures for 40 s. Write cells flush and finish compaction before they
  exit, so one run's compaction debt is not the next run's.
- **Runners:** GitHub's 4-vCPU `ubuntu-24.04` runners through
  `~/Projects/bin/offload`, one job per runner. GitHub assigns the CPU model,
  and the disk differs with it.
- **Build:** both engines `hwcrc` (x86-64-v3 with PCLMULQDQ) with rustc
  1.100.1 and GCC 13.3.0, `librocksdb-sys` 0.16.0+8.10.0, as on Dec 16, 17
  and 30. The job stops unless RocksDB reports hardware CRC32C and `nproc`
  is 4.

**The commit under test** is main `cfdeef5104a1c94de13fb2b12c222fc4e90d0976`.
Its storage engine (`src/` outside `src/bin/` and `src/replicated/`) and its
dependencies are byte for byte those of the Dec 30 comparisons. What changed
since is the bench (`src/bin/ycsb.rs`: timed runs, latencies on a loaded
database, key-ordered loads, the cgroup's readings in every row), a test in
the TPC-C bench and the replicated server, which no job here runs. `job.sh` is not at
that commit: `dispatch.sh` carries it in the offload command, and the job
refuses any other checkout. It prints the sha256 of this file above
`## Outcome` as its first line, and the scorer voids a job whose log names
another text or whose command carried another script.

## What "fsync" means here

A synced figure is **fsync on a hosted runner's disk (p50 0.26 ms)**, the
figure measured on Dec 9 (`../tpcc/2026-12-09-runner-fsync/`), and never more
than that. The one committed mount record of such a runner is ext4 with
`nobarrier`, where an fsync does not make the device flush its own cache, so
nothing here is a claim about power loss. Each job measures its own disk's
fsync before the rounds, and the outcome prints that p50 beside every synced
figure. This engine calls fsync; RocksDB, with its default options, calls
fdatasync.

## Bands

This engine's ops/s (or writes/s) over RocksDB's: the median of the paired
per-round ratios of each run order, in each of the two jobs, so 4 figures per
cell. A band holds if every figure of its cells is inside it, ends included.

| id | cells | band | floor | what I expect, and why |
|---|---|---|---|---|
| B1 | FS100s, FR100s | 0.75 to 1.35 | 20.5% | No difference. Both engines wait on one sync per write group; the 1.7x to 5.9x without fsync is CPU time in the memtable and WAL path, which the wait hides |
| B2 | FS1000s, FR1000s | 0.70 to 1.30 | 20.5% | No difference, leaning below 1: without fsync these fills were 0.78x to 1.12x on two of three CPU models (Dec 16) |
| B3 | FR100L | 0.65 to 2.00 | 27.3% | Faster or no difference. Both engines are held back by one compaction thread, and this engine rewrites more per record (write amplification 1.09x to 1.54x RocksDB's on Dec 30) |
| B4 | FR1000L | 0.60 to 1.20 | 28.4% | No difference or slower. A Xeon Platinum 8370C, at 1.40x or more in memory on Dec 16, could miss this band high |
| B5 | C1000 | 0.75 to 1.10 | 8.1% | Slower or no difference. A miss costs one disk read in both, but this engine gives the kernel no random-access hint and holds a larger index in memory |
| B6 | C100 | 0.70 to 1.05 | 8.1% | Slower. As C1000, and with no key prefix compression fewer records fit in a cached block |
| B7 | Bs1000 | 0.70 to 1.10 | 15.0% | Slower or no difference: C with 5% synced updates |
| B8 | Bs100 | 0.70 to 1.05 | 15.0% | Slower or no difference |
| B9 | As100, As1000 | 0.75 to 1.20 | 17.7% | No difference: half the operations wait on a sync, the same for both |
| B10 | An1000 | 0.40 to 0.95 | 17.7% | **Slower beyond the noise.** Compaction reads go through this engine's block cache and push out the hot blocks; I give a 40% chance to a ratio under 0.667 |
| B11 | An100 | 0.50 to 1.10 | 17.7% | Slower or no difference |

The bands are judgements from the reasons beside them, not derived from a
model. "Floor" is the noise floor of the nearest committed job, rounded up
(`protocol.json` names each source); every band is wider than (1 + floor) /
(1 - floor), so none is finer than the noise already seen. Those floors come
from runs in memory; a disk shared with other machines may be noisier.

- **B12, latency.** The read p99 and update p99 ratios (this engine's over
  RocksDB's) are between 0.70 and 1.50 in every Y cell that has the
  operation. An1000's read p99 has no band: I expect it above 1.5. A
  percentile is its histogram bucket's upper edge, at most 1/1024 wide.

## Headline predictions

- **H1.** No synced fill cell shows this engine faster beyond the noise in
  both jobs. If H1 holds, "faster on 100 B writes" is a statement about
  writes without fsync, and the README says so.
- **H2. Within 1.5x.** Every C, Bs and As figure is at least 0.667.
- **H3.** The lowest C, Bs or As figure is at least 0.70.
- **H4.** An1000: RocksDB is faster beyond the noise in both jobs.
- **H5.** FR100L: in each job whose CPU model Dec 30's 100 B fills drew,
  both figures are below the lowest in-memory fillrandom ratio measured on
  that model. Not measured for another model.
- **H6.** Every job that left its files was built, and configured RocksDB, as
  the Dec 16 reference job (`../2026-12-16-bd-at-vcpus/runner/49898032217`):
  commit, command, build flags, rustc, GCC, CRC32C line, LOG option lines and
  OPTIONS file.

## Rules

- **Noise floor**, per cell and figure in each job: the widest (max - min) /
  median of one engine's values within one run order. An L job has one run
  per order, so its floor is the wider of the two engines' two-run spreads.
  That is a weaker floor, and the outcome marks it.
- **Verdict:** faster or slower only if both orders' ratios lie beyond 1 +/-
  the floor; otherwise no difference. A cell's claim needs the same verdict
  in both jobs; otherwise each job is reported with its CPU model.
- **Held, missed, incomplete, void.** One figure outside is a miss, whatever
  else is missing. A prediction with a figure missing is never held: it is
  incomplete, or void if it has no figure.
- **Killed at the limit.** An engine killed for memory while the other
  finished is a result, not a void: the cell is failed for that engine, its
  band is missed, and a kill of this engine counts as a ratio of 0 in H2 and
  H3. A kill of RocksDB gives H2 and H3 no figure from that cell, so
  they are incomplete unless another figure misses them. In H4 a kill of
  this engine alone is a loss to RocksDB, and any kill of RocksDB misses it.
  If both are killed in one round, the cell is not measured.
- **A void run** gives no figure. A run is void if its cgroup's limit was not
  1.5 GiB or swap was not 0, if it ran in the root cgroup, if the cache drop
  failed, if swap was used, if it ran on another machine than its job, or if
  its row is not the run its cell names. A run over the limit is also void if
  its data on disk is under 4.5 times the limit or its memory peak under 95%
  of it; a fill that was killed counts whatever size its data had reached. A
  Y run is void if the storage reads in its window are under 4 KiB
  for 5% of its reads (the data was cached somewhere), or if its engine's
  load was not the stated one. A cell needs all its rounds.
- **A short run:** a W cell with a run under 5 s is reported, not scored.
- **Rounding** is against this engine: rate ratios down; latency,
  amplification and memory ratios and floors up. Verdicts and bands use the
  unrounded values.

## Jobs, replacements and the stop rule

Two jobs of each type, 14 in all, dispatched as job 1 of each type in the
table's order and then job 2 of each. A job is failed if it is void as a
whole (another commit, command, text, build or machine; no artifact) or if no
cell of it has a result. A failed first job is replaced once, after all 14
are collected; the 4 replacements go to the first failed jobs in dispatch
order, 18 jobs at most. No job is run again for its numbers or its CPU
model, and every completed job is reported.

A scored run still queued or running 300 minutes after GitHub created it is
cancelled, and is then void and replaced like any other (a dry run: 310
minutes). A run cancelled before its bound is void and not replaced.

## The dry run

One unscored job after this text is pushed, before the pin. It runs `job.sh`
itself: W, L1000, YR1000 and YW1000 at sizes of seconds under a 192 MiB
limit, then at the scored limit both 100 B loads with two rounds of C100 and
An100 at a 10 s window, and one FR1000L and one FR100L fill per engine. It must pass
`score.py --dry`. If the limit cannot be put in force, nothing is scored and
the outcome is "not measurable on free runners".

Its rates are not read for direction. It may change these two settings, by
these rules and in an addendum, and no other:

- **Warmup:** the longest time any of its C100 or An100 runs took to reach
  95% of the limit, rounded up to 5 s, if that is more than 15 s.
- **Time limits**, upward only: if a load or a fill took more than half of
  its own time limit, that limit and its job's `-t` double.

No scored job follows a dry run that fails `score.py --dry`. If the scripts
are at fault, the fix goes in an addendum and a new dry run must pass; the fix
changes no cell, setting, band or rule. If a condition of the rules cannot be
met on a runner (the limit, or the Y runs' storage reads), nothing is scored
under this text.

**The memory stop.** If either engine's own memory passes **1,200 MiB** in any
run of the dry run at the scored limit, no scored job runs, the comparison is
closed as "not run, memory limit", and no third version follows. Its own
memory is the larger of the highest 2 s sample of the cgroup's anonymous
memory and the process's peak resident memory; the read-back after a fill
counts. `score.py --dry` checks it.

Why 1,200 MiB: it is 78.1% of the limit, the same share as 800 MiB was of
1 GiB. Past that share less than a quarter of the limit is left for cached
files, the kernel's own memory and growth between two samples, and the run
tests who is killed first. The share was set before the first dry run and is
kept. The limit itself, 1.5 GiB, was chosen after seeing the 869.6 MiB, to
leave such a peak room under the same share.

## The memory I expect, and from what

From the layouts in `src/` and the first dry run's samples, for this engine:

| part | grows with the data? | 1000 B fill | 100 B fill |
|---|---|---|---|
| block cache, 256 MiB, held twice | no | 518 MiB | 518 MiB |
| three 64 MiB memtables | no | 192 MiB | 193 MiB |
| every open table's whole index | yes | 84 MiB | 90 MiB |
| every open table's Bloom filter | yes | 10 MiB | 86 MiB |
| not explained, from the first dry run | see below | 97 MiB | 97 MiB |
| **expected peak** | | **901 MiB** | **984 MiB** |

- **Held twice** is my reading, not a finding. Compaction reads go through the
  block cache, and the 554 MiB before the read-back is about what a full cache,
  the memtables and the tables add up to. Yet the read-back adds 316 MiB, 264
  of it within 2 s. The likeliest reason I see is that the allocator keeps the
  old blocks' memory while another thread allocates new ones. Nothing tested
  that, so the cause is not shown. RocksDB's 233 MiB there is no more than its
  own cache filling.
- **The same sum at the first version's sizes** gives 772 MiB for its 1000 B
  fill, 97 under the 870 measured. For C100 (cache and tables) it gives 376
  against 394 measured, so reads alone leave 18 MiB unexplained. For An100
  (and memtables) it gives 569 against 659 and 670.
- **Why I take the 97 MiB as fixed:** it comes with writing, and it is about
  the same, 90 to 101 MiB, in An100's 10 s window of updates as in a 3 minute
  fill.
- **If it grew with the tables instead,** the peaks would be 950 and
  1,160 MiB.
- These are sampled anonymous memory. Peak resident memory, which the stop
  rule also reads, was 10 to 16 MiB higher in the first dry run. So I expect
  the rule to read about 1,000 MiB, or 1,176 if the unexplained part grows with
  the tables. **Neither is a bound.** No 100 B fill has been measured: its
  memtable entries waste more to alignment than the sum counts, and more
  levels or open iterators at 72,000,000 records would add tens of MiB. The
  stop has a real chance of firing, not under one in five as a guess. The dry
  run is the test.
- RocksDB's peak in the first dry run was 378 MiB in the fill and 446 MiB in
  An100. It is not modelled; I expect about 600 MiB.

## Limits of this run

- Matched settings, not RocksDB at its best for this shape: no direct I/O, no
  larger block cache.
- Loads in key order give both engines a tidy tree. Only the L fills build
  one by random writes under the limit.
- A load in key order keeps its key list in memory, 16 bytes a record. No
  load is under the limit or scored, so no measured run holds that list.
- YCSB's zipfian keys keep most reads on few blocks. A uniform draw would be
  harder; it, D, E and F are not run.
- One database per engine per job: a write cell changes it for later rounds,
  the same way for both.
- One class of machine, 4 vCPUs, with virtual disks shared with other
  tenants.

## Decisions made while writing

- An out-of-memory kill of either engine makes its band missed, not void.
- The time limits are per job type. The estimate is 9 to 12 runner-hours
  for the 14 jobs, one at a time.
- The dry run may not change a record count: the 100 B sizes have no room
  above 4.5 times the limit.
- The 1000 B and YCSB extension of Dec 31 (in-memory, no fsync) was still
  running when this was written, and none of its figures had been read.
- Disk: the largest jobs (Y at 1000 B) hold 29 GiB of records for the two
  engines. The dry run's runner had 79 GiB free before its fills. 50 GiB at
  the start covers both databases and one more copy of the larger to compact
  into; 16 GiB before each run is that copy. Both engines get the same limit,
  data and read-back.

## Outcome

**Not run, memory limit. Closed by the memory stop on Jan 1, before any scored
job. No band, ratio or hypothesis was scored, and no third version follows.**

In the dry run (offload run 53070423932, rc 1, `dry-run/53070423932/`) this
engine's 100 B random fill was killed by the kernel at the 1.5 GiB limit, 303 s
in. Its own (anonymous) memory passed the 1,200 MiB stop at 225 s and was
1,502 MiB at its highest sample. RocksDB finished the same fill under the same
limit with a highest sample of 559.8 MiB. `score.py --dry` passed 73 checks and
failed four: the job's exit code, the fill's own result, the job's run count
and the memory stop. The first three come from the kill; the stop had
fired 78 s before it.

The highest 2 s sample of each part of the fills at the scored limit, split at
the row's own load and settle times. The killed fill wrote no row, so it has no
split:

| fill | engine | the load (what would be scored) | settling | after it |
|---|---|---|---|---|
| 1000 B, 8,400,000 records | this engine | 766.2 MiB | 729.9 MiB | 1,072.6 MiB |
| 1000 B, 8,400,000 records | RocksDB | 291.6 MiB | 222.2 MiB | 472.4 MiB |
| 100 B, 72,000,000 records | this engine | killed | | 1,502.2 MiB at the highest |
| 100 B, 72,000,000 records | RocksDB | 270.1 MiB | 257.0 MiB | 559.8 MiB |

**This engine's memory grew as it wrote, by far more than I expected.** In the
100 B fill it was 540 MiB at 30 s, 879 at 120 s and 1,356 at 294 s, then
1,501 two seconds later. That last step looks like the start of the read-back,
as in the 1000 B fill, but with no row that is a guess.

My estimate was wrong: 901 MiB for the 1000 B fill (1,073 measured, peak
resident 1,089) and 984 MiB for the 100 B one (killed at 1,502). The 97 MiB I
could not explain and took as fixed is not fixed, and the other case I gave, in
which it grows with the tables (950 and 1,160 MiB), is also too low. This run
does not show what grows: nothing here separates live memory from memory the
allocator keeps.

What this does and does not say:

- It is a limit of this engine: with this 256 MiB block cache and these
  memtables, a 1.5 GiB limit does not hold a 72,000,000-record random fill that
  RocksDB, at matched settings, completes.
- It is one fill per engine on one runner, in an unscored run.
- It does not say which engine is faster when the data does not fit in memory.
  The dry run's rates are in its rows and are not used.
- The first version, at 1 GiB, was stopped the same way, by an 869.6 MiB peak
  (`results/2026-12-31-ltm-fsync-h2h/`).

**Added Jan 2: superseded for the two random fills larger than memory,** FR100L and
FR1000L, by [a new study](../2027-01-01-ltm-tuned-h2h/prediction.md#outcome) with the
memory fix and a tuned RocksDB. It has its own prediction and rules, so nothing here
is scored by it. What this study asked about fsync, and about YCSB on data larger
than memory, still has no answer.
