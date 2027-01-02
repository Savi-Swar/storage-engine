# Prediction: a random fill larger than memory, against a tuned RocksDB

Written on Jan 1, 2027, before any rate of a tuned RocksDB, or of this engine
beside one, has been seen. The dry run has not been dispatched. Nothing above the
`## Outcome` line is edited after it is pushed. The one exception: if the dry run
is void, a dated addendum directly above that line says so before the repeat, and
the hash of this text in `job.sh` changes with it.
`plan.md` has the setup and the source of every RocksDB setting.

## Claims

"Tuned" is the RocksDB candidate the dry run picks, "ours" the candidate it picks
for this engine. "Every job" is all 5 F100 jobs (100 B records), each with both
run orders, unless a claim names F1000 (1000 B records, one job).

| | claim | probability |
|---|---|---|
| **P** | **ours loads faster than tuned in every job and both orders, beyond the noise** | **35%** |
| S1 | ours loads at least 1.50 times as fast as tuned in every job on an EPYC, both orders | 30% |
| S2 | the same in every job, whatever the CPU | 10% |
| S3 | ours is faster than tuned beyond the noise in every job when the wait for compaction counts too | 35% |
| S4 | ours loads at least 1.50 times as fast as the matched RocksDB in every job | 60% |
| S5 | ours loads faster than tuned beyond the noise in the F1000 job, both orders | 50%, if it runs |
| M | this engine's own memory stays at or under 1,200 MiB in every scored run | 75% |

**The primary was changed before any data.** The first draft's primary was S2,
at 25%. The session that coordinates this repository's runs ruled on Jan 1 that
the primary is P, because it answers the more basic question: is this engine
faster at all. S1 and S2 stay as secondary claims.

**I lowered my own probabilities before any data,** from 55% (P), 65% (S1) and
25% (S2), for three reasons found while the setup was checked:

- RocksDB's `db_bench` turns pipelined writes on. Its wiki reports up to 20 to 30%
  more writes from them, in a test on tmpfs where compaction was not the limit.
  The draft had left them off.
- I had read S1 off the in-memory ratios (2.36x to 4.94x on EPYCs). On the EPYC
  9V74 this engine wrote 179k records/s in this fill under the limit, against
  468k to 482k in memory. RocksDB wrote 122k to 128k in memory there. The lead
  left, before any tuning, is about 1.4x.
- The review before the pin found that no RocksDB candidate removed the one stall
  its earlier run had, the slowdown at 20 L0 files. `t1n` now does, and `l1n` does
  the same for this engine.

## Rules for a figure

- **Rate:** records over the load's seconds. **Settled rate (S3):** records over
  the load's seconds plus the settle's.
- **Ratio of an order:** the mean of ours over the mean of tuned, in that order's
  two rounds. Rounds 1 and 5 run ours first, 2 and 4 tuned first. Round 3 is the
  matched run.
- **Noise floor of a job:** for each engine, the largest less the smallest of its
  four rates, over their median; the larger of the two engines' values.
- **Faster beyond the noise:** both orders' ratios are above 1 plus the floor.
- **S4:** the median of ours' four rates over the job's one matched run. One run
  has no noise floor, and the result says so.
- Ratios round down.
- Jobs are judged one by one and never pooled. Every job's ratios are published
  with its CPU model.

**A claim** is *held* if every job it names is measured and passes, *missed* if
any measured job fails it, and *incomplete* otherwise. S1 with no EPYC job is
*not tested*. If the F100 jobs draw fewer than 3 CPU models, or no Xeon, the
result says so beside P.

**What the README may say.** "Faster than a tuned RocksDB on a random fill 5
times larger than memory" only if P is held, with the range of the ratios. "1.5x
or more" only for what S1 or S2 held for. If S3 misses, the same sentence says
so. If P misses, the README gives the lowest of the ten order ratios with its
job's CPU, whichever engine it favours. Every verdict has its noise floor beside
it, and the RocksDB setup that was picked is named, stall limits included.

## The dry run picks the candidates

Written before it runs, and the same for both engines:

1. Each of the eight candidates runs the F100 fill twice at full size, in one job
   on one runner: `t1 l1 t2 l2 t3 l4 t1n l1n`, then the reverse.
2. A candidate's figure is the mean of its two load rates. **Each engine's
   highest goes to all the scored jobs, F1000 included.** An exact tie goes to
   the one named first above.
3. A candidate with a run killed at the memory limit, or still going after its
   time limit of 3,000 s, is out. One of this engine's
   candidates is also out if its own memory passed 1,200 MiB. RocksDB's are not:
   a run that finishes under the limit counts.
4. `score.py --choose` applies this and writes `choice.json`. It is committed
   with the dry run before the first scored job: `dispatch.py` refuses otherwise,
   and the scorer works the choice out again each time.

**Dry-run rates are never scored,** never pooled with scored ones and never
quoted as a result. The scored jobs run whatever they are. The choice is made on
one CPU model, and another might have picked others.

**The memory stop.** If `l1`, this engine's default, is out by rule 3, or every
RocksDB candidate is out, the study is closed there. There is no larger limit and
no second version. "Own memory" is the larger of the highest anonymous memory
sampled every 2 s and the process's peak resident memory.

If the dry run is void because a check or a script failed, it may be fixed and run
once more. An addendum then says what was wrong and whether rates had been seen.
The void one is moved to `dry-run-void/`, which holds nothing else, and its hours
count.

## The scored jobs

One at a time, in this order: F100 1, F100 2, F100 3, F100 4, F100 5, F1000 1.
No job is rerun for its CPU or its figures.

- **Void:** a job with a failed check, a missing run, or a run that was not
  measured under the stated limit, sizes and settings. The cgroup's memory must
  have reached 95% of the limit in every run, and the files on disk 4.5 times the
  limit. One void job may be replaced, one in all, after the others.
- **Killed:** a run stopped by the memory limit, or by its time limit of 3,000 s.
  A kill of this engine makes its job fail every claim. A kill of RocksDB leaves
  the job with no ratio, and a claim that needs it is *incomplete*.
- **The ceiling is 17 runner-hours,** the dry run included. A job is not
  dispatched if the hours used plus its time limit (3 h for F100, 2 h for F1000)
  pass it. A later, shorter job may still fit and go out. A job left out this way
  makes its claims *incomplete*. F1000 is last, so it is the one most likely left
  out: about 1 chance in 4. **The ceiling can leave P incomplete too:** after a dry
  run of 4.4 h and four F100 jobs of 2.4 h, the fifth no longer fits.

## Rates already seen

All ratios are this engine's over RocksDB's, with RocksDB in the matched setup.

- **The closed study, one unscored pair each:** 1000 B fill 3.27x (5,600,000
  records, 1 GiB, EPYC 9V74) and 1.80x (8,400,000 records, 1.5 GiB, Xeon 6975P-C).
  RocksDB wrote this study's 100 B fill at 158k records/s on that Xeon, stalled for
  175 s of 454. This engine was killed in it.
- **This engine with the fix, this study's 100 B fill, 1 compaction thread, in
  another program:** 239 to 245 s on a Xeon 6975P-C (293k to 301k records/s), 402
  and 407 s on an EPYC 9V74 (176k to 179k).
- **In memory, 8,000,000 records of 100 B:** 1.74x to 1.97x on two Xeon models,
  2.36x to 4.94x on three EPYC models.
- **In memory, 1000 B:** 0.81x to 0.96x on two Xeon models, 1.13x to 2.93x on two
  EPYC models.
- **RocksDB in the matched setup, the same 72,000,000 records loaded in key
  order:** 185 s (390k records/s), under this limit on a Xeon 6975P-C.
- A tuned RocksDB has run here only in small functional tests on a laptop, whose
  rates were not read.

## Why these odds

- **Xeon 6975P-C.** Without its stalls the matched RocksDB would have written
  about 258k records/s, and `t1n` has no such stalls. Pipelined writes could add
  to that, and more compaction threads on 4 vCPUs could take from it. This
  engine's 293k to 301k is close enough to lose. More compaction threads or no
  stall limits may help it too; I have not measured either.
- **EPYC.** RocksDB was slow there in memory with no stalls at all, so compaction
  was not its limit. Pipelined writes change exactly the path that was.
- **All five jobs must pass,** in both orders, past a noise floor that has been
  as high as 28% in fills on hosted runners.
- **S3:** with the wait for compaction in, lifted limits gain nothing. RocksDB
  has more threads for that wait, and universal compaction has less to do.
- **S4:** the matched RocksDB has none of the tuning and stalled for 39% of its
  one seen load. On the Xeon the seen rates give 1.85x to 1.90x; on the EPYC 9V74
  about 1.4x if RocksDB kept its in-memory rate, and it will not.
- **S5:** the matched setup lost both 1000 B pairs under a limit, but in memory
  the Xeons were level or behind. One job is one draw of the CPU.
- **M:** 805 MiB was the peak with 1 compaction thread. More threads, or more L0
  files open at once, add to it by an amount I have not measured.

What could make this wrong either way: universal compaction rewrites each record
fewer times and may beat both level setups by a wide margin, or the runner's disk
may limit both engines and pull every ratio toward 1.

## Limits

- "Tuned" is the published advice, not an exhaustive search. Only `t1` has a
  version with its stall limits lifted; `t2` and `t3` keep RocksDB's defaults.
- With the limits lifted, a load can end with more compaction still to do. P
  counts the load alone; S3 counts both.
- The slowdowns are not alike. At 20 L0 files this engine makes each write wait
  1 ms, and RocksDB holds writers to a byte rate. The result lists the time each
  run's writers were held up.
- Both engines build Bloom filters, which cost CPU and serve no read here.
- One thread count, one memory limit, one kind of machine with a virtual disk,
  no fsync, no reads or scans.
- Each engine's memory is set by its own needs, not made equal. RocksDB gets the
  larger block cache.

## Outcome

Scored Jan 2, 2027. **P held: this engine loaded faster than the tuned RocksDB in
all 5 F100 jobs, in both orders, beyond the noise: 1.98x to 3.47x, floors 3.1% to
11.3%. S3 missed: with the wait for compaction counted too, the lead is 1.03x to
2.33x, and in 2 of the 5 jobs it is inside the noise (floors 20.2% and 32.2%).**
So part of the load's lead is compaction put off until after it.

| claim | probability | result |
|---|---|---|
| **P** | **35%** | **held** |
| S1, 1.50x on every EPYC | 30% | held, 1.98x is the lowest |
| S2, 1.50x on every CPU | 10% | held, 1.98x is the lowest |
| S3, with the wait for compaction | 35% | **missed** in jobs 2 and 4 |
| S4, over the matched RocksDB | 60% | held, 3.75x to 7.24x; one matched run a job, so no noise floor |
| S5, 1000 B records | 50% | held, 1.99x and 2.00x in one job, floor 14.3% |
| M, own memory | 75% | held, 984 MiB at most |

| job | CPU | load, ours first / tuned first | floor | settled | floor | over matched | own memory |
|---|---|---|---|---|---|---|---|
| F100 1 | Intel(R) Xeon(R) 6975P-C | 2.01x / 2.04x | 3.1% | 1.06x / 1.07x | 2.7% | 3.75x | 907 MiB |
| F100 2 | INTEL(R) XEON(R) PLATINUM 8573C | 2.32x / 2.34x | 3.6% | 1.10x / 1.22x | 20.2% | 7.24x | 984 MiB |
| F100 3 | AMD EPYC 7763 64-Core Processor | 3.47x / 3.43x | 3.8% | 2.33x / 2.32x | 2.4% | 4.13x | 863 MiB |
| F100 4 | AMD EPYC 9V45 96-Core Processor | 2.03x / 1.98x | 11.3% | 1.03x / 1.04x | 32.2% | 6.20x | 924 MiB |
| F100 5 | AMD EPYC 9V74 80-Core Processor | 2.90x / 2.78x | 6.5% | 1.66x / 1.51x | 16.8% | 6.87x | 929 MiB |
| F1000 1 | INTEL(R) XEON(R) PLATINUM 8573C | 2.00x / 1.99x | 14.3% | 1.09x / 1.22x | 14.1% |  | 770 MiB |

Ratios are this engine's rate over RocksDB's, rounded down; floors are rounded up.
Every F100 job drew another CPU model, two Xeons and three EPYCs. F1000 drew the
same model as F100 2.

### What ran

- **The dry run** (offload run 53231063276, an EPYC 9V74) ran four candidates of
  each engine and, by one rule, picked `l1n` for this engine and `t3` for RocksDB. `l1n` is 1 compaction thread with the L0 slowdown
  and stop triggers lifted. **It is not this engine's default,** which is `l1`.
  `t3` is universal compaction, with RocksDB's default stall limits. `l4` was
  killed at the memory limit in both of its runs and is out. `l1` peaked at 819 MiB,
  so the memory stop did not fire.
- **All six scored jobs ran once,** in the stated order, from 04:37 to 11:29 UTC.
  None was void, killed or replaced. With the dry run they took 565 of the 1,020
  minutes.

### What the figures do not say

- **S3 missed on this engine's own spread.** Its settled rate varied by 20.2% and
  32.2% over the four runs of jobs 2 and 4; RocksDB's varied by 0.7% and 12.5%. All ten
  settled ratios are above 1, but in those two jobs the lead cannot be told from
  noise. F1000's settled ratios, 1.09x and 1.22x, are not both beyond its 14.1%
  floor either.
- **This engine had work left when the load ended.** In F100 it then compacted for
  78 to 215 s, and `t3` for at most 6 s: 27% to 52% of all the bytes it wrote, its
  WAL included, came after the load. The number of L0 files and the disk in use when
  the load ended were not recorded; both are read after the settle, when its files
  took 1.11x the size of the data and RocksDB's 1.03x. Nothing was read during the
  load either, so what a read costs on an unmerged tree is not measured here.
- **It also wrote more.** In F100 its writes to the device, load and settle
  together, were 1.12x to 1.92x RocksDB's by job (medians of four runs). In F1000
  they were 0.94x.
- **Lifted limits on `t3` were not tried.** In F100, by RocksDB's own stall
  counters, its limits held writers up for at most 3.4 s of a load, so lifting them
  had little to give. In F1000
  they held writers up for 47 to 76 s of loads of 163 to 186 s. A `t3` with its
  limits lifted could be faster there, and S5 does not answer that.
- **The candidates were picked on one CPU model and on the F100 fill.** Another CPU,
  or the F1000 fill, might have picked others.
- **S4 is partly the matched setup's stalls.** By RocksDB's own counters it stalled
  for 175.8 to 672.9 s in four of the five jobs: 38%, 60%, 0%, 53% and 42% of its load
  in jobs 1 to 5. With that time taken out the ratios would be 2.34x, 2.91x, 4.13x,
  2.93x and 4.03x. That is arithmetic on the one run a job, not a measurement.

### How the odds did

P, S1 and S2 had 35%, 30% and 10%. I had expected a close race on the Xeons, from
rates of this engine with its stall limits in place. Nothing in this study shows
why RocksDB's universal compaction loads at the rate it does here.

### A correction to the text above

"The ceiling is 17 runner-hours" says that after a dry run of 4.4 h and four F100
jobs of 2.4 h the fifth no longer fits. At exactly those times it does: the sum is
1,020 minutes, which the rule allows. It should say "over 4.4 h". No rule, number or
verdict changes, and the case did not come up.

### Files

`scored.json` and `scored.md` are written by `score.py`, `choice.json` by
`score.py --choose`. `dispatched.txt` lists the jobs, and `dry-run/` and `runner/`
hold every row and log.
