# Prediction: a random fill larger than memory, against a tuned RocksDB

Written on Jan 1, 2027, before any rate of a tuned RocksDB, or of this engine
beside one, has been seen. The dry run has not been dispatched. Nothing above the
`## Outcome` line is edited after it is pushed; a correction goes in a dated
addendum directly above that line, before the first scored job. `plan.md` has the
setup and the source of every RocksDB setting.

## Claims

"Tuned" is the RocksDB candidate the dry run picks, "ours" the candidate it picks
for this engine. "Every job" is all 5 F100 jobs (100 B records), each with both
run orders, unless a claim names F1000 (1000 B records).

| | claim | probability |
|---|---|---|
| **P** | **ours loads faster than tuned in every job and both orders, beyond the noise** | **40%** |
| S1 | ours loads at least 1.50 times as fast as tuned in every job on an EPYC, both orders | 35% |
| S2 | the same in every job, whatever the CPU | 10% |
| S3 | ours is faster than tuned beyond the noise in every job when the wait for compaction counts too | 35% |
| S4 | ours loads at least 1.50 times as fast as the matched RocksDB in every job | 60% |
| S5 | ours loads faster than tuned beyond the noise in every F1000 job, both orders | 45% |
| M | this engine's own memory stays at or under 1,200 MiB in every scored run | 80% |

**The primary was changed before any data.** The first draft's primary was S2,
at 25%. The session that coordinates this repository's runs ruled on Jan 1 that
the primary is P, because it answers the more basic question: is this engine
faster at all. S1 and S2 stay as secondary claims.

**I lowered my own probabilities before any data,** from 55% (P), 65% (S1) and
25% (S2), for two reasons found while checking the setup:

- RocksDB's `db_bench` turns pipelined writes on and its wiki reports 20 to 30%
  more writes from them with concurrent writers. The draft had left them off.
- I had read S1 off the in-memory ratios (2.36x to 4.94x on EPYCs). On the EPYC
  9V74 this engine wrote 179k records/s in this fill under the limit, against
  468k to 482k in memory. RocksDB wrote 122k to 128k in memory there. The lead
  left, before any tuning, is about 1.4x.

## Rules for a figure

- **Rate:** records over the load's seconds. **Settled rate (S3):** records over
  the load's seconds plus the settle's.
- **Ratio of an order:** the mean of ours over the mean of tuned, in that order's
  two rounds. Rounds 1 and 4 run ours first, 2 and 3 tuned first.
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
so. If P misses, the README gives the lowest job's ratio and its CPU, whichever
engine it favours.

## The dry run picks the candidates

Written before it runs, and the same for both engines:

1. Each of the six candidates runs the F100 fill twice at full size, in one job
   on one runner: `t1 l1 t2 l2 t3 l4`, then the reverse.
2. A candidate's figure is the mean of its two load rates. **Each engine's
   highest goes to all the scored jobs, F1000 included.** An exact tie goes to
   the one named first above.
3. A candidate with a run killed at the memory limit is out. One of this engine's
   candidates is also out if its own memory passed 1,200 MiB. RocksDB's are not:
   a run that finishes under the limit counts.
4. `score.py --choose` applies this and writes `choice.json`. It is committed
   before the first scored job.

**Dry-run rates are never scored,** never pooled with scored ones and never
quoted as a result. The scored jobs run whatever they are. The choice is made on
one CPU model, and another might have picked others.

**The memory stop.** If `l1`, this engine's default, is out by rule 3, or every
RocksDB candidate is out, the study is closed there. There is no larger limit and
no second version. "Own memory" is the larger of the highest anonymous memory
sampled every 2 s and the process's peak resident memory.

If the dry run is void because a check or a script failed, it may be fixed and run
once more. An addendum then says what was wrong and whether rates had been seen.

## The scored jobs

One at a time, in this order: F100 1, F100 2, F1000 1, F100 3, F100 4, F100 5,
F1000 2. No job is rerun for its CPU or its figures.

- **Void:** a job with a failed check, a missing run, or a run that was not
  measured under the stated limit, sizes and settings. One void job may be
  replaced, one in all, after the others.
- **Killed at the limit:** a kill of this engine makes its job fail every claim.
  A kill of RocksDB leaves the job with no ratio, and a claim that needs it is
  *incomplete*.
- **The ceiling is 17 runner-hours,** the dry run included. A job is not
  dispatched if the hours used plus its time limit (3 h for F100, 2 h for F1000)
  pass it. A job left out this way makes its claims *incomplete*.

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
- A tuned RocksDB has run here only in small functional tests on a laptop, whose
  rates were not read.

## Why these odds

- **Xeon 6975P-C.** Without its stalls the matched RocksDB would have written
  about 258k records/s. Pipelined writes could add to that, and more compaction
  threads on 4 vCPUs could take from it. This engine's 293k to 301k is close
  enough to lose. More compaction threads may help it too; I have not measured it.
- **EPYC.** RocksDB was slow there in memory with no stalls at all, so compaction
  was not its limit. Pipelined writes change exactly the path that was.
- **All five jobs must pass,** in both orders, past a noise floor that has been
  as high as 28% in fills on hosted runners.

What could make this wrong either way: universal compaction rewrites each record
fewer times and may beat both level setups by a wide margin, or the runner's disk
may limit both engines and pull every ratio toward 1.

## Limits

- "Tuned" is the published advice, not an exhaustive search.
- One thread count, one memory limit, one kind of machine with a virtual disk,
  no fsync, no reads or scans.
- Each engine's memory is set by its own needs, not made equal. RocksDB gets the
  larger block cache.

## Outcome
