# YCSB A, E and F at threads = vCPUs against RocksDB (prediction, measurement only)

> **DRAFT, not pushed.** Savi owns the final text. Once it is pushed it is
> frozen: a correction goes in a dated addendum or in the outcome.

To be pushed before any measurement job of this run, on Dec 17, after
`../2026-12-16-bd-at-vcpus/outcome.md`. Nothing here changes the engine:
main's code, 16 block-cache shards.

One runner job ran before this text: a calibration (offload run
49955781799, main `ae63550`, AMD EPYC 9V74) that sized the operation
counts. It ran each cell once per engine. Its figures are in
`calibration.tsv` and are quoted below wherever they inform a prediction,
because they are a first look at the result on one CPU.

## The question

The roadmap's number is "within 1.5x of RocksDB on every YCSB workload".
B, C and D were measured at 4 client threads on 4 vCPUs on Dec 16
(`../2026-12-16-c-at-vcpus/`, `../2026-12-16-bd-at-vcpus/`). The lowest
ops/s ratio there, this engine / RocksDB, was 0.88x (B4 on the Xeon
6975P-C), which is RocksDB at 1.13 times this engine's rate. A, E and F
have no such measurement:

- A ran against RocksDB with hardware CRC32C only at 8 threads and with
  1,000,000 operations (run phases of 2 to 4 s): 1.216x to 1.429x
  (`../fillbench/2026-12-16-rocksdb-h2h-hwcrc/outcome.md`).
- E and F ran against RocksDB on runners only at 8 threads and with
  RocksDB's software CRC32C (`../../docs/rocksdb-build-audit.md`).

So: at 4 client threads, is RocksDB's ops/s at most 1.5 times this
engine's on A, E and F, on every CPU model the jobs land on?

## What runs

`job.sh` with `W=A`, `W=E` or `W=F`: the B and D job's design, with these
workloads. Both engines in every job, built and checked as before
(hardware CRC32C for RocksDB, statistics off). 1,000,000 records of 1000
B, loaded fresh for every run, and an empty L0 at the start of each run
phase. Two cells on the same runner: 4 client threads (the runner's
vCPUs; the job stops on any runner without exactly 4) and 8. 6 rounds;
odd rounds run RocksDB first. Rounds 1, 2, 5 and 6 run the 4-thread cell
first, rounds 3 and 4 the 8-thread cell.

Operations per run phase: A 17,000,000, F 17,000,000, E 4,000,000. A is
50% reads and 50% updates. F is 50% reads and 50% read-modify-writes. E
is 95% scans of 1 to 100 records and 5% inserts. The counts come from the
calibration's 4-thread rates and aim at run phases of 30 to 60 s
(`job.sh`'s header has the arithmetic and the disk bound).

`scripts/h2h_aef_table.py` gives, per cell and run order:

- each engine's median, minimum, maximum and spread;
- the paired per-round ratio, this engine / RocksDB, and its median;
- a noise floor per figure: the widest spread of one engine within one
  order of that cell.

The figures:

| workload | figures                                                                                                 |
| -------- | ------------------------------------------------------------------------------------------------------- |
| A        | ops/s, read p99, update p99                                                                             |
| E        | ops/s, scan p99, insert p99                                                                             |
| F        | ops/s, read p99, read-modify-write p99 (the read and the write that follows it, timed as one operation) |

**Coverage.** The CPU model is not chosen. First dispatch: one A job, one
E job and one F job. Then more, at most 3 in flight from this run and 12
jobs in all, until each workload has one Xeon 6975P-C job and one job on
another model, or the 12 jobs are used up. Every finished job is
reported. A job with a failed run is reported, not scored.

## The rules (fixed now)

**Within 1.5x.** In a job, a cell is within 1.5x of RocksDB if RocksDB's
ops/s is at most 1.5 times this engine's in both run orders: the median
paired ratio, this engine / RocksDB, is at least 1/1.5 (0.667) in each
order. This is `within_1_5x.holds` in the job's `summary.json`. It is a
bound on the ratio and does not use the noise floor. The roadmap's number
is judged on the 4-thread cells. It is met for a workload if the bound
holds in every scored job of that workload, whatever the CPU model. The
8-thread cells are reported with the same bound and decide nothing.

**Verdicts.** As before: a verdict of "faster", "higher" or "lower" needs
both orders beyond 1 ± the cell's floor for that figure. Anything else is
"no difference beyond the noise".

**Run phases under 30 s.** Every run phase's length is in its row, and
`summary.json` counts those under 30 s per cell. Each one is listed in
the outcome with its cell, engine and length. A cell whose shortest run
phase is 20 s or more is scored as usual. A cell with a run phase under
20 s is reported and not scored. (The earlier runs' short phases lasted
27.72 to 29.97 s and were scored.)

## Predictions

| #   | prediction                                                                             | scored on                                    |
| --- | -------------------------------------------------------------------------------------- | -------------------------------------------- |
| T1  | A4 is within 1.5x of RocksDB                                                           | every A job                                  |
| T2  | E4 is within 1.5x of RocksDB                                                           | every E job                                  |
| T3  | F4 is within 1.5x of RocksDB                                                           | every F job                                  |
| T4  | A4's ops/s verdict is not "RocksDB faster"                                             | each A job on an AMD EPYC model              |
| T5  | A4's read p99 ratio is under 1.5x in both orders                                       | every A job                                  |
| T6  | A4's update p99 verdict is not "this engine's update p99 higher"                       | every A job                                  |
| T7  | E4's ops/s verdict is not "RocksDB faster"                                             | each E job off the Xeon 6975P-C              |
| T8  | E4's scan p99 verdict is not "this engine's scan p99 higher"                           | each E job off the Xeon 6975P-C              |
| T9  | E4's insert p99 verdict is not "this engine's insert p99 higher"                       | each E job off the Xeon 6975P-C              |
| T10 | F4's ops/s verdict is not "this engine faster"                                         | each F job on a Xeon 6975P-C or an EPYC 9V74 |
| T11 | F4's read p99 ratio is under 1.5x in both orders                                       | every F job                                  |
| T12 | F4's read-modify-write p99 verdict is not "this engine's read-modify-write p99 higher" | each F job off the Xeon 6975P-C              |
| T13 | Every run passes                                                                       | every job                                    |
| T14 | No run phase of a 4-thread cell is under 30 s                                          | every job                                    |

No prediction, because committed data gives no basis:

- **A4's ops/s verdict on a Xeon.** On the 6975P-C at 8 threads it was
  1.293x and 1.216x, no difference beyond a 28.3% floor, and 1.254x to
  1.429x on two other Xeons
  (`../fillbench/2026-12-16-rocksdb-h2h-hwcrc/outcome.md`). On the
  6975P-C, B and D went from "this engine faster" at 8 threads to
  "RocksDB faster" at 4 (`../2026-12-16-bd-at-vcpus/scored.json`).
  Nothing says how far A moves.
- **E4's verdicts on the Xeon 6975P-C.** RocksDB's E has not run on that
  CPU in any committed run.
- **F4's ops/s verdict on other models** than the Xeon 6975P-C and the
  EPYC 9V74. At 8 threads with software CRC32C, F was 1.38x on a Xeon
  Platinum 8573C and 1.88x on an EPYC 7763 (`../2026-12-11-std-mutex/`).
  Nothing says what 4 threads do to that.
- **F4's read-modify-write p99 on the Xeon 6975P-C.** The only figure is
  from 8 threads with software CRC32C: 1.41x RocksDB's (217.0 against
  154.1 us, `../compaction/2026-12-10-offtree/runner/ycsb.jsonl`).
- **Every 8-thread cell.** They are reported as they come.

### Where each expectation comes from

Ratios are this engine / RocksDB. "Calibration" is `calibration.tsv`:
single runs at 4 threads on an EPYC 9V74. Every other figure is from 8
threads, unless it says 4.

- **T1.** Calibration: 1.03x (293,089 against 285,391 ops/s). With
  hardware CRC32C: 1.216x to 1.429x on three Xeon models
  (`../fillbench/2026-12-16-rocksdb-h2h-hwcrc/outcome.md`). At 4 threads
  B and D fell to 0.88x to 0.93x on the Xeon 6975P-C
  (`../2026-12-16-bd-at-vcpus/scored.json`), still far from 0.667.
- **T2 and T7.** Calibration: 1.36x (96,445 against 71,150 ops/s). With
  software CRC32C: 1.22x on an EPYC 7763 and 1.43x on a Xeon Platinum
  8573C (`../2026-12-11-std-mutex/runner-notail` and `runner-tail`,
  `base.jsonl` against `rocks.jsonl`). On the laptop: 1.07x, no
  difference beyond the noise
  (`../2026-12-10-laptop-statsoff/outcome.md`).
- **T3.** Calibration: 0.92x (291,296 against 315,255 ops/s). With
  software CRC32C on the Xeon 6975P-C: 1.07x
  (`../fillbench/2026-12-10-rocksdb-statsoff/outcome.md`) and 1.11x
  (`../compaction/2026-12-10-offtree/runner/ycsb.jsonl`). **The least
  certain of T1 to T3**: see below.
- **T4.** Calibration: 1.03x. With software CRC32C at 10,000,000
  operations: 1.70x on an EPYC 9V74
  (`../compaction/2026-12-10-runner-vs-code/runner/head.jsonl`) and 1.90x
  on an EPYC 7763
  (`../compaction/2026-12-10-linux-statsoff/runner/ycsb-10m.jsonl`).
- **T5.** Calibration: 0.93x (17.0 against 18.2 us). With hardware
  CRC32C: 1.325x and 1.436x on the Xeon 6975P-C, 0.898x to 1.035x on the
  other two Xeons (the results table of
  `../fillbench/2026-12-16-rocksdb-h2h-hwcrc/outcome.md`). At 4 threads
  B's read p99 was 1.34x and D's 1.25x on the 6975P-C
  (`../2026-12-16-bd-at-vcpus/outcome.md`).
- **T6.** Calibration: 0.53x (50.6 against 95.9 us). With hardware
  CRC32C the per-round ratios are 0.62 to 0.71 on the Xeon Platinum
  8573C and 8370C and 0.78 to 1.07 on the Xeon 6975P-C. Those come from
  the rows under `../fillbench/2026-12-16-rocksdb-h2h-hwcrc/runner/`;
  that run's tables do not give update p99.
- **T8.** Calibration: 0.81x (120.6 against 149.2 us). With software
  CRC32C: 0.27x on both CPUs of `../2026-12-11-std-mutex/` (841.5
  against 3,075.1 us; 639.0 against 2,358.3 us).
- **T9.** Calibration: 0.72x (19.8 against 27.6 us). With software
  CRC32C: 0.07x and 0.06x (same files as T8).
- **T10.** Calibration: 0.92x on the EPYC 9V74, where 8 threads gave
  1.84x in the same calibration and 1.74x with software CRC32C
  (`../compaction/2026-12-10-runner-vs-code/runner/head.jsonl`). On the
  Xeon 6975P-C the 8-thread ratio was already only 1.07x to 1.11x (as
  T3), and B and D lost ground there between 8 threads and 4.
- **T11.** Calibration: 0.98x (16.4 against 16.8 us). With software
  CRC32C the Xeon 6975P-C gave 2.50x (32.3 against 12.9 us,
  `../fillbench/2026-12-10-rocksdb-statsoff/outcome.md`). At 4 threads
  B's and D's read p99 on that CPU were 1.34x and 1.25x, where B's was
  7.40x to 8.11x at 8 (`../2026-12-16-bd-at-vcpus/outcome.md`).
- **T12.** Calibration: 0.59x (65.7 against 111.6 us). With software
  CRC32C: 0.56x on an EPYC 9V74
  (`../compaction/2026-12-10-runner-vs-code/runner/head.jsonl`), 0.58x
  and 0.76x on an EPYC 7763
  (`../compaction/2026-12-10-linux-statsoff/runner/ycsb-10m.jsonl`,
  `../2026-12-11-std-mutex/runner-notail`), 0.64x on a Xeon Platinum
  8573C (`../2026-12-11-std-mutex/runner-tail`).
- **T13.** 96 of 96 runs passed in the B and D jobs, and 12 of 12 in the
  calibration.
- **T14.** `job.sh`'s header: the calibration's 4-thread rates give 41.5
  to 59.6 s, and a run phase stays at 30 s or more up to 566,666 ops/s
  on A and F and 133,333 ops/s on E.

Why T3 is the least certain. In the calibration F4 was 0.92x on the EPYC
9V74, where F8 was 1.84x. On that CPU RocksDB gains far more than this
engine from running 4 threads instead of 8: 315,255 against 160,509
ops/s, where this engine ran 291,296 against 295,832. On the Xeon
6975P-C this engine's 8-thread lead on F was only 1.07x to 1.11x, and
that was against RocksDB's software CRC32C. The Dec 16 rebuild raised
RocksDB's rate by 1.4% to 19.1% (`../../docs/rocksdb-build-audit.md`),
so F8 there may be nearer 0.9x to 1.1x today.

- If F loses as much there between 8 threads and 4 as B and D did (a
  factor of about 0.8), F4 lands between 0.72x and 0.88x, and T3 holds.
- If it loses as much as F did in the calibration (a factor of 0.5), F4
  lands near 0.5x, and T3 fails.

I predict it holds. The calibration's factor comes from RocksDB running
slowly at 8 threads on the EPYC. The Xeon 6975P-C did not show that on
A: RocksDB ran 355.4k ops/s at 8 threads there, against 171,154 on the
EPYC 9V74 in the calibration.

T1 has the same exposure with more room: A8 on the 6975P-C was 1.216x
and 1.293x.

## What follows

If T1 to T3 hold on every scored job: with B, C and D of Dec 16, RocksDB
is within 1.5 times this engine's rate on every YCSB workload at threads
= vCPUs, on the CPU models those runs landed on. The README says so with
the models, the thread count and the lowest ratio.

If the bound fails in any scored job: the roadmap's number is not met,
and the README says on which workload and CPU and by how much. The next
step then goes to control. This run builds no candidate.

Either way the verdicts for ops/s and each latency figure are reported
for both thread counts, losses on the same lines as wins.

## Limits known now

- **The models are GitHub's choice.** A missing model is reported as
  missing.
- **The calibration is a look at the result.** It was one unpaired run
  per cell on one CPU, with a `du` sampler running beside it. Its build
  used the same `RUSTFLAGS`, but RocksDB's LOG was not checked for
  hardware CRC32C there. It is not scored and not part of the result.
- **The bound is on ops/s only.** The latency figures get verdicts and no
  bound.
- **Run phases differ by workload and engine.** One count per workload
  cannot give both engines the same run-phase length. On a slower CPU the
  4-thread run phases will exceed 60 s.
- **RocksDB's options are the harness's**, as in every earlier
  comparison (`src/bin/ycsb.rs`): 64 MiB write buffer, 256 MiB block
  cache, no compression, 2 background jobs. This engine runs 1 compaction
  thread.
