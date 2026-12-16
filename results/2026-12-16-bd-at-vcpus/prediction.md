# YCSB B and D at threads = vCPUs against RocksDB (prediction, measurement only)

Written and pushed before any runner job of this run, on Dec 16, after
`../2026-12-16-c-at-vcpus/outcome.md`. Nothing here changes the engine:
main's code, 16 block-cache shards.

## The question

At 4 client threads, YCSB C's read-tail gap against RocksDB was gone on
the Xeon 6975P-C and the Xeon Platinum 8573C. At 8 threads it was 15.59x
to 17.06x. Is the same true of B (95% reads, 5% updates) and D (95%
reads of recent keys, 5% inserts)? At 8 threads in the long run
(`../2026-12-16-rocksdb-reads-hwcrc-long/`), this engine's read p99 was:

- B: 8.01x and 8.12x RocksDB's on the 6975P-C, 1.32x to 1.40x on the 8573C;
- D: no different beyond the noise on two AMD EPYC models (1.01x to 1.11x).

D did not run on either Xeon in the long run. In the earlier run with
1-second phases, D's read p99 on the 6975P-C was 2.42x to 2.74x.

## What runs

`job.sh` with `W=B` or `W=D`: the C job's design, workload B or D. Both
engines in every job, built and checked as before (hardware CRC32C for
RocksDB, statistics off). 1,000,000 records of 1000 B, 40,000,000
operations per run phase, an empty L0 at the start of each run phase.
Two cells on the same runner: 4 client threads (the runner's vCPUs; the
job stops on any runner without exactly 4) and 8. 6 rounds; odd rounds
run RocksDB first. Rounds 1, 2, 5 and 6 run the 4-thread cell first,
rounds 3 and 4 the 8-thread cell. Scored with
`scripts/h2h_reads_table.py` as before: per-cell floors, and a verdict
needs both orders beyond the floor.

**Coverage.** The CPU model is not chosen. First dispatch: one B job and
one D job. Then more, at most 2 in flight from this run and 8 jobs in
all, until each workload has one Xeon 6975P-C job and one job on another
model, or the 8 jobs are used up. Every finished job is reported. A job
with a failed run is reported, not scored.

## The rule (C's, fixed again)

On a runner, the read-p99 gap of a cell is its paired ratio minus 1, in
each order. For workload W, the gap **mostly vanishes** if, in both
orders, W4's gap is under a quarter of W8's. It **remains** if W4's gap
is a quarter of W8's or more in either order. The rule is decided only
where W8's read-p99 verdict is "this engine's read p99 higher"; a runner
without it is reported, not used.

## Predictions

| #  | prediction | on |
| -- | ---------- | -- |
| R1 | B8 repeats the long run: read p99 higher, above 4x in both orders | each 6975P-C B job |
| R2 | B's gap mostly vanishes | each 6975P-C B job, and each other B job where the rule applies |
| R3 | B4's read p99 ratio is under 1.5x in both orders | every B job |
| R4 | B4's ops/s verdict is "this engine faster" or "no difference beyond the noise", not "RocksDB faster" | every B job |
| R5 | D4's read p99 verdict is "no difference beyond the noise" | every D job |
| R6 | D4's ops/s verdict is not "RocksDB faster" | every D job |
| R7 | Every run passes | every job |

No prediction for D8 on a Xeon: the only Xeon figure is from 1-second
phases. If D8 shows a gap, the rule decides it as for B.

Why: C's 4-thread tail matched RocksDB's within 5% on both Xeons, and
this engine's read path is the same in B and D. The writes in B and D
(5%) add memtable inserts and flushes, which C did not have, so R3 and
R5 are less certain than C's Q3 was. R4 and R6 rest on B and D being
faster than RocksDB at 8 threads in the long run; at 4 threads C's
ops/s ratio moved by up to 0.06 between thread counts.

## What follows

If R2 holds and R5 holds: the README's read-tail sentence covers B and D
at 4 threads too, and the read-tail work stays closed as an
oversubscription effect. If a gap remains at 4 threads on B or D, this
run says so, and the next step goes to control: a read-tail candidate
judged at threads = vCPUs, as control set out for C.

## Limits known now

- **The models are GitHub's choice.** A missing model is reported as
  missing.
- **E is not run.** E at 4 and 8 threads against RocksDB would need its
  own scan figures in the table script.
