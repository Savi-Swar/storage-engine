# The fillrandom gap to RocksDB, split: outcome (Dec 14)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2, while this engine's CRC32 used the CPU's instructions. On Dec 16, building both for x86-64-v3 with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the cells measured, each inside its job's noise. RocksDB's figures here are from the slower build, so the ratios to RocksDB may flatter this engine. Not rerun; see the [audit](../../../docs/rocksdb-build-audit.md).

Read against `prediction.md`, pushed at 8555400 before any job was
dispatched. Data: `runner/<run id>/` (every run's row, `runs.tsv`,
`machine.txt` with `lscpu`, the job's log `offload-log.txt`, the bench's
test output `bench-tests.txt`, and `summary.json` from
`scripts/fillgap_table.py`); `scored.json` from `score.py` has the figures
the predictions are scored on.

## In one paragraph

The two jobs that ran landed on two CPU types and disagree about RocksDB. On the
Intel Xeon 6975P-C runner RocksDB writes random keys 1.40x as fast as this
engine, as on Dec 10. On the AMD EPYC 9V45 runner this engine is the
faster one, 1.48x. They agree about this engine: turning compaction off
changes its fillrandom rate by -2% and +3%, inside the noise, and random
keys alone cut it to 0.47 and 0.58 of its fillseq rate. So where there is
a gap it is the write path's and none of it is compaction's. On both
machines this engine's fillrandom rate is set by something in its write
path that random keys make slower; the likely place is the serial
memtable insert, which is inferred from wall and CPU time and was not
measured on its own. By the rule written beforehand the jobs disagree, so
no change is picked from this run.

## The jobs

| job | offload run | commit | CPU (4 CPUs: 2 cores, 2 threads each) | result |
| --- | --- | --- | --- | --- |
| A | 49309743564 | 8555400 | Intel Xeon Platinum 8573C | stopped at the bench's tests, no round ran |
| B | 49309774822 | 8555400 | AMD EPYC 9V45 | 36 of 36 runs verified |
| A2 | 49312449275 | c0c63c9 | Intel Xeon 6975P-C | 36 of 36 runs verified |

Job A failed a test I had just written: it asserted that this engine's
`stalls` counter is 0 under `--no-compaction`, and it read 4. That counter
also counts a writer waiting for a flush, which the flag leaves on. The
flag did its job in that run (10 flushes, 10 L0 files, no compaction).
c0c63c9 drops that one assertion and changes nothing else; job A2 is its
rerun. So B and A2 differ by one line of a test. After the runs, review
added a test of the flag's options, which moved this engine's options
into a function of their own (`lsm_options`); no run used that commit.

## Writes per second

Medians of 6 rounds, with the median of each run order's 3 rounds
(RocksDB first, this engine first). 4,000,000 records of 100 B, 8 client
threads, RocksDB's statistics off.

| job | cell | RocksDB | this engine |
| --- | --- | --- | --- |
| B, AMD | R fillrandom | 143.1k (142.1k, 147.0k) | 214.8k (207.2k, 218.5k) |
| B, AMD | N fillrandom, no compaction | 144.8k (146.8k, 141.4k) | 220.6k (211.3k, 221.8k) |
| B, AMD | S fillseq | 216.8k (216.3k, 216.9k) | 380.2k (379.6k, 382.0k) |
| A2, Intel | R fillrandom | 312.8k (312.5k, 313.1k) | 223.6k (223.9k, 223.3k) |
| A2, Intel | N fillrandom, no compaction | 328.9k (328.1k, 331.1k) | 219.2k (215.6k, 223.7k) |
| A2, Intel | S fillseq | 376.6k (375.3k, 376.7k) | 469.4k (467.0k, 474.2k) |

This engine's fillrandom rate is nearly the same on the two machines
(214.8k and 223.6k). RocksDB's is 2.2x apart (143.1k and 312.8k).

## The split

RocksDB's writes/s over this engine's, per round from that round's own
pair; median, with the range of the rounds.

| job | run order | T, as measured | W, compaction off | C = T / W | K, fillseq |
| --- | --- | --- | --- | --- | --- |
| B, AMD | RocksDB first | 0.686 (0.650 to 0.687) | 0.676 (0.644 to 0.716) | 1.014 (0.907 to 1.067) | 0.581 |
| B, AMD | this engine first | 0.663 (0.655 to 0.705) | 0.644 (0.611 to 0.669) | 1.084 (0.979 to 1.094) | 0.568 |
| B, AMD | all 6 | 0.674 | 0.656 | 1.041 | 0.575 |
| A2, Intel | RocksDB first | 1.396 (1.220 to 1.399) | 1.476 (1.473 to 1.562) | 0.896 (0.826 to 0.948) | 0.802 |
| A2, Intel | this engine first | 1.402 (1.377 to 1.482) | 1.480 (1.451 to 1.516) | 0.930 (0.925 to 1.022) | 0.794 |
| A2, Intel | all 6 | 1.398 | 1.478 | 0.928 | 0.798 |

- **On Intel the gap is all write path.** With compaction off the gap is
  wider (1.48) than with it on (1.40): compaction costs RocksDB 5% of its
  rate there and this engine nothing that shows. The write path's share,
  log W / log T, is 1.17 and 1.16 in the two run orders.
- **On AMD there is no gap to split.** This engine is ahead in every round
  of both orders, with compaction on or off.
- **The run orders agree** on every figure in both jobs; no median moves by
  more than the noise floor between them.
- **Noise floor** (widest spread of one cell, engine and run order): 9.7%
  on B, 15.5% on A2. A2's is its first measured run, RocksDB's R in round
  1 at 269.6k, right after the build; the other 5 are 312.2k to 324.4k.

## What both machines say about this engine

| | B, AMD | A2, Intel |
| --- | --- | --- |
| fillrandom rate with compaction off over with it on | 1.027 | 0.980 |
| fillrandom (compaction off) over fillseq | 0.580 | 0.467 |
| wall time per write, fillseq | 2.63 µs | 2.13 µs |
| wall time per write, fillrandom with compaction off | 4.53 µs | 4.56 µs |
| what random keys add per write | 1.90 µs | 2.43 µs |
| client CPU per write, fillseq to fillrandom | 6.41 to 9.79 µs | 5.12 to 8.70 µs |
| CPUs busy in fillrandom, of 4 | 2.44 | 2.26 |
| stall time, any run | 0 | 0 |
| write amplification in fillrandom (RocksDB's) | 5.46 (3.57) | 5.46 (3.54) |

Writes go through one writer lock, so wall time per write is the time one
record spends in the serial part. Random keys add about 2 µs to it on
both machines, with compaction off, no stall, and more than 1.5 CPUs
idle. The likely place is the memtable insert: a search of a skiplist
whose nodes, keys and values are separate allocations, done by the
group's leader for every record of its group. That is an inference. No
run here times the insert, and the client threads' CPU per write rises
more from fillseq to fillrandom with compaction off (3.6 and 4.0 µs) than
the wall time per write does (1.9 and 2.4 µs), so part of what random
keys cost is outside the serial part.

RocksDB pays 0.39 µs per write for random keys on Intel (2.66 to 3.04 µs)
and 2.29 µs on AMD (4.61 to 6.91 µs). It keeps 3.94 of the 4 CPUs busy
in fillrandom on Intel and 2.78 on AMD. Why its parallel insert stops paying on
the EPYC runner was not looked into.

The write-amplification gap (5.46 against 3.54) is real and is not what
limits the write rate: with no compaction at all this engine writes random
keys no faster.

## The predictions, scored for each job

| # | Prediction | A, Xeon 8573C | B, AMD | A2, Intel |
| --- | --- | --- | --- | --- |
| 1 | T 1.2 to 1.6 on the Xeon 6975P-C and above 1.0 in every round; 0.95 to 1.35 on the EPYC | not run | Missed: 0.674, below 1.0 in all 6 rounds | Held: 1.398, above 1.0 in all 6 |
| 2 | K 0.55 to 0.90 | not run | Held: 0.575 | Held: 0.798 |
| 3 | The gap is the write path's: C 0.85 to 1.15 and share 0.7 or more, in each order | not run | C held (1.014, 1.084); the gap missed: this engine is ahead, so the share (1.04, 1.07) splits a lead | Held: C 0.896 and 0.930, share 1.17 and 1.16 |
| 4 | N over R is 1.0 to 1.2 for each engine | not run | Held: this engine 1.027, RocksDB 1.012 | This engine missed low, 0.980; RocksDB held, 1.051 |
| 5 | N over S is 0.40 to 0.65 for this engine, 0.70 to 1.0 for RocksDB | not run | This engine held, 0.580; RocksDB missed, 0.668 | Held: 0.467 and 0.873 |
| 6 | CPUs busy in R: this engine under 2.5, RocksDB over 3.0 | not run | This engine held, 2.44; RocksDB missed, 2.78 | Held: 2.26 and 3.94 |
| 7 | Stall time 0 for this engine; RocksDB under 1% | not run | Held: 0 and 0 | Held: 0 and 0 |
| 8 | Noise floor under 20% | not run | Held: 9.7% | Held: 15.5% |
| 9 | The bench's tests pass and all 36 runs verify | Missed: its tests failed, 23 passed and 1 failed, and no round ran | Held | Held |

The verdicts in this table are checked by a test against `scored.json`,
which `score.py` computes from the prediction's ranges.

What I got wrong:

- I expected RocksDB to be at worst level with this engine on the EPYC,
  from one fillseq number on Dec 10. It is far behind there in all three
  cells. That is what missed on B: prediction 1, the gap half of 3, and
  RocksDB's sides of 5 and 6. RocksDB's sides of 4 and 7 held there.
- Prediction 9 missed on job A, one of the two jobs the prediction names:
  the test that failed there was mine and was wrong (above), and the job
  measured nothing.
- The predictions about this engine held on both measured jobs, except
  that "compaction off gains a little" was really "gains nothing".

## What the result decides

The rule was: pick the write path if W's median is 1.15 or more and the
share 0.6 or more, in both run orders of both jobs. A2 meets it in both
orders (W 1.476 and 1.480). B does not (W 0.676 and 0.644). The jobs
disagree, so by the rule **no change is picked from this run**.

The rule was written on the wrong quantity. W is a ratio to RocksDB, so
it carries RocksDB's sensitivity to the CPU, which is what differs between
the jobs. The figures about this engine alone do not differ: compaction
is not its limit (N over R 0.98 and 1.03), and random keys cost its
serial section about 2 µs a write (1.90 and 2.43 µs).

What would have to be measured next, in order:

1. **The memtable insert on its own**: nanoseconds per insert for keys in
   order and in random order at the fill's memtable size, on a runner. If
   random inserts cost about 2 µs each, the 2 µs above is the insert and
   nothing else. This is one small bench and one job.
2. **Then one change to the insert**, with its own prediction stated on
   this engine's own fillrandom rate on both CPU types, not on a ratio to
   RocksDB. Of the two candidates, this run favours making the serial
   insert cheaper (one allocation per node, key and value inline) over
   inserting in parallel: RocksDB inserts in parallel, and on the EPYC
   runner that bought it nothing (random keys add 2.29 µs to its write,
   more than to this engine's 1.90).

Neither is started.

## What this does not show

- Two machines, one job each. Which CPU a job gets is not chosen.
- 8 client threads on 2 cores with 2 threads each; one value size and one
  record count. The laptop is not run.
- N still flushes; with compaction off the disk and page cache are also
  quieter, so C holds everything that comes with compaction.
- That the 2 µs is the skiplist search and not, say, allocation: it is
  inferred from wall and CPU time per write, not profiled.
- Half of `--no-compaction` was never exercised. It also turns off the
  slowdown and the stop for a deep L0 (20 and 36 files), and the N runs
  ended with 16 L0 files in this engine and 9 in RocksDB, under both
  lines in either engine.
- "Stall time 0" is the engine's counter, which does not count the 1 ms
  slowdown sleep at 20 L0 files. No run reached 20.
- Why RocksDB is 2.2x slower on the EPYC runner.
