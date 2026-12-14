# The fillrandom gap to RocksDB, split into the write path and compaction (prediction, Dec 14, before the run)

## What is known

On a runner with RocksDB's statistics off (Dec 10, run 48542473646, Intel
Xeon 6975P-C, 4 CPUs, `../2026-12-10-rocksdb-statsoff/`), RocksDB wrote
random keys 1.41x as fast as this engine (319.6k against 226.5k writes/s,
4M records of 100 B, 8 client threads), while this engine wrote keys in
order 1.26x as fast as RocksDB. This engine's write amplification in
fillrandom was 5.46 against 3.54. Its stall counters were 0 in that run.

That run does not say where the fillrandom gap is. Two candidates:

- **The write path.** This engine's memtable is a skiplist with one
  writer: the group's leader inserts every record of the group while it
  holds the writer lock. Each node is three allocations (node, key, value),
  so a search for a random key misses the cache at most steps. RocksDB
  inserts from every client thread in parallel. With keys in order the
  insert is cheap, which would explain why fillseq does not show it.
- **Compaction.** This engine writes 1.54x the bytes, on 4 CPUs shared with
  8 client threads.

## What runs

`job.sh` in this directory, on a free GitHub runner through `offload`, twice
(two jobs, so two machines; each is scored on its own). The commit is this
one: the prediction is pushed before either job is dispatched.

Three cells, both engines, 4,000,000 records of 100 B from 8 client
threads, RocksDB with `--rocksdb-stats off`:

| cell | workload |
| --- | --- |
| R | `fillrandom` |
| N | `fillrandom --no-compaction`: no compaction and no L0 slowdown or stop in either engine; memtables are still flushed |
| S | `fillseq` |

6 rounds. In each round every cell runs on both engines back to back;
RocksDB goes first in rounds 1, 3 and 5 and this engine in rounds 2, 4
and 6. So each run order has 3 rounds, and the two engines of a pair are
about a minute apart. The job records `lscpu`, keeps every run's row, log
and exit code, and runs the bench's tests (RocksDB's included) before the
first round.

New in the bench for this (`src/bin/ycsb.rs`): `--no-compaction`; the CPU
time of the load split between the client threads and the engine's
background threads (`load.cpu`, Linux); RocksDB's own stall and compaction
tables in the row, which it keeps with statistics off.

## How the gap is split

Per round, from that round's own pair (RocksDB's writes/s over this
engine's):

- **T** in R: the gap as measured.
- **W** in N: the gap with compaction off. This is the write path's part.
- **C** = T / W: the rest, what compaction costs this engine beyond what
  it costs RocksDB.
- **K** in S: the same write path with keys in order.

log T = log W + log C, and the write path's share is log W / log T on the
medians. `scripts/fillgap_table.py` computes all of it, over the 6 rounds
and for each run order alone. The noise floor is the widest spread
((max - min) / median of writes/s) among the 3 runs of one cell, engine
and run order.

## Predictions

Each is for each job on its own.

| # | Prediction | Confidence |
| --- | --- | --- |
| 1 | T's median is 1.2 to 1.6 on an Intel Xeon 6975P-C, and above 1.0 in every round. On an AMD EPYC 9V45, where RocksDB's fillseq was slower on Dec 10, 0.95 to 1.35. | 70% |
| 2 | K's median is 0.55 to 0.90: this engine is faster with keys in order. | 80% |
| 3 | The gap is the write path's: C's median is 0.85 to 1.15 and the write path's share is 0.7 or more, in each run order. | 60% |
| 4 | Turning compaction off gains each engine little: N over R writes/s (medians) is 1.0 to 1.2 for this engine and 1.0 to 1.2 for RocksDB. | 65% |
| 5 | Key order alone costs this engine about half its rate and RocksDB little: N over S (medians) is 0.40 to 0.65 for this engine and 0.70 to 1.0 for RocksDB. | 65% |
| 6 | In R this engine leaves CPUs idle and RocksDB does not: process CPU seconds over load seconds is under 2.5 for this engine and over 3.0 for RocksDB. | 60% |
| 7 | This engine's stall time is 0 in every R and N run. RocksDB's cumulative stall is under 1% of its load time in every run. | 75% |
| 8 | The noise floor is under 20%. | 70% |
| 9 | The bench's tests pass on the runner, the RocksDB `--no-compaction` test included, and all 36 runs of each job verify their 4,000,000 rows. | 85% |

## What the result decides

One change is picked, and only from a result that holds in both run orders
of both jobs.

- **Write path**: W's median is 1.15 or more and the write path's share is
  0.6 or more. The change is then to the memtable insert: either the
  followers insert their own records in parallel, or the serial insert is
  made cheaper (one allocation per node, key and value inline). Which of
  the two is chosen from this run's CPU figures, and it gets its own
  prediction before its own run.
- **Compaction**: C's median is 1.15 or more and the write path's share is
  0.4 or less. The change is then to what compaction rewrites (the
  write-amplification gap), with its own prediction.
- **Neither**: the run orders or the jobs disagree, or both parts are
  between those lines. No change is picked from this run, and the outcome
  says what would have to be measured next.

A change is not picked because it was predicted; a result outside a range
above is reported as a miss.

## What this cannot show

- 8 client threads on 4 CPUs, one value size, one record count. The laptop,
  where the README's figures come from, is not run.
- N still flushes, so W includes the cost of flushes, and it ends with
  about a dozen L0 files; nothing reads during the load.
- With compaction off the page cache and the disk are also quieter, so C
  holds everything that comes with compaction, not only its CPU.
- CPU time is counted in 10 ms ticks, and the client threads' time includes
  building each value, the same work for both engines.
- The split is of a ratio. It does not say how fast either engine could be.
