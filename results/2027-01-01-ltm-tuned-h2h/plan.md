# Plan: a random fill larger than memory, against a tuned RocksDB

Draft of Jan 1, 2027. Nothing is pinned or dispatched. This is a new study.
The two closed ones (`../2026-12-31-ltm-fsync-h2h/`,
`../2027-01-01-ltm-fsync-h2h-1536m/`) stay closed: this engine ran out of
memory in both, because it held deleted tables open. That is fixed on main.

**Question.** With data about 5 times the memory, does this engine write random
keys at 1.5 times RocksDB's rate or more, when RocksDB is set up the way its own
guides advise?

## Setup

| | |
|---|---|
| memory | a cgroup at 1.5 GiB, page cache included, no swap; page cache dropped before each run; the limit proved by a kill first |
| primary cell | fillrandom, 72,000,000 records of 100 B values, 20 B keys: 8.6 GB, 5.4 times the limit |
| secondary cell | fillrandom, 8,400,000 records of 1000 B values: 8.6 GB |
| threads | 8 clients, as in every earlier fill here; no other count is run |
| durability | WAL on, no fsync, no compression, both engines |
| figures | **load:** writes per second until the last write returns. **Settled:** the same writes over load plus the wait for compaction. Every row is read back |
| runner | hosted `ubuntu-24.04`, 4 vCPUs; the CPU is the host's choice |

## Why this is fair to RocksDB

Every earlier comparison here gave RocksDB this engine's shape: 2 background
jobs, no subcompactions, static levels. In the closed study's dry run that
RocksDB spent 175 s of its 454 s load stalled, waiting for compaction. A win
over it would partly be a win over that setup.

So the primary opponent is a **tuned** RocksDB. Three candidates, from its Setup
and Tuning guides and its own helper functions:

| | T1 | T2 | T3 |
|---|---|---|---|
| compaction | level | level | universal, which the guide suggests for write-heavy loads bound by the disk |
| memtables and levels | 64 MiB, up to 3 | `OptimizeLevelStyleCompaction(256 MiB)`: 64 MiB, up to 6, two merged per flush | `OptimizeUniversalStyleCompaction(256 MiB)`: the same memtables |

All three: 6 background jobs, 4 subcompactions, dynamic level sizes, a 512 MiB
block cache (a third of memory) that also holds index and filter blocks with
L0's pinned, 16 KiB blocks, `bytes_per_sync` 1 MiB, the newest table format, all
files kept open, a 10-bit Bloom filter, statistics off. The helpers turn on LZ4;
it is turned off again, as for this engine.

This engine has two candidates, 1 and 4 compaction threads, with a 256 MiB
block cache and its defaults otherwise. Its index and filters are outside that
cache, up to 186 MiB more, so its total stays under RocksDB's 512.

**Each engine runs the scored jobs with its faster candidate by load rate in the
dry run.** The same rule for both, decided on one runner. The matched RocksDB of
the earlier runs stays as a third arm, so the two studies can be compared. It is
never the headline.

The guides have no recipe for this exact load, so "tuned" means their general
advice, not the best RocksDB can do.

## Jobs and order

| job | arms and order | jobs | each | total |
|---|---|---|---|---|
| dry run | small fills that test the checks, then the 5 candidates once at full size | 1 | 1.1 h | 1.1 h |
| 100 B | ours and tuned in 4 rounds, ours first in rounds 1 and 4; matched once after rounds 2 and 4 | 6 | 1.5 h | 9.1 h |
| 1000 B | the same | 3 | 1.25 h | 3.8 h |

**14 runner-hours,** 17 with the most replacements allowed (2), one job at a
time. CPU models cannot be chosen. Each job is judged alone, and jobs are never
pooled across models. If the 100 B jobs draw fewer than 3 models, or no Xeon,
the result says so beside the claim: Xeons are where RocksDB has been closest.

## Memory

With the fix and 1 compaction thread, this engine's own memory in this fill was
497 MiB in the load and 805 MiB at its peak, in the read-back. Four threads have
not been measured under a limit. **I expect a peak of 800 to 950 MiB.** For
tuned RocksDB I expect 900 to 1,100: 560 was measured with the matched setup,
and the larger cache and memtables can add up to 450.

**Stop bound: 1,200 MiB of own memory, either engine, in the dry run.**

- This engine over it with 4 threads: that candidate is out. Over it with 1:
  the study stops before the pin, and no larger limit is tried.
- RocksDB over it: that candidate's cache is halved to 256 MiB and it is run
  once more. Its tuning is not dropped for memory without that.

In the scored jobs a kill of this engine is a miss. A kill of RocksDB makes the
job's ratio unusable, and the claim is not made.

## Before the pin

1. A `--rocksdb-tuning t1|t2|t3` flag in the bench, off by default, and a test
   that reads the options back from RocksDB's own OPTIONS file. No change to the
   engine from the dry run on.
2. Job script and scorer, reusing the closed study's limit proof and checks.
3. A verifier reads this plan, the prediction and the scorer.
4. The dry run, its memory check and the candidate choice, both by the scorer.
5. The prediction is pushed and tagged, then the scored jobs start.

Not in this study: fsync, reads, YCSB, other thread counts, market data.
