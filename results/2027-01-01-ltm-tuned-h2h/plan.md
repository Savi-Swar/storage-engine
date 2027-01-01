# Plan: a random fill larger than memory, against a tuned RocksDB

Jan 1, 2027. This is a new study. The two closed ones
(`../2026-12-31-ltm-fsync-h2h/`, `../2027-01-01-ltm-fsync-h2h-1536m/`) stay
closed: this engine ran out of memory in both, because it held deleted tables
open. That is fixed on main. `prediction.md` has the claims and the rules.

**Question.** With data about 5 times the memory, does this engine write random
keys faster than RocksDB, when RocksDB is set up the way its own sources advise?

## Setup

| | |
|---|---|
| memory | a cgroup at 1.5 GiB, page cache included, no swap; page cache dropped before each run; the limit proved by a kill first |
| primary cell | fillrandom, 72,000,000 records of 100 B values, 20 B keys: 8.6 GB, 5.3 times the limit |
| secondary cell | fillrandom, 8,400,000 records of 1000 B values: 8.6 GB |
| threads | 8 clients, as in every earlier fill here; no other count is run |
| durability | WAL on, no fsync, no compression, both engines |
| figures | **load:** writes per second until the last write returns. **Settled:** the same writes over load plus the wait for compaction. Every row is read back |
| runner | hosted `ubuntu-24.04`, 4 vCPUs; the CPU is the host's choice |

## The tuned RocksDB

Every earlier comparison here gave RocksDB this engine's shape: 2 background
jobs, no subcompactions, static levels. In the closed study's dry run that
RocksDB spent 175 s of its 454 s load stalled, every stall a slowdown at 20 L0
files. A win over it would partly be a win over that setup. So the opponent is
the fastest of four tuned setups, these three and `t1n` below:

| | t1 | t2 | t3 |
|---|---|---|---|
| compaction | level | level | universal |
| memtables of 64 MiB, at most | 6 | 6 | 6 |
| memtables merged per flush | 1 | 2 | 2 |
| L0 files that start a compaction | 4 | 2 | 8 |
| L1 size / file size | 256 / 64 MiB | 256 / 32 MiB | no fixed levels / 64 MiB |
| levels | 7 | 7 | 40 |

**`t1n` is t1 with the stall limits lifted:** no L0 slowdown or stop trigger and
no limit on pending compaction. The wiki's Write Stalls page offers raising them
when compaction is what stalls the writers. Writers still wait when 6 memtables
are unflushed.

Shared by all four, each read in RocksDB's own text on Jan 1, at version 8.10
(the one the bench builds) where it is code:

| setting | value | where it comes from |
|---|---|---|
| `max_background_jobs` | 6 | wiki, Setup Options and Basic Tuning: the list for new projects |
| `bytes_per_sync` | 1 MiB | the same list; also `tools/benchmark.sh` |
| `compaction_pri` | `kMinOverlappingRatio` | the same list; the default |
| `block_size` | 16 KiB | the same list |
| index and filter blocks in the block cache, L0's pinned | on | the same list |
| `format_version` | 6, the newest in 8.10 | the same list |
| `level_compaction_dynamic_level_bytes` | on for t1 and t2 | the same list; RocksDB turns it off for universal |
| block cache | 512 MiB | the same page: a third of memory |
| Bloom filter, `optimize_filters_for_memory` | 10 bits, on | the same page |
| `max_subcompactions` | 4 | wiki, Subcompaction: the only way to spread L0 to L1 over threads. The value is the vCPU count, and the one in the Tuning Guide's example |
| `enable_pipelined_write` | on | wiki, Pipelined Write: up to 20 to 30% more writes with concurrent writers and a WAL, when compaction is not the limit; on by default in RocksDB's `db_bench` |
| `max_open_files` | -1 | wiki, Tuning Guide; also `tools/benchmark.sh` |
| 6 memtables | | wiki, Write Stalls: more memtables when flushes fall behind; the value of RocksDB's two helpers |
| L0 slowdown and stop | 20 and 36, none for t1n | the defaults; `tools/benchmark.sh` stops at 30 |
| statistics | off | they slow RocksDB down here |

t2 is RocksDB's `OptimizeLevelStyleCompaction(256 MiB)` and t3 its
`OptimizeUniversalStyleCompaction(256 MiB)`, with compression turned off again.
The Tuning Guide offers universal compaction for write-heavy loads bound by the
disk. t3's trigger and level count are those of `tools/benchmark.sh`. A bench
test reads every one of these values back from the OPTIONS file RocksDB writes.

What a reader could still ask for, and why it is not here:

- **The FAQ's fastest load** (one thread, sorted keys, no compaction until the
  end) is another workload. Keys here are random.
- **Lifted stall limits on t2 and t3.** They would add an hour to the dry run.
  t1n shows what lifting them does for the setup whose trigger and level sizes
  are RocksDB's defaults.
- **Direct I/O.** The pages describe it and do not advise it for this case.
- **Larger memtables.** At 1.5 GiB, six of 128 MiB and a third of memory for
  the cache leave too little. The Setup page says to budget for twice the
  worst case and otherwise leave the size alone.

The sources have no recipe for this exact load. "Tuned" means their advice, not
the best RocksDB can do.

## This engine

Four candidates, as for RocksDB: 1, 2 and 4 compaction threads (`l1`, `l2`,
`l4`), and `l1n`, which is `l1` with its L0 slowdown and stop triggers lifted, the
same change as in t1n. Everything else is its default, with a 256 MiB block cache. Its index and
filters are outside that cache, up to 186 MiB more, so its total stays under
RocksDB's 512. Compaction threads and those triggers are its only settings that
bear on this load without a change to the engine.

## Jobs

| job | arms and order | jobs | about | hard limit |
|---|---|---|---|---|
| dry run | every arm once at a size of seconds, then the 8 candidates twice, the second time in reverse | 1 | 3.5 h | 5.5 h |
| F100 | ours and tuned in 4 rounds, ours first in rounds 1 and 5; the earlier matched RocksDB once, as round 3 | 5 | 1.7 to 2.4 h | 3 h |
| F1000 | ours and tuned in the same 4 rounds | 1 | 1.2 h | 2 h |

About 13 to 17 runner-hours, **17 at most**, one job at a time. The first draft
said 6 and 3 jobs of 1.5 h: that was the time on the fastest CPU only. The
second said 5 and 2; the two candidates added in review took the time of the
second F1000 job.

## Memory

With the fix and 1 compaction thread, this engine's own memory in this fill was
497 MiB in the load and 805 MiB at its peak, in the read-back. With 2 and 4
threads it has not been measured under a limit. **I expect 800 to 1,000 MiB.**
For tuned RocksDB I expect about 1,000: 384 of memtables, a 512 MiB cache and the
rest. `prediction.md` has the stop bound of 1,200 MiB.
