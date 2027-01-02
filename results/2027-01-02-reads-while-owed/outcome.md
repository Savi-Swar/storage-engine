# Reads while compaction is still owed

Jan 2, 2027. Unscored: nothing was predicted, and each setup ran once, all in
one job on one GitHub runner (AMD EPYC 9V45, 4 vCPUs, `machine.txt`). One run
has no noise floor, so a small difference here means nothing.

**Question.** After a random fill larger than memory, this engine has far more
compaction left to do than a tuned RocksDB. What do reads cost in that window?

**Method.** `job.sh` at commit 7baccec: 72,000,000 records of 100 B in random
order from 8 threads, in a process limited to 1.5 GiB with its page cache, then
YCSB C (point reads, zipfian) from 8 threads for 60 s. "Owed" starts the reads
as soon as the load ends. "Settled" waits for compaction first. The setups are
the ones of the [scored fill](../2027-01-01-ltm-tuned-h2h/prediction.md):
this engine with one compaction thread, a 256 MiB cache and its stall limits
lifted, and RocksDB `t3` with a 512 MiB cache.

| Setup | Reads, ops/s | p50 | p99 | p99.9 |
|---|---|---|---|---|
| this engine, owed (`lsm-owed`) | 19,625 | 148 us | 8.52 ms | 40.2 ms |
| RocksDB `t3`, owed (`rocksdb-t3-owed`) | 39,108 | 15.9 us | 3.42 ms | 18.5 ms |
| this engine, settled (`lsm-settled`) | 43,255 | 6.4 us | 0.26 ms | 30.5 ms |

**Result.** With compaction owed, this engine serves half of RocksDB's reads, at
2.5 times its p99 and 9.3 times its median. Its level 0 held 169 files when the
reads began and 89 when they ended, so the 60 s is all inside the window; a read
may have to look in each of them, while the one compaction thread uses the same
disk. RocksDB had 2 files in its level 0. Settled, this engine's reads are 2.2
times as many as owed, after a wait of 109 s.

**Limits.**

- One run of each, on one CPU model. Runs in other places could differ.
- RocksDB was not read after a settle, so the settled row has no RocksDB beside it.
- This engine flushed its memtable before the reads and RocksDB did not.
- The build carried `probe.patch`, which lets the benchmark run reads with the
  fill's settings and takes the level-0 trigger from an environment variable. In
  the rows above the trigger was 4, the engine's default.
- The same job also read two experimental setups: a trigger of 48
  (`lsm-trigger48-owed`) and no compaction at all during the load
  (`lsm-no-merge-owed`). They served 22,193 and 15,868 ops/s. Neither is an
  option of the engine.
- The job's fills are not here: they are part of later work on the settle.
