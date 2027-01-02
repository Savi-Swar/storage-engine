# Reads while compaction is still owed

Jan 2, 2027. Unscored: nothing was predicted, and each setup ran once, all in
one job on one GitHub runner (AMD EPYC 9V45, 4 vCPUs, `machine.txt`). One run
has no noise floor, so a small difference here means nothing.

**Question.** After a random fill larger than memory, this engine has far more
compaction left to do than a tuned RocksDB. What do reads cost in that window?

**Method.** `job.sh` at commit 7baccec (run 53309289579 in the runner repository;
the rows' own `commit` field is empty): 72,000,000 records of 100 B in random
order from 8 threads, in a process limited to 1.5 GiB with its page cache, then
YCSB C (point reads, zipfian) from 8 threads for 60 s. "Owed" starts the reads
as soon as the load ends. "Settled" waits for compaction first. The setups are
the ones of the [scored fill](../2027-01-01-ltm-tuned-h2h/prediction.md):
this engine with one compaction thread, a 256 MiB cache and its stall limits
lifted, and RocksDB `t3` with a 512 MiB cache.

| Setup | Reads, ops/s | p50 | p99 | p99.9 |
|---|---|---|---|---|
| this engine, owed (`lsm-owed`) | 19,625 | 148 us | 8.52 ms | 40.2 ms |
| RocksDB `t3`, owed (`rocksdb-t3-owed`) | 39,108 | 15.9 us | 3.41 ms | 18.4 ms |
| this engine, settled (`lsm-settled`) | 43,255 | 6.4 us | 0.26 ms | 30.5 ms |

**Result.** With compaction owed, this engine served half of RocksDB's reads, at
2.5 times its p99 and 9.3 times its median. When the reads began it had 171
sorted runs that a read may have to look in (169 files in level 0 and two levels
below), against RocksDB's 7 (2 files in level 0 and five levels). Its level 0
still held 89 files when they ended, so the 60 s is all inside the window. The
settled row is another load (127.7 s, against 122.3 s), then a wait of 109 s: its
reads are 2.2 times the owed row's, one single run over another.

**Limits.**

- One run of each, on one CPU model. Runs in other places could differ.
- RocksDB had twice the block cache, 512 MiB against 256 MiB, in the same 1.5 GiB.
  These are the scored fill's setups, chosen for the load and not for reads.
- RocksDB was not read after a settle, so the settled row has no RocksDB beside it.
- This engine flushed its memtable before the reads and RocksDB did not.
- The build carried `probe.patch`. It takes the level-0 trigger from an
  environment variable; it flushes and sets the trigger back to 4 when the load
  ends, settle or not; and it turns off the check that refuses lifted stall limits
  outside the fills, which is how the reads ran with the fill's settings. In the
  rows above the trigger was 4, the engine's default, throughout.
- The same job also read two experimental setups: a trigger of 48 during the load
  (`lsm-trigger48-owed`) and no compaction during the load (`lsm-no-merge-owed`),
  both back at 4 for the reads. They served 22,192 and 15,868 ops/s. Neither is an
  option of the engine.
- `job.sh` also ran a disk stream test and six fills, which are not reported here:
  they are part of later work on the settle. `samp.py` sampled threads and disk
  once a second; its output is not here either, and nothing above rests on it.
