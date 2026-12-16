# Read-heavy YCSB (B, C, D) against RocksDB with statistics off, on one Linux runner, with a profile (outcome)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2, while this engine's CRC32 used the CPU's instructions. On Dec 16, building both for x86-64-v3 with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the cells measured, each inside its job's noise. RocksDB's figures here are from the slower build, so the ratios to RocksDB may flatter this engine. Not rerun; see the [audit](../../docs/rocksdb-build-audit.md).

> **Dec 16: rerun.** YCSB B, C and D were rerun with RocksDB's hardware CRC32C and main's code, with 40,000,000-operation run phases, and gave the same throughput verdicts. On the Xeon 6975P-C, C was 0.870 to 0.875 RocksDB's ops/s (RocksDB faster) and B 1.131 to 1.135, with read p99 13.9 to 16.8 and 8.0 to 8.1 times RocksDB's. D ran on two AMD EPYC models at 1.096 to 1.274, with no read p99 difference beyond the noise ([rerun](../2026-12-16-rocksdb-reads-hwcrc-long/outcome.md); a first rerun with 1-second phases: [short](../2026-12-16-rocksdb-reads-hwcrc/outcome.md)).

The prediction (`prediction.md`) was committed at 071c763 and pushed at
06:05Z on Dec 11, before offload run 48725529492 (timed rows). Its addendum
was committed at 2723d17 and pushed at 06:24Z, before the three profile runs
on that commit: 48727987278 (failed while installing `perf`, no data),
48729367726 (switch counts only; its symbol reports were empty because of a
wrong `perf report` flag) and 48730754404 (complete). All four ran on the
same runner model: Intel Xeon 6975P-C, 4 vCPUs, Linux 7.0 (AWS).

Files in `runner/`: `ycsb.jsonl` (36 rows: B, C, D, two engines, 6 rounds;
the round is the row's `seed`), `order.txt`, `run-48725529492.txt`,
`profile-48729367726.txt`, `profile-48730754404.txt`, and `summary.json`
from `python3 -I analyse.py .`.

Ratios are this engine's median over RocksDB's, over 6 runs, given as all
(rounds where this engine ran first / rounds where it ran second, 3 each).

## Against the prediction

| measure                                                                                                   | predicted      | measured                                                              | verdict                                                        |
| --------------------------------------------------------------------------------------------------------- | -------------- | --------------------------------------------------------------------- | -------------------------------------------------------------- |
| throughput, C | 0.55x to 0.90x | 0.91 (0.87 / 0.77) | missed, just above (both order halves inside: 0.87 / 0.77) |
| throughput, B                                                                                             | 0.60x to 1.00x | 1.22 (1.18 / 1.24)                                                    | missed: this engine faster                                     |
| throughput, D                                                                                             | 0.65x to 1.05x | 1.19 (1.18 / 1.20)                                                    | missed: this engine faster                                     |
| read p99, B, C, D                                                                                         | 0.9x to 2.0x   | B 4.78, C 11.98, D 6.85, above 1.0 in both orders                     | missed: a far longer tail                                      |
| profile, C: block cache plus allocation and copying, share of samples                                     | 20% or more    | not measured: the first run's profile covered the load and the settle | not used                                                       |
| addendum: at least half of the client threads' switch-outs are futex waits from `lsm::cache` or `lsm::db` | at least 50%   | 98.6% are `sched_yield`, not futex waits                              | missed                                                         |
| addendum: RocksDB's client threads switch out at most a third as often per operation                      | 3x or more     | 2.20x and 2.82x in the two profile runs                               | missed                                                         |

**By the rule fixed before the run: C is at or above 0.67x in both orders,
so on this runner C is inside the roadmap's 1.5x.** The laptop's 0.65x stays
as measured. The profile picks the next change.

## Throughput and latency

This engine ran B at 946,107 operations a second against RocksDB's 776,519,
C at 1,029,861 against 1,128,574, and D at 1,014,534 against 851,656
(medians). The fastest run in a cell was at most 1.33x the slowest (this
engine on C); every other cell was within 1.10x. C's 6-round ratio (0.91)
is above both of its order halves (0.87 and 0.77) because this engine's
two slow C runs (rounds 2 and 4, 867,279 and 804,319 operations a second,
both with this engine second) pull each half's median down but not the
6-run median; the median of the per-round ratios is 0.87.

The medians of single reads are close on B and D (this engine 1.10x and
1.08x RocksDB's, about the noise line) and higher on C: 2.9 to 4.3 us
against 2.5 to 2.8 us, with no overlap (1.10x over 6 runs; 1.16x and 1.37x
by order). The tails are much further apart. This
engine's read p99 was 40 to 105 us on B, 101 to 138 us on C and 31 to 84 us
on D; RocksDB's was 9 to 12 us on all three. That is still under the
roadmap's 1 ms point-read target, by a wide margin.

## Where this engine's readers go off the CPU (run 48730754404)

`perf` was attached after the end of the load, on one C run per engine of
10,000,000 operations. This engine ran it at 845,209 operations a second
with a read p99 of 116.8 us; RocksDB at 1,169,876 and 14.5 us.

- **Switch-outs.** This engine's client threads were switched out 68,999
  times, RocksDB's 24,496 (2.82x). In the earlier profile run the counts
  were 60,066 and 27,293 (2.20x).
- **They are yields, not sleeps.** 98.6% of this engine's switch-outs are
  in `sched_yield`. The profile does not show who yields; the code does,
  by inference: the read path has no `yield_now` of its own (the only one
  in `src/` is in `sql/online.rs`), and the one caller of `sched_yield` it
  reaches is `parking_lot`'s spin-wait, which yields before it parks a
  thread on a contended mutex. With 8 client threads on 4 vCPUs, a
  yielding reader can wait a whole time slice before it runs again. The
  stacks above the yield were not usable: the release binary keeps no
  frame pointers, and they show frames that take no lock. So which mutex
  it is cannot be read from the stacks.
- **RocksDB's are mostly sleeps on a mutex.** 60.7% of RocksDB's
  switch-outs are futex waits; 49.3% of all its switch-outs are under
  `port::Mutex::Lock` (`__lll_lock_wait`), and 29.0% are under `LRUCacheShard::Lookup`, the
  block cache's shard. About a quarter (24.4%) are block reads
  (`BlockFetcher::ReadBlockContents`). So both engines' readers wait on
  cache-shard locks; RocksDB's sleep in a futex, this engine's (by the
  inference above) yield and spin. This attribution comes from RocksDB's
  stacks, which look whole here (an unbroken chain from `DBImpl::Get` to
  `Mutex::Lock`).
- **This engine's CPU.** The largest item is the table lookup on every
  read: `TableOpener::open_table` is 16.9% of the client threads' CPU
  samples (self). Under it are the table cache's shard mutex (`lock` on
  `LruShard<u64, Table>`, 4.9% inclusive), the `Arc<Table>` clone (4.5%)
  and the LRU relink on every hit (4.2%).
  - Per lookup, `DbInner::lookup` probes one table per level, and each
    probe takes that mutex.
  - The table cache has 16 shards (`src/db.rs`). The run's tree is 16
    or 17 tables in 2 or 3 levels, so every reader goes through the same few shards.
  - Then come the block cache's `get` (7.2%), block search (`Block::entry`
    8.1%, `BlockIter::seek` 4.8%), `memcmp` (5.7%) and the Bloom filter
    (4.3%). `parking_lot`'s `lock_slow` is 1.9% self.
- **How RocksDB looks up a table.** Its table lookup (`TableCache::Get`
  1.2% self, `LRUHandleTable::FindPointer` 5.4%) uses a mutex that sleeps
  rather than yields (`pthread_mutex_lock`).

The next change follows from this. Probing a table on the read path
should not take the table cache's mutex, nor write to it, nor clone a
shared counter. RocksDB reaches the same goal by keeping the open table
reader in the file's metadata. It gets its own prediction and an
order-split A/B of read p99 and throughput on B, C and D.

## Limits

One runner model, 6 rounds, 1,000,000 records and operations (10,000,000
for the profile), 8 client threads on 4 vCPUs. The profile is one run per
engine and is not timed for the comparison. Its stacks above the kernel
are unreliable without frame pointers. The symbol shares (self) and the
frames inlined into a sample's own function (those under `open_table`)
come from each sample's own address and are not affected. RocksDB's
attribution above relies on its stacks.
