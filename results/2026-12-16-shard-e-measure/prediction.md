# Why more block-cache shards cost YCSB E (prediction, measurement only)

Written and pushed before any runner job of this run. Nothing here merges
engine behaviour: the only engine changes are a `cache-stats` Cargo feature
(off by default; counters compile away without it) and an option,
`Options::block_cache_shards`, defaulting to main's 16.

## The question

On the Xeon 6975P-C, 64 block-cache shards cut YCSB C's read p99 to
0.18x to 0.21x of main's, but raised E's scan p99 1.59x to 1.62x and E's
insert p99 about 3.3x (2026-12-13-shard-dose, 4 dispatches; on a Xeon
Platinum 8573C, 2026-12-12-block-cache-shards: scan 1.66x to 2.29x,
insert 3.8x to 7.2x). Before trying a fix, this run measures why.

Hypotheses:

- **H1, cache behaviour.** Scans insert every block they touch. With 64
  shards each shard holds 4 MiB instead of 16 MiB, so hot blocks may evict
  sooner and a scan takes more distinct locks.
- **H2, per-shard overhead.** Per-shard fixed costs (allocation, table
  sizing) slow inserts.
- **H3, compaction.** Compaction reads its inputs through the block cache
  (`src/compaction.rs`, `opener.open_table(..).iter()`), filling it with
  blocks that are soon deleted.
- **H4, CPU handoff.** Shard-dose found that with 8 client threads on 4
  vCPUs, readers freed from the shard lock wait for a CPU instead:
  write-path wake-ups waiting 32 us or more rose 1.74x to 2.60x at 64
  shards, and preemptions of 512 us or more 2.25x to 3.51x.

One fact settles part of H2 before any run: an E insert is `Db::put` (WAL
and memtable). It never touches the block cache. A per-shard cost cannot
slow it directly. Its rise has to come from what runs beside it: CPU,
compaction, or the write path.

## What runs

`job.sh`, one cell per runner job, this engine only, one binary built
with `cache-stats`, the arms differing only in `--block-cache-shards`:
`s16` (main) and `s64`. 1,000,000 records of 1000 B, loaded fresh for
every run, 256 MiB block cache, run phase from an empty L0. 6 rounds, odd
rounds `s16` first and even rounds `s64` first.

| cell | workload | client threads | operations |
| ---- | -------- | -------------- | ---------- |
| E8   | E        | 8 (2 per vCPU) | 3,000,000  |
| E4   | E        | 4 (1 per vCPU) | 3,000,000  |
| C8   | C        | 8              | 40,000,000 |

Per run, for the run phase only:

- the per-shard block-cache counts by source (point read, scan,
  compaction), evictions, and shard-lock waits;
- the client threads' on-CPU and run-queue nanoseconds, from
  `/proc/thread-self/schedstat`.

`scripts/shard_measure_table.py` summarises a job. For each figure it
gives the median per arm and order, and the median per order of the
paired per-round ratios `s64 / s16`. Its floor is its widest spread
within one arm and one order.

The runner's CPU model is not chosen. First dispatch: E8, E4 and C8, two
jobs each. Then up to 3 more dispatches per cell until E8 and E4 each have
one Xeon 6975P-C job and one job on another model, and C8 has one job off
the 6975P-C. Every finished job is reported, whatever its model. A job
with a failed run is reported, not scored.

## Predictions

A ratio "rises" or "falls" only if it is past 1 by more than its floor in
both orders.

| #  | prediction | on |
| -- | ---------- | -- |
| P1 | E8: `s64` scan p99 and insert p99 rise (replicating the earlier studies) | every E8 job |
| P2 | E8: `s64` client run-queue wait per operation rises | every E8 job |
| P3 | E4: `s64`'s scan p99 excess (ratio - 1) is under half its E8 excess on the same model, and the same for insert p99 | each model with an E8 and an E4 job |
| P4 | `s64` lock waits per 1,000 cache calls fall to under half of `s16`'s | every job |
| P5 | Blocks looked up per scan: the two arms within 1% of each other | every E job |
| P6 | Scan hit rate: the two arms within 1 percentage point | every E job |
| P7 | Evictions per operation: no rise or fall | every job |
| P8 | Compaction's share of block-cache lookups in the run phase: under 5% in both arms | every E job |
| P9 | C8 off the 6975P-C: `s64` C read p99 does not rise | every such job |

Why I expect these:

- **P5 to P7 (against H1).** Blocks are spread over shards by a hash, so
  64 LRU lists of 4 MiB behave close to 16 lists of 16 MiB. The hit rate
  and eviction count should barely change.
- **P8 (against H3).** E's run phase writes about 150 MB of inserts
  (5% of 3M operations, 1000 B each). That is a few flushes and small
  compactions, against tens of millions of block lookups by scans.
- **P1 to P3 (for H4).** At 4 threads on 4 vCPUs, a thread freed from the
  lock has a CPU free, so the handoff cost should mostly go.

## How it is read (fixed now)

- **H4 is supported** if P1 to P3 hold and P5 to P7 hold. The E cost then
  comes from 8 threads on 4 vCPUs, not from the cache. Any candidate that
  removes the lock wait (more shards, or a lock-free hit path) should pay
  the same E8 cost, and the gate as written (E at 8 threads, no
  regression beyond its floor) would refuse it by construction. In that
  case I do not build a candidate. I bring the numbers to control with
  one question: should the gate also hold at threads = vCPUs, or should
  the lock-free hit path be tried against the current gate anyway?
- **H1 is supported** if P3 fails (E4 keeps half or more of the E8
  excess) and P6 or P7 fails (`s64` hit rate lower by 1 point or more, or
  evictions per operation up). Then the next candidate is chosen by the
  measurement:
  - if scans' own inserts drive evictions: scans do not fill the cache
    (RocksDB's `fill_cache = false` idea);
  - otherwise: shard count decoupled from per-shard capacity.
- **H3 is supported** if P8 fails and the compaction share is larger at
  `s64` than at `s16`. Then the candidate is compaction reading without
  filling the cache.
- **Neither, or mixed.** I report what was measured, say which
  predictions failed, and propose a narrower measurement before any
  candidate.

Whichever candidate follows gets its own prediction. Its gate stays
control's: no E regression beyond its per-cell floor on any model.

## Limits known now

- The counters cost something. Each cache call does one `try_lock` and
  a thread-local read; a contended call also reads the clock twice. Both
  arms carry this cost, so the comparison is between equally
  instrumented builds, not against main's binary.
- Run-queue time is summed over client threads only. Background flush
  and compaction threads are not counted.
- A runner's CPU model is assigned by GitHub. Cells may land on fewer
  models than planned. Any missing coverage is reported as missing.
