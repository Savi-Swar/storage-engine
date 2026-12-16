# Keeping a point read's open table with its file: A/B (outcome)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2, while this engine's CRC32 used the CPU's instructions. On Dec 16, building both for x86-64-v3 with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the cells measured, each inside its job's noise. RocksDB's figures here are from the slower build, so the ratios to RocksDB may flatter this engine. Not rerun; see the [audit](../../docs/rocksdb-build-audit.md).

**By the rule fixed before the run, the change does not merge.** On the
runner model where the read tail was measured, C's read p99 with the change
was 0.98x main's (1.00x and 0.99x by order), not below 0.9. The table
cache was not what held up the slowest reads on C. The code stays on its
branch (`profile/try-pin-tables`, engine change 55d7c5f) and is not on main.

The prediction (`prediction.md`) was committed at 644ddcd (08:03Z, Dec 11)
and pushed before the first run (offload 48741750340, created 08:05:31Z).
Its addendum was committed at ba65778 and pushed at 09:29:44Z, before the
second run (offload 48764001210, created 10:28:46Z). Between them, two
dispatches landed on AMD EPYC runners (9V45 and 9V74) and exited before
building, as the addendum says; none reached the timed loop, and none is
left out below.

Files: `runner/` (first run, AMD EPYC 9V74, Azure) and `runner2/` (second
run, Intel Xeon 6975P-C, AWS), each with `head.jsonl`, `base.jsonl`,
`rocks.jsonl` (24 rows each: A, B, C, D, 6 rounds; the round is the row's
`seed`), `order.txt`, the full log, and `summary.json` from
`runner/analyse.py` (usage in its header). Both: 4 vCPUs, Linux 7.0,
1,000,000 records and operations, 8 client threads; head and base built in
the same job; every run from a fresh load.

Ratios are head (this change) over base (main at aadf45a), medians over 6
runs, given as all (rounds where head ran first of the pair / rounds where
it ran second, 3 each).

## Against the prediction, second run (Xeon 6975P-C, the decision run)

| measure (head over base) | predicted      | measured           | verdict                                      |
| ------------------------ | -------------- | ------------------ | -------------------------------------------- |
| read p99, C              | 0.3x to 0.8x   | 0.98 (1.00 / 0.99) | missed: no change                            |
| read p99, B              | 0.4x to 0.9x   | 0.84 (0.77 / 0.85) | held                                         |
| read p99, D              | 0.4x to 0.9x   | 0.48 (0.38 / 0.65) | held                                         |
| throughput, C            | 1.05x to 1.30x | 1.08 (1.06 / 1.05) | held, but under 10%: within the noise        |
| throughput, B            | 1.02x to 1.20x | 1.01 (0.97 / 1.07) | missed: no difference (halves on both sides) |
| throughput, D            | 1.02x to 1.20x | 1.05 (1.07 / 1.01) | held, but under 10%: within the noise        |
| throughput, A            | 0.95x to 1.05x | 0.96 (0.94 / 0.99) | held                                         |

Decision test: C's read p99 below 0.9 in both orders, no (1.00 and 0.99).
No workload's throughput is below 0.95 in both orders (A's halves are 0.94
and 0.99), so that part would have passed.

## First run (EPYC 9V74), as measured

| measure (head over base) | measured           |
| ------------------------ | ------------------ |
| read p99, C              | 1.03 (1.05 / 0.96) |
| read p99, B              | 0.97 (0.97 / 0.97) |
| read p99, D              | 0.94 (0.93 / 0.93) |
| throughput, C            | 1.13 (1.14 / 1.14) |
| throughput, B            | 1.03 (1.04 / 1.02) |
| throughput, D            | 1.05 (1.05 / 1.05) |
| throughput, A            | 0.99 (1.00 / 0.98) |

On that model main's read p99 on C was 23 us (median; 21 to 28), so there
was no long tail to remove, and by the rule this run alone did not merge
the change either. Its one gap over 10% is C's throughput, 1.13x in both
orders.

## What it says

- **C's tail did not move.** On the Xeon, C's read p99 was 134.5 us with
  the change (129 to 139 over 6 runs) and 136.6 us without it (104 to 144).
  RocksDB's was 11.1 us. Taking the table cache's mutex, LRU relink and
  `Arc` clone off every probe did not shorten the slowest 1% of C's reads,
  so they were not waiting on the table cache. The read-path outcome could
  not name the lock its readers yielded on; this rules out one candidate.
- **D's tail halved, B's dropped.** D's read p99 went from 53.4 to 25.5 us
  (0.38x and 0.65x by order) and B's from 50.0 to 42.0 us. Both have
  writers (5% inserts in D, 5% updates in B). Without the change, a read
  in D or B could wait on a table cache shard that a flush or compaction
  was holding while it opened a new table; with it, a read of an existing
  file no longer touches that cache. This is a reading of the result, not
  a measurement of it. D's 0.48x held its predicted 0.4x to 0.9x, but it
  was not the decision measure, and the reason given for it is a reading
  after the run; so it does not carry the change: keeping tables open for
  D's sake would need its own prediction and A/B first.
- **Throughput.** C was 1.08x and 1.13x on the two models, D 1.05x on
  both, all in both orders; only the EPYC's 1.13x is past the 10% noise
  line.
- **Against RocksDB, on the Xeon.** With the change, this engine's
  throughput was 1.20x RocksDB's on B, 0.97x on C, 1.29x on D and 1.00x on
  A; its read p99 was 4.2x RocksDB's on B, 12.2x on C, 2.5x on D.

## Next

The prediction fixed the next candidate: the block cache's shard mutex
(`ShardedLru::get`, 7.2% of the readers' CPU), with its own prediction.
This result adds a reason to name the lock before changing it: one lock
taken off C's read path left C's tail as it was. A build with frame
pointers, profiled the same way, would show which lock the yielding
readers are under.

## Limits

One run of 6 rounds on each of two runner models. Throughput is compared
between arms in the same job only. Workload A is the only write-only
control. The reading of B's and D's tails (writers holding a cache shard)
is not measured.
