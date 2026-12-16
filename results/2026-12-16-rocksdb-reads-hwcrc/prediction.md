# Prediction: read-heavy YCSB against RocksDB with its hardware CRC32C (Dec 16)

Written before any job was dispatched.

## Why

The README's write row now gives the Dec 16 runner figures with RocksDB
built for hardware CRC32C. This engine wrote faster than RocksDB at 100 B
on both CPU models tried, and its YCSB B read p99 was 3.97x to 5.66x
RocksDB's on a Xeon 6975P-C
(`../fillbench/2026-12-16-rocksdb-h2h-hwcrc/outcome.md`).

The only runner comparison of the read-heavy workloads is Dec 11's
(`../2026-12-11-read-path-runner/`), on a Xeon 6975P-C. Its RocksDB was
built for rustc's default x86 target, with CRC32C in software and its XXH3
block checksums on SSE2 (`docs/rocksdb-build-audit.md`). It measured this
engine's throughput over RocksDB's at:

- B: 1.22x;
- C: 0.91x (0.87x and 0.77x by run order);
- D: 1.19x.

Its read p99s were 4.8x (B), 12x (C) and 6.8x (D) RocksDB's.

This run repeats it with the fixed build, on main's code as of a886abb,
which since Dec 11's commit (071c763) has the spin handoff and the
inline-key memtable node. (Synced followers parking at once, PR 142, does
not change unsynced runs and is not in this commit.)

## What is run

`job.sh`, on 3 runner jobs (4 vCPUs each).

- **Build:** both engines from this commit with
  `RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"`.
- **Build check:** the job stops unless RocksDB's LOG reports
  `Fast CRC32 supported: Supported on x86`. It keeps the LOG's option lines
  and RocksDB's OPTIONS file.
- **Workloads:** YCSB B, C and D, 1,000,000 records of 1000 B and 1,000,000
  operations. 8 client threads, seed 1, a fresh load for every run, and the
  run phase starting on an empty L0 (`--settle-l0-empty`).
- **RocksDB's settings:** statistics off, WAL on, no fsync, no compression,
  256 MiB block cache for both engines, as in the write run.
- **Rounds:** 6. Odd rounds run RocksDB first in every cell, even rounds
  this engine, so each order has 3 rounds.

Differences from Dec 11:

- Seed 1 every round, where Dec 11 used the round number.
- An empty L0 at the start of each run phase.
- Main's code.
- RocksDB's build.

Ratios are this engine over RocksDB, paired within a round. The median per
order is scored on each job.

## Noise floors and verdicts, per cell

Each cell has its own floors, per the protocol note in
`../fillbench/2026-12-16-sync-skip/outcome.md`:

- the rate floor is the widest spread, (max − min) / median, of one
  engine's ops/s within one order of that cell;
- the read p99 floor is the same for the read p99.

Throughput verdicts:

- "this engine faster" if both orders' ratios are above 1 + the floor;
- "RocksDB faster" if both are below 1 − the floor;
- otherwise "no difference beyond the noise".

Read p99 verdicts follow the same rule: "higher" or "lower" for this
engine.

## Predictions

| #   | Measure                                   | Predicted                                      |
| --- | ----------------------------------------- | ---------------------------------------------- |
| P1  | B ops/s, this engine / RocksDB            | 1.05 to 1.40                                   |
| P2  | C ops/s                                   | 0.70 to 1.00, below 1 in both orders on every job |
| P3  | D ops/s                                   | 1.00 to 1.35                                   |
| P4  | read p99, this engine / RocksDB           | B 3 to 7, C 6 to 15, D 4 to 10                 |
| P5  | read p99 verdict                          | "this engine's read p99 higher" in every cell on every job |
| P6  | C's throughput verdict                    | "RocksDB faster" on at least one job, "this engine faster" on none |
| P7  | rate floor, each cell and job             | under 15%                                      |
| P8  | RocksDB reports hardware CRC32C           | on every job                                   |

The reasoning behind each:

- **B and D (P1, P3).** B has 5% updates and D 5% inserts. The spin
  handoff made this engine's YCSB B 1.01x to 1.11x faster, and the write
  run measured B at 1.19x to 1.38x RocksDB's with the fixed build.
- **C (P2, P6).** C is read-only, so nothing merged since Dec 11 helps
  this engine there. RocksDB verifies a block's checksum when it reads the
  block from its file. With 1 GB of values and a 256 MiB cache, many reads
  do that, and its XXH3 is now on AVX2, so RocksDB may gain a little.
- **Read p99 (P4, P5).** Dec 11 found this engine's readers waiting on the
  table cache's shard mutex, taken on every probe of every read. No commit
  since Dec 11's (071c763) touches `src/cache.rs`, `src/version.rs` or
  `src/sstable/`, so that wait is still there.

## What the README will say, fixed now

Whatever the result, the write row's line gains the read result with its
verdicts and CPU models, so a reader sees the reads beside the write win.
If C, or any read p99, loses, that line says so.

README line 11's Dec 11 runner sentence keeps its Dec 16 note and points
to this run.
