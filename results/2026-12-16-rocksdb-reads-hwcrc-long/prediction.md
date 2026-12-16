# Prediction addendum: the read rerun with 30-second run phases (Dec 16)

Written before any job of this run was dispatched, and after the short
run's results (`../2026-12-16-rocksdb-reads-hwcrc/outcome.md`) were known.
The ranges below are informed by them.

## Why

The short run's run phases lasted 0.78 to 1.24 s (1,000,000 operations at
about 1M ops/s). That is too short to trust a p99 or a 10 to 15%
throughput ratio: warm-up, when compactions land, and page-cache state can
dominate a one-second window. All three of its jobs also drew the same CPU
model. Its C result, 0.85x to 0.90x RocksDB's, is the kind of number people
quote, so it should come from long phases before it goes in the README.

## What changes

- **Operations:** 40,000,000 per run phase, in every cell. At the short
  run's fastest rate (1.29M ops/s, RocksDB on C) that is 31 s; at its
  slowest (0.87M ops/s, RocksDB on B) about 46 s.
- **Jobs:** one cell per runner job (`CELLS=B`, `C` or `D`), two jobs per
  cell, six jobs in all. Each job takes about 15 minutes instead of about
  45. Each is a separate draw of runner, so the run may also see more than
  one CPU model.

Everything else is as in the short run's `job.sh`:

- the build, and the LOG check for hardware CRC32C;
- 1,000,000 records of 1000 B, loaded fresh for every run;
- 8 client threads and seed 1;
- an empty L0 at the start of each run phase;
- RocksDB's statistics off and a 256 MiB block cache;
- 6 rounds, both orders;
- per-cell noise floors and the verdict rule (`scripts/h2h_reads_table.py`).

With 40M operations, B writes about 2M updates and D about 2M new records
during the run phase. About 2 GB of new data means flushes and compactions
run inside the timed window in both engines, which the 1-second phases
mostly did not see.

## Predictions

Ranges are of each job's two medians per order.

| #   | Measure                                         | Predicted                                                                                      |
| --- | ----------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| L1  | B ops/s, this engine / RocksDB                  | 0.95 to 1.35                                                                                   |
| L2  | C ops/s                                         | 0.75 to 1.00; "RocksDB faster" on both C jobs                                                  |
| L3  | D ops/s                                         | 0.95 to 1.35                                                                                   |
| L4  | read p99, this engine / RocksDB                 | B 2 to 8, C 6 to 20, D 1.5 to 8; "this engine's read p99 higher" in every cell on every job    |
| L5  | each cell's ratio against the short run's       | within 0.15 of the short run's median ratio in that cell (B 1.216, C 0.872, D 1.223)           |
| L6  | run phase length                                | at least 30 s in every run                                                                     |
| L7  | rate floor, each cell and job                   | under 15%                                                                                      |
| L8  | RocksDB reports hardware CRC32C                 | on every job                                                                                   |

The short run's median ratios in L5 are the medians of its six per-order
medians per cell, from its `scored.json`.

## What the README will say, fixed now

The README's read sentences take this run's figures, with the CPU models
the jobs drew and the run-phase length, and the short run is kept as
superseded. If a verdict differs from the short run's, the README says so
and gives this run's. Any loss stays on the same line as the write win.
