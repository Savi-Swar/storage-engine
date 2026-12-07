# Write path against RocksDB: fillseq and fillrandom

Roadmap targets: 500k writes/s on one node, and write and space
amplification within 20% of RocksDB's on the same machine.

## What runs

`ycsb --workload fillseq` and `ycsb --workload fillrandom`
(`src/bin/ycsb.rs`) load every record once into a fresh database, from
8 writer threads. Then they flush and wait until compaction is idle, and
measure. Last, they read everything back. A full scan must count every
record. Then 1,000 point reads spread over the ids must each return the
value written: every value carries its record id and a CRC-32 of the rest of
the value, so a value that is stale, belongs to another record or is
corrupt fails the run, not only a missing one.

- **fillseq:** keys are `user` followed by the record id as 16 hex digits.
  Threads take ids from one shared counter, so keys reach the engine in
  ascending order, out of order only among the writes in flight at once.
- **fillrandom:** keys are `user` followed by 16 hex digits of a 64-bit hash
  of the id, so they arrive in random order. Each id is written once.
  Unlike `db_bench`'s fillrandom, which draws keys with replacement, nothing
  is overwritten, so all the data written is live.
- **Values:** random bytes, except the first 12, which hold the id and the
  checksum. Neither engine can compress them, and compression is off in
  both. Keys are 20 bytes.

`scripts/fillbench.sh` runs the matrix as timed steps under the bench
protocol (`~/Projects/BENCH-PROTOCOL.md`):

| Value size | Records   | User data |
| ---------- | --------- | --------- |
| 100 B      | 8,000,000 | 960 MB    |
| 1000 B     | 1,000,000 | 1,020 MB  |

Each cell runs for both workloads, both engines and 3 reps. The engine
that goes first alternates from cell to cell and rep to rep.

Every step waits for its gate: memory free 20% or more, the compressor at
4 GB or less, no other process over 50% CPU, and the Mac on AC power with
the battery at `MIN_BATTERY` (default 40%) or more. The compressor cap was
raised to 6 GB for one slot on Dec 7, when other projects' idle servers held
it above 4 GB; that slot ran with the compressor at 4.3 to 6.1 GB and swap
near 3.6 GB, and RocksDB ran up to 2x slower in it than in the slot before
(below). The cap is back at 4 GB. On AC power the Mac
runs at full speed whatever the charge. Each step's sidecar records the
battery level, whether it was charging, and `pmset -g therm` (thermal,
performance and CPU power warning levels) before and after.
`scripts/fillbench_summary.py` writes the medians and ranges to
`summary.json`.

## Settings, matched

| Setting         | This engine                              | RocksDB 8.10.0 (rocksdb crate 0.22.0)                      |
| --------------- | ---------------------------------------- | ---------------------------------------------------------- |
| WAL             | on, one `write(2)` per write group       | on, one write per write group (`manual_wal_flush` off)     |
| Sync            | none (`SyncPolicy::Never`)               | none (`WriteOptions::set_sync(false)`)                     |
| Memtable        | 64 MiB, at most 2 immutable              | 64 MiB write buffer, `max_write_buffer_number` 3           |
| L0 triggers     | compaction 4, slowdown 20, stop 36       | the same                                                   |
| Levels          | base 256 MiB, ×10, 64 MiB files, 7       | the same, static level targets (`dynamic_level_bytes` off) |
| Blocks          | 4 KiB, Bloom 10 bits/key, no compression | the same                                                   |
| Block cache     | 256 MiB                                  | 256 MiB LRU                                                |
| Background work | 1 flush thread, 1 compaction thread      | `max_background_jobs` 2 (1 flush, 1 compaction)            |

Neither engine fsyncs, so both are durable across a process crash only.

## What is reported

- **writes/s:** records divided by the load phase's wall time, as the
  client threads see it. It does not include the flush and compaction
  that follow (`settle_secs`, reported beside it).
- **Write amplification:** bytes the engine wrote (WAL, flushes and
  compaction outputs) up to the end of the settle, divided by user bytes
  (records × (20 + value size)). It comes from the engine's own counters
  and RocksDB's statistics, and it is the figure the README quotes.
  - It includes the settle: the last flush, and every compaction until
    the tree is idle. So each engine pays its full compaction debt for
    the data it was given.
  - `load.write_amplification` stops at the end of the load phase and is
    reported beside it.
  - Beside it, `process_write_amplification` comes from the operating
    system's count of this process's disk writes (macOS
    `proc_pid_rusage`, Linux `/proc/self/io`), taken after a `sync()`.
    It can lag the engine's own count when read: the fill test has seen
    0.80 and 0.86 times it on macOS (Dec 7), so it is a cross-check, and
    the headline write amplification is the engine's own count.
  - `device_write_amplification` counts the whole machine's block-device
    writes (macOS IOBlockStorageDriver, Linux `/proc/diskstats`), so other
    processes add to it. It is a sanity bound, not a result.
- **Space amplification:** bytes in the database directory after the
  settle, divided by user bytes.
- **Gaps:** a throughput gap is called only when both engines have at
  least 3 runs, the same number each, and their ranges do not overlap.
  Otherwise the cell says "not called".
- **Flags:** `scripts/fillbench_summary.py` flags a run, and keeps it,
  when any of these apply:
  - its step missed the quiet gate;
  - it ran without the HARD lock;
  - it failed;
  - swap grew more than 1 GB;
  - it has no slot record.

  It also flags duplicate runs, slot records with no run, and a mix of
  commits.

- **Unsteady runs:** a run whose step lost AC power, or whose thermal or
  performance warning state changed, is flagged and also left out of the
  medians, ranges and gap calls, so it is never a headline number. Each
  engine's `excluded` counts them.

## Results (Dec 7): a loss on every cell

Slot `results/fillbench/2026-12-07T0027Z/` (harness `f0a8396`, the engine
code as merged in PR 51), M4 laptop on AC power, every step at a start load
of 2.5 or less with no background work recorded. Medians, with the range
over runs:

| Workload, value             | this engine writes/s | RocksDB writes/s    | ratio | write amp (this / RocksDB) | space amp (this / RocksDB) | runs each |
| --------------------------- | -------------------- | ------------------- | ----- | -------------------------- | -------------------------- | --------- |
| fillseq, 100 B (8M records) | 347k (343k to 351k)  | 488k (468k to 507k) | 0.71x | 3.34 / 2.13                | 1.11 / 0.97                | 2         |
| fillseq, 1000 B (1M)        | 265k (257k to 273k)  | 420k (398k to 441k) | 0.63x | 3.00 / 2.02                | 1.03 / 1.01                | 2         |
| fillrandom, 100 B (8M)      | 288k (285k to 290k)  | 416k (400k to 432k) | 0.69x | 6.03 / 3.90                | 1.11 / 1.05                | 2         |
| fillrandom, 1000 B (1M)     | 222k                 | 316k                | 0.70x | 4.17 / 3.94                | 1.03 / 1.02                | 1         |

This engine writes at 0.63x to 0.71x RocksDB's rate, and its write
amplification is 1.06x to 1.57x RocksDB's. Where both engines have 2 runs,
the throughput ranges do not overlap. The slot was cut short: the Mac went
off AC power during the 15th step, and the gate before the 16th gave up
after 30 minutes, so each cell has 2 runs, not 3, and fillrandom at 1000 B has 1 (its second
RocksDB run lost AC power during the step and is flagged and left out).
With 2 runs the summary script does not call a gap, so "no overlap" here is
a reading of the ranges, not the script's verdict.

A second slot (`results/fillbench/2026-12-07T0336Z/`, harness `c8eae81`)
ran 6 steps, one run per engine on three cells, with the compressor cap
raised to 6 GB, at 4.3 to 6.1 GB compressed and 3.6 GB of swap. RocksDB's
numbers swung there while this engine's stayed close to the first slot's:
fillseq 100 B 336k against RocksDB's 441k (0.76x), fillseq 1000 B 252k
against 195k (1.29x, RocksDB at under half its first-slot median), and
fillrandom 100 B 275k against 248k (1.11x). Two of the three cells reverse
the first slot's result, which is why a slot under memory pressure is not
used: it is committed as recorded and left out above.

Where the extra writes come from, in bytes written per user byte (WAL,
flush, compaction; from each run's `engine_stats`):

- fillseq: compaction rewrites 1.02x (100 B) and 0.95x (1000 B) of the
  data here, against 0.00x to 0.22x (100 B) and 0.00x (1000 B) for RocksDB.
  By the code and the counters (there is no per-level byte counter):
  `src/compaction.rs` moves a file down without rewriting it (a trivial
  move) only from level 1 and below, so every L0 to L1 compaction merges,
  even when the L0 files overlap nothing; at 100 B, 16 trivial moves match
  the 16 files on L2, and 7 compactions wrote every byte once.
  Since PR 57, an L0 compaction whose files overlap neither one another
  nor any L1 file moves them down unchanged (`tests/trivial_move.rs`).
  Prediction, written before any measurement: fillseq write amplification
  falls from 3.34 to about 2.3 (100 B) and from 3.00 to about 2.05
  (1000 B), and fillrandom barely changes (its L0 files overlap). Not
  measured yet; the next slot on AC power reruns all four cells.
- 100 B values: the WAL writes 1.21x the user bytes (RocksDB 1.05x) and
  flushed tables are 1.11x (RocksDB 0.97x on fillseq, 1.05x on
  fillrandom): per-record overhead.
- fillrandom, 100 B: compaction writes 3.71x the user bytes against
  RocksDB's 1.81x. Not explained yet.

Neither engine stalled writes in any run (stall time 0).

## Limits

- AC power and the thermal state are sampled before and after each step,
  so a dropout that recovers within a step is not seen.

- One laptop SSD with the page cache warm. Neither engine fsyncs, so
  writes/s measures the engine and the page cache more than the device.
- Results from one machine are relative, not absolute.
- One thread count (8) and two value sizes.
- The load's wall time includes the client building each value (random
  bytes and a CRC-32 of them), the same work for both engines.
- `fillrandom` never overwrites, so it has no garbage for compaction to
  drop, and space amplification shows only table overhead and levels
  waiting to merge.
- If `scripts/fillbench.sh` is killed with SIGKILL, it leaves its HARD lock
  line behind, and nothing expires it. It removes the line on any other
  exit.
