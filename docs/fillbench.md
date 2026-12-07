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
6 GB or less, no other process over 50% CPU, and the Mac on AC power with
the battery at `MIN_BATTERY` (default 40%) or more. The compressor cap was
4 GB until other projects' idle servers kept it at 4.2-5.3 GB with memory
58% free (Dec 7); each sidecar records the value. On AC power the Mac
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

## Limits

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
