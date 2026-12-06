# Write path against RocksDB: fillseq and fillrandom

Roadmap targets: 500k writes/s on one node, and write and space
amplification within 20% of RocksDB's on the same machine.

## What runs

`ycsb --workload fillseq` and `ycsb --workload fillrandom`
(`src/bin/ycsb.rs`) load every record once into a fresh database, from
8 writer threads. Then they flush and wait until compaction is idle, and
measure. Last, they read everything back: a full scan must count every
record, and 1,000 point reads spread over the ids must each return a value
of the right length. A run that loses a record fails.

- **fillseq:** keys are `user` followed by the record id as 16 hex digits.
  Threads take ids from one shared counter, so keys reach the engine in
  ascending order, out of order only among the writes in flight at once.
- **fillrandom:** keys are `user` followed by 16 hex digits of a 64-bit hash
  of the id, so they arrive in random order. Each id is written once.
  Unlike `db_bench`'s fillrandom, which draws keys with replacement, nothing
  is overwritten, so all the data written is live.
- **Values:** random bytes, so neither engine can compress them, and
  compression is off in both. Keys are 20 bytes.

`scripts/fillbench.sh` runs the matrix as timed steps under the bench
protocol (`~/Projects/BENCH-PROTOCOL.md`):

| Value size | Records   | User data |
| ---------- | --------- | --------- |
| 100 B      | 8,000,000 | 960 MB    |
| 1000 B     | 1,000,000 | 1,020 MB  |

Each cell runs for both workloads, both engines and 3 reps. The engine
that goes first alternates from cell to cell and rep to rep.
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
  and RocksDB's statistics, and it is the headline figure.
  - Beside it, `process_write_amplification` comes from the operating
    system's count of this process's disk writes (macOS
    `proc_pid_rusage`, Linux `/proc/self/io`), taken after a `sync()`.
  - `device_write_amplification` counts the whole machine's block-device
    writes (macOS IOBlockStorageDriver, Linux `/proc/diskstats`), so other
    processes add to it. It is a sanity bound, not a result.
- **Space amplification:** bytes in the database directory after the
  settle, divided by user bytes.
- **Gaps:** a throughput gap is called only when the two engines' ranges
  over their 3 runs do not overlap.

## Limits

- One laptop SSD with the page cache warm. Neither engine fsyncs, so
  writes/s measures the engine and the page cache more than the device.
- Results from one machine are relative, not absolute.
- One thread count (8) and two value sizes.
- `fillrandom` never overwrites, so it has no garbage for compaction to
  drop, and space amplification shows only table overhead and levels
  waiting to merge.
