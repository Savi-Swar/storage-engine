# Design: an LSM-tree storage engine for time-series and key-value data

Status: v0.1, December 2026. Covers the Dec-to-Feb quarter in detail and the
three later quarters in one paragraph each so that nothing built now blocks them.
Since then the later quarters' replication, MVCC, sharding and SQL have
been built; their designs and deviations are in `docs/`, and the README's
status table is the current state. Where this document says "out of
scope", read "designed in docs/".

## 1. Problem

Two systems in this portfolio need a store: the exchange engine emits a tick
stream (small, append-mostly, time-ordered keys) and the search engine needs
a key-value backing store for postings and documents (point lookups, some
range scans). Off-the-shelf answers exist (RocksDB, LevelDB, LMDB). The point
of this project is to build the engine from scratch, measure it against
RocksDB on the same machine with the same harness, and then grow it into a
replicated, sharded, transactional database over four quarters.

The quarter's claim, if it holds: a single-node log-structured merge (LSM)
tree written from scratch in Rust that is within 2x of RocksDB on every YCSB
core workload (A to F), sustains 500k writes/s on one node, serves point
reads at p99 under 1 ms, and scans 1M rows in under 500 ms.

## 2. Language

Rust (stable, 2021 edition). Reasons, in order:

1. A storage engine is exactly where memory-safety bugs hide: iterator
   invalidation across compactions, block cache lifetime, concurrent
   memtable access. Rust makes those compile errors instead of fuzz findings.
2. `cargo test`, `cargo clippy`, `cargo fmt` and GitHub Actions give tests
   and CI from the first commit with no build-system work.
3. The RocksDB baseline is a one-line dependency (the `rocksdb` crate), so
   both engines run inside one benchmark binary behind one trait, with the
   same key generator, the same threads and the same histograms. A C++ build
   would need CMake plus a brewed RocksDB and a second harness.

The cost is that C++ is the Bigtable/Spanner house language. The on-disk
format, the compaction algorithm and the measurements are language-neutral;
that is what the interview conversation is about.

## 3. Data model

Byte-string keys and values. Keys are ordered bytewise (memcmp). Time-series
rows are encoded by the caller as `series_id (8 bytes, big-endian) ||
timestamp (8 bytes, big-endian)` so that a series is one contiguous key range
and a time range is one scan. The engine has no schema in this quarter.

Internally every user key becomes an *internal key*:

```
internal_key = user_key || seq (7 bytes, big-endian) || kind (1 byte)
kind: 0x01 = Put, 0x00 = Delete (tombstone)
```

Internal ordering is user key ascending, then sequence descending, so the
newest version of a key sorts first. Sequence numbers are 56-bit, assigned
by the single write path, and never reused.

## 4. On-disk layout

A database is a directory:

```
<db>/
  MANIFEST            current version: live SSTables per level, next file
                      number, last sequence number. Written whole to a temp
                      file, fsynced, renamed over the old one.
  LOCK                flock'd for the lifetime of the open handle.
  000012.log          write-ahead log for the active memtable
  000011.log          WAL for an immutable memtable not yet flushed (rare)
  000007.sst          SSTables, named by file number
  ...
```

### 4.1 SSTable

```
+--------------------------+
| data block 0             |   entries sorted by internal key
| data block 1             |
| ...                      |
| data block N-1           |
+--------------------------+
| filter block             |   one Bloom filter over all user keys in the table
+--------------------------+
| index block              |   one entry per data block:
|                          |     key = last internal key in block
|                          |     value = BlockHandle(offset u64, len u32)
+--------------------------+
| footer (48 bytes)        |   filter handle, index block handle,
|                          |   num_entries u64, smallest/largest key lengths
|                          |   are in MANIFEST not here, format version u32,
|                          |   magic 0x4c534d5f54424c31 ("LSM_TBL1")
+--------------------------+
```

**Data block.** Target 4 KiB uncompressed (tunable). Entries are
`varint(key_len) varint(val_len) key val`. Every 16th entry is a *restart
point*; the block trailer lists restart offsets so a lookup is a binary
search over restart points followed by a linear scan of at most 16 entries.
Prefix compression between restarts is deliberately left out this quarter
(it saves bytes on YCSB's `user1234567` keys but complicates the reader;
it is a Q2 knob once write amplification is measured).

**Block trailer.** `compression (1 byte) || crc32c (4 bytes)` over the block
payload and the compression byte. Compression is `0` none or `1` LZ4 frame.
Every block read verifies the checksum before use; a mismatch is a
`Corruption` error, never silent.

**Filter block.** A Bloom filter over every user key in the table, 10 bits
per key, k = 7 probes, double hashing (Kirsch-Mitzenmacher) over one 64-bit
hash. False-positive rate about 1%. One filter per table rather than per
block, because a point read first asks the filter whether to open the table
at all; per-block filters are a Q2 experiment.

**Index block.** Same encoding as a data block, no restarts needed, one
entry per data block. Read fully into memory when the table is opened and
kept alive with the table handle.

### 4.2 Write-ahead log

One file per memtable. Records are:

```
crc32c u32 | len u32 | seq u64 | kind u8 | key_len u32 | key | val_len u32 | val
```

Batches share one `seq` base and are written as one `write(2)`. `fsync`
policy is a knob: `Always` (fsync every batch; durable across power loss),
`Never` (OS page cache only; durable across process crash, not power loss).
YCSB is run with `Never`, matching RocksDB's default `sync=false`, and the
README says so. Recovery reads records until EOF or the first checksum
failure, truncates there, and replays into a fresh memtable.

A batch of several keys is several records, so "one `write(2)`" does not
make it all-or-nothing: power loss, or a disk that fills part way, can
leave a prefix of the write that ends between two of its records, with
every record in the file whole. Until Dec 24 recovery replayed those
records and part of a batch came back. Since then every record of a
batch except its last has the top bit of `kind` set ("more of this batch
follows"), and recovery drops the records of a batch whose last record
the log does not hold. A single put is a batch of one and is written as
before, so older logs replay unchanged; a binary from before the change
stops replay at the first batch of two or more records, so a database
written by the new code should not be opened by an older build. A write
or sync that fails has its bytes cut back off the file before anything
else is appended. If that cut fails the writer refuses further writes
and the database starts no new log until it is reopened: a new log would
take writes that reuse the sequence numbers of whatever the failed write
left in the old one. A `flush` with data in the memtable fails for that
reason. With an empty memtable there is nothing to move to a new log, so
`flush` and a checkpoint return without error; no log is started, and
the checkpoint does not hold the failed write. What the failed write
left may include whole batches, and a reopen replays those though their
callers were told the write failed, so a failed write's outcome is not
known until the reopen (`src/wal.rs`, `tests/wal_batch_atomic.rs`,
`db::wal_failure_tests`).

### 4.3 MANIFEST

A JSON document (small, human-readable, easy to debug) listing, per level,
`{file_number, size, smallest_key, largest_key, num_entries}` plus
`next_file_number`, `last_sequence`, and `log_number` (WALs older than this
are garbage). Replaced atomically via temp-file + fsync + rename. On open, any
`.sst` or `.log` not referenced is deleted. A log-of-edits manifest (what
RocksDB does) only matters once the file count makes rewrites expensive;
that is far beyond this quarter's data sizes and is noted as a knob.

## 5. Write path

```
put(key, val)
  -> lock write mutex
  -> seq = last_seq + 1
  -> WAL.append(record); fsync if policy == Always
  -> memtable.insert(internal_key, val)
  -> if memtable.bytes >= memtable_size (default 64 MiB):
       rotate: memtable becomes immutable, open new WAL, wake flush thread
  -> unlock
```

**Group commit.** A writer that finds other writers queued parks on a
condition variable; the first in the queue becomes leader, waits for the
previous group's leader to release the WAL, then takes everyone queued so
far and commits them with one `write(2)` and one pass of memtable inserts.
A profile of the single-writer path showed the WAL syscall as the largest
share of the time (the profile itself was not kept), so sharing it is
where the multi-threaded write throughput comes from. Mean group size is reported as
`writes / group_commits` in the engine stats.

**Memtable** is a skiplist (max height 12, p = 1/4) with arena allocation.
Single writer (the write mutex), many lock-free readers: forward pointers
are atomics written with release and read with acquire, the LevelDB
discipline. Nodes hold the internal key and value inline.

A write group's keys go in together (`MemTable::insert_many`). The leader
links up to 8 at a time with their searches run in step, each key asking
for its next node a round before it reads it, so one group's cache misses
overlap. A writer of 4 keys or fewer also searches for its own keys before
it queues (`MemTable::hint`: the last node before the key at every
level), as any reader may; the leader links a hinted key from there,
stepping forward past whatever landed since, with no search of its own. A
hint is only a starting point: nodes are never removed, so a stale one
costs a few steps, and one made for an earlier memtable is ignored. The
list is the one `insert` would build, node heights included. Measured in
`results/fillbench/2026-12-24-fill-500k-retry/`.

**Flush** runs on a background thread: iterate the immutable memtable in
order, stream into an SSTable writer, fsync the file, add it to L0 in the
MANIFEST, drop the memtable, delete its WAL. Writers block only if two
immutable memtables are already waiting (back-pressure instead of unbounded
memory).

## 6. Read path

```
get(key)
  -> snapshot = current version (Arc clone; lock held for nanoseconds)
  -> search active memtable, then immutable memtables (newest first)
  -> L0: every file, newest first, whose [smallest, largest] contains key
  -> L1..Ln: binary search the level's sorted file list for the one file
     that can contain key
  -> per file: bloom.may_contain(key)? if no, skip
     -> index block: binary search for the first block whose last key >= key
     -> block cache lookup (file_number, offset); on miss read + verify crc
     -> binary search restart points, linear scan to key
  -> first hit wins (newest); a tombstone hit returns NotFound
```

**Block cache.** Sharded LRU keyed by `(file_number, block_offset)` holding
uncompressed blocks, default 256 MiB, 16 shards. Index blocks and filters
are pinned with the table handle and do not count against it, so they grow
with the number of open tables. Table handles live in an LRU (default 1000
open files), per engine.

**When a table goes away.** Every version that holds a table shares one owner
of its file, and a table is opened by number only while that owner is held: by
a version, an iterator, a checkpoint or a running compaction. When compaction
has dropped the table and the last holder lets go, its handle leaves the LRU
and the file is unlinked. A trivial move keeps the owner. Until Jan 1, 2027
neither held: handles of deleted tables stayed in the LRU, and a move made a
second owner that could unlink a file an older iterator still needed.

**Range scan** is a merging iterator (binary heap) over: the memtables, each
L0 file, and one concatenating iterator per deeper level. The merge yields
internal keys in order; a wrapper collapses versions of the same user key,
keeps the newest, and skips tombstones. Scans do not use the bloom filter.

## 7. Leveled compaction

Levels L0..L6. L0 holds flushed memtables as-is (files overlap). L1 and
deeper hold non-overlapping sorted runs. Defaults mirror RocksDB's so the
comparison is like for like:

| Knob | Default | Effect |
|---|---|---|
| `memtable_size` | 64 MiB | write batching vs recovery time |
| `l0_compaction_trigger` | 4 files | L0 read cost vs compaction frequency |
| `l0_slowdown` / `l0_stop` | 20 / 36 files | back-pressure on writers |
| `level_base_size` (L1) | 256 MiB | how fast the tree deepens |
| `level_size_multiplier` | 10 | fan-out; write amp per level ~ multiplier |
| `target_file_size` | 64 MiB | compaction granularity |
| `block_size` | 4 KiB | read amp per block vs index size |
| `bloom_bits_per_key` | 10 | FP rate vs filter size |
| `compression` | none | CPU vs space amp (LZ4 available) |
| `block_cache_size` | 256 MiB | read hit rate |

**Picking.** A score per level: L0 is `files / l0_compaction_trigger`;
Ln is `bytes / target_bytes(n)`. The highest score above 1.0 wins.
For L0 the compaction takes all L0 files plus every overlapping L1 file.
For Ln it takes one file (round-robin by key so the whole level is swept
over time, the LevelDB trick) plus every overlapping file in Ln+1.

**Merging.** A k-way merge over the inputs. For each user key only the
newest version is kept. A tombstone is dropped when no deeper level has a
file whose range contains the key (otherwise it must survive to shadow
older versions). Output is cut at `target_file_size`, each output file is
fsynced, then one MANIFEST write installs the new version and the inputs
are deleted. Readers holding the old version keep their files alive through
the `Arc`; deletion is deferred until the last reference drops.

**Why leveled.** Space amplification is bounded near 1.1x (the bottom level
holds ~90% of the data with no duplicates) and read amplification is one
file per level, which is what a point-read p99 target wants. The cost is
write amplification of roughly `multiplier` per level, so about 10x per
level crossed. Tiered compaction trades the other way; it is the obvious Q2
experiment for the append-mostly tick stream, and the MANIFEST already
tolerates overlapping files at any level so switching is a picker change.

## 8. Later quarters (so the design does not paint itself in)

**Raft replication (Mar to May).** The WAL record format already carries a
monotonic sequence number and self-delimiting, checksummed records; it
becomes the Raft log entry payload. The engine exposes `apply(batch)` from
the state machine and `snapshot()` which is just the current MANIFEST plus
hard links to its SSTables (immutable files make snapshot transfer a file
copy). Nothing in the read path assumes a single writer process, only the
write mutex does, and that is where the Raft leader's apply loop sits.

**Range sharding (Mar to May).** A shard is a key range owned by one Raft
group, backed by one engine directory. Splitting a shard at key K means
writing two MANIFESTs that reference the same SSTable files with narrowed
`[smallest, largest]` bounds; no data moves until the next compaction, which
drops out-of-range keys. That is why file bounds live in the MANIFEST and
compaction already filters by the version's bounds.

**MVCC and snapshot isolation (Jun to Aug).** The internal key already has a
56-bit sequence number per version and reads already search "newest version
with seq <= snapshot". Snapshot isolation is: a transaction reads at a
pinned sequence, buffers writes, and at commit checks that no key in its
write set has a version newer than its snapshot. Compaction must keep every
version newer than the oldest live snapshot, so the compactor takes an
`oldest_snapshot_seq` instead of always collapsing to the newest. The
columnar time-series path will be a second table format selected per key
range; the footer's format-version field exists for that.

## 9. Benchmark methodology

**Machine.** Apple M4 (4 performance + 6 efficiency cores), 16 GiB RAM,
internal Apple Fabric NVMe SSD, APFS, macOS 27.2. Rust 1.100 release build.
RocksDB via the `rocksdb` crate (compiled from source with the same compiler
flags, same process, same harness).

**Harness.** One binary, `ycsb`, with a `KvStore` trait implemented by this
engine and by RocksDB. Per run: fresh directory, load phase of N records
(default 1M, 20-byte keys `user<zero-padded int>`, 1000-byte values), then the
workload phase of N operations across T threads (default 8). Both engines
run with `sync=false`, compression off, 64 MiB memtable, 256 MiB block cache.
Workloads follow the YCSB core spec:

| Workload | Mix | Key distribution |
|---|---|---|
| A | 50% read, 50% update | Zipfian (theta 0.99) |
| B | 95% read, 5% update | Zipfian |
| C | 100% read | Zipfian |
| D | 95% read, 5% insert | Latest |
| E | 95% scan (1 to 100 rows, uniform), 5% insert | Zipfian |
| F | 50% read, 50% read-modify-write | Zipfian |

**Reported per workload per engine:** throughput (ops/s), p50, p99, p99.9
latency from an HDR histogram with 3 significant digits, space
amplification (`du` of the directory / logical bytes live), write
amplification (bytes written to WAL + SSTables / logical bytes written,
from engine counters and RocksDB statistics).

**Noise floor.** Each (engine, workload) cell is run 3 times from a fresh
load; the table reports the median and the spread `(max - min) / median`.
A gap is reported as "within noise", not as a win or loss, when the two
engines' ranges (min to max over the runs) overlap on that workload. (Until
Dec 4 the rule compared every gap with one floor, RocksDB's largest spread
on any workload; that hid C's gap, whose ranges are far apart.) Results are written as JSON to
`results/<date>/` by the script that produces the README table; the README
number is never typed by hand.

**Targets this quarter (from the roadmap):** 500k writes/s single node;
point-read p99 under 1 ms; 1M-row range scan under 500 ms; YCSB A to F
within 2x of RocksDB; 1B tick rows ingested with bytes/row and compression
ratio reported. Where each stands, measured, is the README's status table
(Dec 3: YCSB, point-read p99, the scan and the 1B tick rows met; write
throughput not met).

## 10. Risks

- **Compaction stalls dominate tail latency.** One background thread cannot
  keep up at 500k writes/s of 1 KiB values (500 MB/s of flush plus 10x
  compaction). Mitigation: measure first; then multiple compaction threads,
  then rate limiting. Reported as p99.9 either way.
- **RocksDB is 10 years of tuning.** A 2x gap on E (scans) and F (RMW) is
  plausible on the first pass. The deliverable is the honest number and the
  explanation per cell, then tuning.
- **macOS fsync.** `fsync(2)` on macOS does not flush the drive cache
  (`F_FULLFSYNC` does). The `Always` policy uses `F_FULLFSYNC`; the
  benchmark uses `Never`. Durability claims are stated per policy.
- **16 GiB of RAM.** A 1M x 1 KiB dataset is 1 GiB and fits in page cache,
  so YCSB here measures the engine, not the disk. That is stated; a
  larger-than-memory run is a Q2 item.

## 11. Out of scope this quarter

Column families, transactions, snapshots exposed to users, TTL, prefix
compression, per-block bloom filters, tiered compaction, direct I/O,
io_uring, a network API, replication, sharding, compression tuning beyond
on/off, and anything multi-process.

## 12. Why deterministic simulation of the whole server comes next

**The case (Dec 4 2026).** The 50 h transactional campaign (Actions run
47379305915) found one snapshot-isolation anomaly in its first 29 ten-minute
chunks: chunk seed 591500001 read a stale balance, and the bank total ended
at 814 against 800 (`docs/incident-2026-12-04-stale-timestamp.md`). Two
server defects could each hand a client an already-issued timestamp; both
are fixed, but which one fired is not known. Run 47390563045 then ran the
same seed on the same commit 24 times (8 jobs x 3 attempts, node logs kept).
All 24 were clean (`results/evidence/repro/txn-591500001.json`).

**Why the seed did not replay it.** The `jepsen` seed fixes the order of the
faults: every replay ran the same kill, pause, partition and stall events in
the same order as the failing chunk. It does not fix their timing or
anything else. Event times drifted from the original by a median of 0.2 to
4.9 s per replay, up to 6.3 s, and the replays ended with 372 to 380 events
against the original's 376. Underneath, the client threads, the server's
threads, TCP delivery, fsync latency, the oracle's wall clock (`tso_alloc`
takes `now_ms`) and the request-id base (wall-clock nanoseconds per
incarnation) all vary from run to run. A bug that shows once in 29 chunks
depends on an interleaving the seed does not pin down, so it cannot be
replayed, and the node logs of the time held only role changes.

**What exists.** `tests/raft_sim.rs` already simulates Raft deterministically
(one seeded RNG, virtual time, a network that owns every message;
`docs/jepsen.md`, layer 1). It covers the protocol, not the server around
it: request routing by id, forwarding, ReadIndex reads, snapshots of the
engine, the timestamp oracle and the 2PC client. The anomaly lived in that
layer.

**Next: the whole server under simulation.** Run every replica's server
loop, the clients and the nemesis on one thread under one seeded scheduler,
behind three seams:

- *Clock*: ticks, the oracle's `now_ms` and the request-id base come from
  virtual time.
- *Network*: `Peers` and the client transport deliver through a simulated
  network that owns, delays, drops, duplicates and reorders messages.
- *Disk*: `FileStorage` and the engine write through a simulated file
  system that can lose unsynced writes on a crash and stall fsync.

Then a failing seed is a failing test that replays exactly, the checker
(`src/si_check.rs`) runs on every simulated history, and the search over
seeds runs as fast as one core can simulate instead of one chunk per 10
minutes of wall-clock time.

**Until then.** Each shard replica keeps a trace ring (`rkv server --trace-mb`,
`src/replicated/trace.rs`): what every applied entry did and which client
its proposer answered, every served read with its index, snapshot installs
with the oracle's value, and role changes. A restart keeps the killed
incarnation's last lines. The campaign uploads every node's ring with any
chunk the checker flags, so the next anomaly can be diagnosed even though it
cannot be replayed.
