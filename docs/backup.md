# Backup and restore

Roadmap row (Sep to Nov): "Backup, restore, online schema change", metric
"backup and restore of 1TB under 30 minutes".

## What a backup is

An engine's state is its live SSTables plus the MANIFEST that lists them
(and the WAL for anything not yet flushed). SSTables are immutable, so a
point-in-time copy needs only: flush the memtables, list the live tables,
and keep compaction from deleting them until they are copied.

`Db::checkpoint(dest)`:

1. takes the writer lock (writers queue), rotates the active memtable and
   waits until every memtable is an L0 table;
2. pins the current `Version` (a table is deleted only when the last
   version holding it drops) and writes a MANIFEST for exactly that
   version into `dest`, with the shard bounds and the last sequence;
3. releases the writer lock and returns the pin.

Writers are blocked only for the flush; the copying happens afterwards
while the engine serves reads and writes. On the same file system the
tables can simply be hard-linked (`Checkpoint::link_into`), which is how a
split already shares files between two shards.

`backup::backup(db, dest, threads)` copies the pinned tables into
`dest/data` on several threads, computing a CRC32 of every file as it is
written and syncing it, then writes `dest/backup.json` (every file's name,
size and CRC, and the checkpoint's last sequence) through a temp file and
rename, and syncs the directory. A backup directory without
`backup.json` is incomplete by construction.

`backup::restore(backup, dest, threads)` copies every file into an absent
or empty directory, recomputing each CRC on the way and failing on the
first mismatch, size difference or missing file; `dest` then opens with
`Db::open`. `backup::verify` recomputes the CRCs in place.

A restore is all or nothing to `Db::open`. It first creates `dest` holding a
`RESTORING` marker: the marker is written and synced in a sibling
directory (`.<name>.restoring`), which is then renamed to `dest`, so `dest`
never exists without it. It copies the tables and the MANIFEST, syncs the
directory, and only then removes the marker. `Db::open` refuses a directory
with the marker before touching it. Before Dec 23 there was no marker, and a
restore killed partway could open: before the MANIFEST was copied, as a new
empty database (which also deleted the copied tables as unreferenced), and
after it, as a database whose MANIFEST named tables that were missing or cut
short. A sibling left by a kill before the rename makes the next restore
refuse, naming it.

## Guarantees and their tests (`tests/backup.rs`)

- Point in time under concurrent writes: one writer writes keys in order
  while the backup runs; the restored engine holds a gap-free prefix that
  includes every key acknowledged before the backup started.
- A flipped byte in any table, or a missing `backup.json`, makes restore
  fail with the file's name.
- Backup and restore refuse non-empty targets; a restored copy is
  independent of the source.
- A restore stopped at any step, as a killed process stops, leaves a
  directory that `Db::open` refuses, twice in a row and without changing
  it; only a finished restore opens, with every key
  (`tests/backup_interrupted.rs`). The stop points are the start, half of
  each file (written, not synced), each whole file and the directory sync.
  This models a process kill, not a power loss: what reached the page cache
  survives it.

## Measuring the target

`backup bench --db <dir> --work <scratch>` backs up an existing engine
directory, verifies, restores, opens the copy and checks its key count
against the source, and records throughput and a projection to 1 TiB in
`results/backup/`. The largest engine directory this machine can hold
next to two copies of itself is far below 1 TB (about 270 GB free), so the
1 TB figure is a projection from measured throughput, not a run.

The Dec 4 runs (three, on a 29.3 GiB directory) are in the README, section
"Benchmark slot of Dec 4", with the records in `results/backup/`: the
median projection misses the 30-minute target, and throughput fell from
run to run on the same SSD.

## Not yet done

- Cluster backup: a consistent backup of a replicated, sharded store
  needs every shard checkpointed at a known Raft index (a `Checkpoint`
  log entry applied by every replica, so any replica can serve it) and the
  shard map saved with it. Today each shard's engine can be backed up on
  its own.
- Incremental backups (copy only tables not in the previous backup; the
  file numbers make this a set difference).
- Backing up to object storage: a paid service, out of scope.
