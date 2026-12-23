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

A restore is all or nothing to `Db::open`: the target holds a `RESTORING`
marker before anything else of the restore is in it, the tables and the
MANIFEST are copied and synced, the directory is synced, and only then is
the marker removed. `Db::open` refuses a directory with the marker before
touching it.

- **An existing empty directory** (a symlink to one is followed, as before)
  gets the marker created in place, so it keeps its mode, owner and mount;
  until the marker exists it is as the caller left it. If other files
  appear in it before the marker is written, the marker is removed and the
  restore refused. A non-empty one is refused before anything is touched:
  empty it or delete it (it may be a mount point, which only emptying
  keeps), then restore again. A plain file is refused as not a directory.
- **An absent target** is created already marked: the marker is written and
  synced in a sibling directory, `.<name>.restoring`, which is then renamed
  to the target, so the target never exists without it. A sibling left by a
  kill makes the next restore refuse, naming it; one left by an error
  (the rename failing, say, because another process created the target) is
  removed, and the error names the paths. A symlink that does not resolve
  (to nothing, or a loop) is refused, with the system's reason.

Nothing else may write to the target while a restore runs. The checks
above catch another writer that arrives before the marker, or another
restore marking the same target (the marker is created only if absent),
but not one that writes among the copied files afterwards.

Before Dec 23 there was no marker, and a restore killed partway could open:
before the MANIFEST was copied, as a new empty database (which also deleted
the copied tables as unreferenced), and after it, as a database whose
MANIFEST named tables that were missing or cut short.

## Guarantees and their tests (`tests/backup.rs`)

- Point in time under concurrent writes: one writer writes keys in order
  while the backup runs; the restored engine holds a gap-free prefix that
  includes every key acknowledged before the backup started.
- A flipped byte in any table, or a missing `backup.json`, makes restore
  fail with the file's name.
- Backup and restore refuse non-empty targets; a restored copy is
  independent of the source.
- A restore stopped at any step, as a killed process stops, leaves either
  no target (with the sibling, which makes the next restore refuse by
  name) or a target holding the marker and exactly the files copied so far,
  which `Db::open` refuses, naming the unfinished restore, twice in a row
  and without changing it; only a finished restore opens, with every key
  (`tests/backup_interrupted.rs`, into an absent target and into an empty
  directory). The stop points are marking the target (after the sibling is
  created and after its rename; or once the marker file exists), the start
  of the copy, half of each file (written, not synced), each whole file
  and the directory sync. This models a process kill, not a power loss:
  what reached the page cache survives it, so the syncs (of each file, the
  sibling, the target and its parent) are for power loss and are not
  tested.
- A refused or failed restore leaves no sibling and leaves a non-empty
  target as it was; an existing directory keeps its mode.

## Measuring the target

`backup bench --db <dir> --work <scratch>` backs up an existing engine
directory, verifies, restores, opens the copy and checks its key count
against the source, and records throughput and a projection to 1 TiB in
`results/backup/`. The largest engine directory this machine can hold
next to two copies of itself is far below 1 TB (about 270 GB was free when
the Dec 4 runs were planned; 40 GiB on Dec 23), so the
1 TB figure is a projection from measured throughput, not a run.

The Dec 4 runs (three, on a 29.3 GiB directory) are in the README, section
"Benchmark slot of Dec 4", with the records in `results/backup/`: the
median projection misses the 30-minute target. Backup throughput fell from
run to run on the same SSD (594, 334, 297 MiB/s); restore did not (503, 323,
338 MiB/s).

Two limits of those runs. The key-count comparison is coarse: rows are stored
in chunks, so the 3B-row directory holds 183,168 keys (the records' `keys`),
and the per-file CRC32s carry the integrity claim. And the README row names
1 TB while the projection is to 1 TiB (2^40 bytes, about 10% more), the
stricter of the two.

## Not yet done

- Cluster backup: a consistent backup of a replicated, sharded store
  needs every shard checkpointed at a known Raft index (a `Checkpoint`
  log entry applied by every replica, so any replica can serve it) and the
  shard map saved with it. Today each shard's engine can be backed up on
  its own.
- Incremental backups (copy only tables not in the previous backup; the
  file numbers make this a set difference).
- Backing up to object storage: a paid service, out of scope.
