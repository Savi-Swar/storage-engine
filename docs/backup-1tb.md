# Backup and restore of 1 TB under 30 minutes: design note (unscored)

> Dated working record (written 2026-12-23), not a current claim: its figures describe that date and are not kept current.

Roadmap row (README.md line 80): "Backup and restore of 1TB under 30
minutes", status "not met; 1 TB not run". This note says what the row
means, whether it can be measured on the machines this project has, and
what a later frozen prediction would measure. Nothing in it is a scored
result. Every figure is tied to a file or a code line; anything not
measured says so. Code lines in sections 1 to 6 and 9 are at `51a4257`
(main before this branch); section 8 cites this branch.

## 1. What the row means

- **Data:** an engine directory of 1 TB of live SSTables plus its
  MANIFEST: what `backup::backup` copies (src/backup.rs:153-199).
- **Backup:** a point-in-time copy to _another place_, verified by CRC,
  that `restore` can bring back on its own. A hard link
  (`Checkpoint::link_into`, src/db.rs:1763-1768), an APFS clone, or a
  reflinked `copy_file_range` on XFS or btrfs shares blocks with the
  source. Lose that volume and both copies are gone. None of them is a
  backup of 1 TB, and none can count for this row.
- **Restore:** every file copied back into an empty directory, every CRC
  recomputed and checked, and the result opens with `Db::open`
  (src/backup.rs:247-265).
- **30 minutes:** read here as backup under 30 min _and_ restore under
  30 min, each timed alone. This is the reading the existing record uses:
  `backup bench` projects each phase separately
  (src/bin/backup.rs:173-176). The stricter reading, backup plus restore
  inside 30 min together, needs twice the rate (section 2). A prediction
  must name its reading before it runs.
- **1 TB or 1 TiB:** the row says 1TB. The bench projects to 1 TiB
  (`tib = 1 << 40`, src/bin/backup.rs:165), which is 10% more data and
  the stricter target. This note keeps 1 TiB.

## 2. The arithmetic

| Target                                     | Rate needed                                    |
| ------------------------------------------ | ---------------------------------------------- |
| 1 TiB in 1,800 s, one phase                | 2^40 / 1800 / 2^20 = **582.5 MiB/s** sustained |
| 1 TB (10^12 bytes) in 1,800 s, one phase   | 529.8 MiB/s (555.6 MB/s)                       |
| 1 TiB backup + restore together in 1,800 s | 1,165.1 MiB/s                                  |

A copy on one device moves every byte twice through that device: at
582.5 MiB/s of backup, the SSD reads 582.5 MiB/s and writes
582.5 MiB/s at the same time.

The Dec 4 records (results/backup/, 31,458,601,200 bytes = 29.3 GiB in
470 files, 66.9 MB per file on average), in the order they ran
(timestamps 1796402935, 1796403149, 1796403370):

| Run                     | Record                                  | Backup MiB/s | x needed | Restore MiB/s | x needed |
| ----------------------- | --------------------------------------- | ------------ | -------- | ------------- | -------- |
| 1 (excluded: load 8.73) | results/backup/excluded/1796402935.json | 594.0        | 0.98     | 503.5         | 1.16     |
| 2                       | results/backup/1796403149.json          | 334.0        | 1.74     | 323.5         | 1.80     |
| 3                       | results/backup/1796403370.json          | 297.2        | 1.96     | 337.6         | 1.73     |

"x needed" is 582.5 divided by the measured rate. The two runs the README
uses need 1.73x to 1.96x their measured throughput. The first run, on
the busiest machine, was the fastest; section 4 explains why run order
matters.

## 3. Feasibility: can 1 TB be measured here?

**No.** Not on any machine this project can use for free.

- **Footprint.** A backup holds the source and the backup at once: 2 TiB
  of disk for a 1 TiB source. The current `backup bench` keeps the
  source, the backup and the restored copy until the end
  (src/bin/backup.rs:143-160), so it needs 3 TiB. A bench that deletes
  the source after the backup peaks at 2 TiB, the most the method can
  save.
- **Free GitHub hosted runner** (control's figures, not measured in this
  lane): about 14 GB free by default and about 70 to 90 GB after
  cleanup. At 2x footprint that holds a source of at most 35 to 45 GB,
  3.2% to 4.1% of 1 TiB (1,099.5 GB). At the current bench's 3x it is 23
  to 30 GB. A single free runner cannot hold 1 TB, let alone two copies.
- **Two runners** do not help. A backup to another runner's disk goes
  over the network, which is a different metric, and free runners share
  no storage.
- **The laptop** is off limits for heavy disk work. It also no longer
  has room: `df -h` today shows 40 GiB free of 460 GiB (Dec 4, about 270
  GB, docs/backup.md). It has 16 GiB of RAM (`sysctl hw.memsize` =
  17179869184).
- **Paid storage or new accounts** are out of scope.

So the row stays **not measured: no machine here holds 1 TiB, let alone
the 2 TiB a copy needs**, in the same form as the README's "10-node
cluster at 5M writes/s" row (README.md line 77).

**The largest honest stand-in** is a runner-scale measurement. Each phase
(read, CRC, write, sync) is timed at the largest size that fits, and the
plain-copy ceiling of the same device is timed in the same window
(section 7). The result is a projection to 1 TiB, labelled as one, never
a pass. On one volume of 70 to 90 GB free, the current bench (source, backup and
restored copy on disk at once, section 7) allows a source of about 21 to
28 GB, below the 29.3 GiB already run on the laptop; a bench that
deletes the source after the backup would allow about 35 to 40 GB. A run of 50
to 70 GB is possible only if the runner has a second volume to hold the
backup. Whether the current runner image mounts one is not checked
(section 7). A projection from a few percent of the target to all of it
assumes the rate holds for 30 minutes, and section 4 shows that on Dec 4
it did not hold across three runs.

## 4. Why the Dec 4 projection is weak

1. **Same device on both sides.** The source, the backup and the
   restored copy all sat on the laptop's one SSD (README.md lines
   324-340). Every byte was read and written on that device at once.
   How a same-device copy rate relates to a copy between two devices is
   not measured.
2. **The rate depends on run order, and the cause is not measured.**
   Backup ran at 594, then 334, then 297 MiB/s (section 2). Each run
   wrote about 63 GB (2 x 31.46 GB, backup plus restore) to the same
   SSD, so run 3 started after about 126 GB of writes. A drive that slows
   once its fast write cache fills would produce this order, but no
   write-only rate was recorded over the runs. The run left out for load
   (8.73) was the fastest one, which suggests drive state mattered more
   than CPU load (an inference, not a measurement). Restore did not
   follow the same order: 503, then 323, then 338 MiB/s (section 9,
   item 1).
3. **No device ceiling.** No plain copy of the same files was timed in
   the same window, so 334 MiB/s cannot be split into what the engine
   costs and what the device allows. A backup at 95% of a 350 MiB/s
   ceiling and a backup at 50% of a 670 MiB/s ceiling call for different
   work. Today the two cannot be told apart.
4. **Linear extrapolation over 35x.** 29.3 GiB is 2.9% of 1 TiB. The
   timed copies lasted 89 to 101 s, while the target needs 30 minutes at
   full rate. Anything that kicks in after the first 30 GB (a write-cache
   cliff, thermal throttling) is outside the measured range.
5. **Reads were partly cached.** The machine has 16 GiB of RAM
   (section 3), so the 29.3 GiB directory is 1.8x RAM. `bench` scans the
   whole source to count keys just before the backup
   (src/bin/backup.rs:140-142; `count_secs` 10.3 s in both records).
   Verify reads a backup that was just written, and restore reads it
   right after verify. Verify's 3,315 to 3,481 MiB/s (31,458,601,200
   bytes in 8.62 to 9.05 s over the three records in results/backup/
   and results/backup/excluded/) therefore cannot be read as a disk read
   rate: nothing in the records separates cache hits from SSD reads, and
   the backup and restore figures may include reads served from cache.
6. **Two runs.** The used runs differ by 12% on backup (334 against
   297), and there was no noise floor to compare that spread against.

## 5. Where the time goes in src/backup.rs (at 51a4257)

No phase split was recorded on Dec 4. What follows is from the code; the
cost of each item is **unmeasured** until a traced run (section 8).

- **Buffer:** one 1 MiB buffer per file (`BUF`, src/backup.rs:26). Each
  file is read, checksummed and written in strict turn on one thread
  (src/backup.rs:68-76), so a read and a write never overlap within a
  file. They overlap only across threads.
- **CRC pass:** `crc32fast` runs inline on every chunk
  (src/backup.rs:73). Verify does the same read plus CRC at 3.2 GiB/s or
  more (3.24 to 3.40 GiB/s over the three records; section 4, item 5,
  possibly partly from cache), roughly 10x the backup
  rate. That suggests the CRC is not what limits a backup at 334 MiB/s,
  but it is an inference.
- **sync_all per file:** every table is synced before its thread moves
  on (src/backup.rs:77), 470 times per backup and 470 per restore, plus
  the directory syncs (src/backup.rs:146-149, 174, 190, 257). On Apple
  targets Rust's `File::sync_all` issues `fcntl(F_FULLFSYNC)` (Rust std,
  `sys/fs/unix.rs`; not checked against this toolchain, which has no
  `rust-src`). That flushes the whole drive cache, including other
  threads' unsynced writes, so eight threads' syncs may serialize at the
  drive (unmeasured).
- **Threads:** 8 by default (src/bin/backup.rs:27-28), with files handed
  out one at a time (src/backup.rs:98-133). 470 files of 66.9 MB on
  average keep eight threads busy, apart from the tail.
- **One device:** see section 4, item 1.
- **Restore** runs the same copy loop (src/backup.rs:254-256) and checks
  each CRC after the file is written and synced.
- **Writer pause:** 114 and 117 ms (`pause_secs` in the two used
  records). This is the checkpoint's flush and is not part of the
  throughput problem.

## 6. Candidate changes

Each change below is unmeasured. Each would need its own A/B against
the ceiling in the same window (section 7).

| Change | What it would show | What it would not show |
|---|---|---|
| Larger (4 to 16 MiB) or page-aligned buffers | the share of per-call overhead at 1 MiB | anything about the device; if the ceiling at 8 MiB is no faster than at 1 MiB, nothing to gain |
| Reader and writer threads per file, double-buffered | whether read/write overlap within a file matters on top of 8-way file parallelism | a same-device gain beyond the device's mixed read/write limit, which the ceiling bounds |
| `copy_file_range` (Linux), `fcopyfile` without `COPYFILE_CLONE` (macOS) | the cost of the user-space round trip | the CRC: the bytes no longer pass through the process, so the CRC needs a second read (of the source before, or of the target after, likely from page cache, which checks no media). On XFS or btrfs, `copy_file_range` may reflink, and on APFS a clone flag clones: either one is not a backup (section 1). A run must show the target's blocks are its own (`filefrag` or `stat` block counts and free space falling by the copied bytes). |
| CRC on a separate thread, overlapped with I/O | the CRC's share, if the trace shows `crc_secs` above a few percent of `copy_secs` | anything if `crc_secs` is small; the trace answers this before any code is written |
| Batched sync: write every file, then sync (Linux `sync_file_range` + `fdatasync` per file, or one `syncfs`; macOS plain `fsync` per file + one `F_FULLFSYNC` at the end) | the cost of 470 full cache flushes | weaker durability: none, if a single barrier still comes before `backup.json` is written, because a backup without `backup.json` is already incomplete by construction (docs/backup.md). That ordering must be kept and tested. |
| Thread count sweep (1, 2, 4, 8, 16) | where parallelism stops helping on that device | a fix by itself |
| Backup to a second device | the copy rate without read/write contention on one device. It is a different configuration, reported next to the same-device figure, never in its place. The laptop has no second internal device, and an external drive is a purchase. Whether a runner has a second volume is not checked (section 7). | the same-device figure |
| Incremental backup (copy only tables not in the previous backup; file numbers make it a set difference, docs/backup.md) | time to back up a day's changes | the row's metric: a full 1 TB backup. Report it as its own metric ("N GB changed in M min"), never as a 1 TB time. |
| Hard link, APFS clone, reflink | nothing for this row | a backup to another place. These must not count (section 1). |

## 7. Measurement plan for a later frozen prediction

The scored run happens later, under a prediction frozen before any
scored job and cleared by a verifier. This section is the plan the
prediction would fix.

- **Where:** one free GitHub-hosted `ubuntu-latest` runner, disk cleaned
  up first. The job's first step records `df -h`, `lsblk -o
  NAME,SIZE,TYPE,MOUNTPOINT,ROTA`, the filesystem type of the work
  directory, `/proc/meminfo`, `nproc` and `/proc/loadavg`. Free space,
  RAM and whether a second volume exists (for example a temporary disk
  at `/mnt`) are **not checked** in this lane. If the filesystem is XFS
  or btrfs, the job must show the copies hold their own blocks
  (section 6).
- **Size:** source D at most (free - 5 GB) / 3, because `bench` keeps
  source, backup and restored copy at once (section 3). At 70 to 90 GB
  free that is about 21 to 28 GB. A bench that deletes the source after
  backing it up would allow (free - 5) / 2, but that change is not made
  on this branch. D should be at least twice RAM, or the page cache must
  be dropped (`sync; echo 3 | sudo tee /proc/sys/vm/drop_caches`) before
  each timed step. `bench` runs its steps back to back and has no hook
  for that yet (section 9, item 4).
- **Data:** generated on the runner by `tickload` (the Dec 4 directory
  was a 3B-row tick store, README.md line 326). Generation time on a
  4-vCPU runner is unmeasured.
- **Steps per round:** `backup bench --ceiling`, which runs ceiling,
  backup, verify, restore, ceiling (section 8). Three rounds on one
  runner, and the same on a second runner.
- **Noise floor:** the ceiling's spread across its two copies per round
  and across rounds, on the same files, same device, same window. A
  backup-to-ceiling ratio counts as different from 1 only if the gap is
  larger than the ceiling's own spread in every round. A ceiling-after
  well below ceiling-before mixes the sustained-write slowdown with cache
  state: ceiling-before reads a cold (or round-warmed) source, and
  ceiling-after reads it after a restore of other files. The two can be
  told apart only with the cache dropped before each ceiling (above). The per-file `progress` series shows the same drift inside
  one run.
- **Projection:** minutes for 1 TiB = 2^40 bytes / rate / 60, computed
  twice: at the run's mean rate, as today (`projected_1tib_minutes` in src/bin/backup.rs, lines 247-250
  at this branch's head),
  and at the rate over the last quarter of `progress`. The prediction
  names which one is primary, and the slower is the honest one. Either
  way it is labelled a projection from D GB, not a pass.
- **Durability is not like for like:** on Linux `sync_all` is `fsync`,
  and on a runner a cache in the provider's storage can acknowledge it.
  The README's TPC-C row cites a 0.26 ms median append plus fsync there
  (README.md line 81). Runner and laptop figures are therefore not
  comparable, and the README must not put them side by side as one
  series.
- **What the row then says:** "not measured: no machine here holds 1
  TiB; projected from D GB on a runner: N min backup, M min restore,
  at X% of that runner's plain-copy ceiling".

## 8. Harness on this branch

- `TransferReport.trace` (`Trace`, src/backup.rs:97-114) on every
  backup, verify, restore and ceiling report:
  - `setup_secs`, `copy_secs` and `finish_secs` split the report's
    `secs` at three clock readings, so they add up to it by
    construction;
  - `phases` holds thread-seconds per file step: open plus close, read,
    crc, write, sync (`copy_file`, src/backup.rs:182-210;
    `crc_of`, 216-235);
  - `progress` records `(seconds into the copy step, bytes done)` after
    each file.

  The timing adds four or five `Instant::now()` calls per 1 MiB chunk.
  That cost is not measured, but it is small next to millisecond-scale
  I/O.
- `backup::ceiling` (src/backup.rs, lines 722-742 at this branch's head)
  copies every `*.sst` and the MANIFEST of a directory (`ceiling_files`,
  lines 703-714). It copies the whole engine directory, which can include
  orphan `.sst` files a crash left behind, not the checkpoint's file set;
  the record keeps both copies' reports with their `bytes`, beside the
  backup's, so a gap shows there, with no CRC and
  one `sync_all` per file. It uses a plain read/write loop, so no kernel
  clone or reflink can stand in for the copy.
- CLI: `backup ceiling --from D --to S [--buf-mib 8]`, and
  `backup bench --ceiling [--buf-mib 8]`, which copies the source's
  tables before the backup and again after the restore. Each copy is
  removed before the next step, so the footprint stays at 3x. The bench
  record gains a `ceiling` object (`before`, `after`, `mib_s`,
  `median_mib_s`, `backup_over_ceiling`, `restore_over_ceiling`). Every
  earlier field keeps its name and place, so scripts/build_site.py and
  the README's numbers still read results/backup/*.json. No file was
  added under results/backup/.
- `bench` reads `/proc/loadavg` where `sysctl vm.loadavg` does not exist
  (Linux runners).
- Tests (tests/backup.rs):
  - `trace_phase_split_adds_up_to_the_total`: at 1 and 4 threads, for
    backup, verify, restore and ceiling, the wall split equals `secs`,
    the phases fit within threads x `copy_secs`, at 1 thread they cover
    all of the copy step except 10% + 20 ms, and the progress series is
    monotone and ends at the bytes copied. A hand mutant that counted
    each file's phases twice failed it.
  - `ceiling_copies_the_same_files_byte_for_byte`.
  - `bench_record_keeps_its_fields_and_adds_trace_and_ceiling`: runs
    the binary and checks every field the site reads.
- **Smoke (not a measurement):** a 51 MB `tickload` directory (1M rows,
  4 files) on the laptop, Dec 23. The bench ran end to end and the
  restored key count matched. Backup thread-seconds were sync 0.060,
  write 0.010, read 0.004, crc 0.001. The rates (1,146 to 1,733 MiB/s)
  are page-cache figures on 4 files and say nothing about a 1 TB copy.

## 9. Found in the existing code and claims

Status on this branch (Dec 23), item by item:

| item | status |
| --- | --- |
| 1. "fell run by run" holds for backup only | fixed: README and site in PR 178; `docs/backup.md` here |
| 2. "about twice RAM, so reads come from disk" | fixed here: the site sentence says which reads can hit the page cache |
| 3. an interrupted restore looks openable | fixed in PR 178 (restore marker, removed only after every file is in place and synced; crash test at each step) |
| 4. `bench` cannot drop the page cache between steps | deferred to the runner measurement PR: `bench` has no hook between its steps to drop the cache (`/proc/sys/vm/drop_caches`, via `sudo` as in section 7; hosted runners are said to allow passwordless sudo, not checked here) |
| 5. checkpoint table sizes unused | fixed here: `copy_table` refuses a table whose length is not the checkpoint's, with a unit test |
| 6. the key-count check is coarse | documented here in `docs/backup.md` (183,168 keys for 3B rows; the CRCs carry the integrity claim) |
| 7. "about 270 GB free" | fixed here: dated, with today's 40 GiB |
| 8. 1 TB and 1 TiB | documented here in `docs/backup.md`; the README row keeps its 1 TB wording |

The findings as first written:

1. **"Throughput fell run by run" holds for backup only.** README.md
   line 337 and scripts/build_site.py:899 say it. Backup ran 594, 334,
   297 MiB/s. Restore ran 503, 323, 338, so it rose between the two
   runs the README uses.
2. **"About twice RAM, so reads come from disk"**
   (scripts/build_site.py:883) is only partly true. The key count scans
   the whole source just before the backup, and verify and restore read
   a backup that was just written (section 4, item 5).
3. **An interrupted restore leaves a directory that looks openable.**
   `restore` copies the MANIFEST in parallel with the tables
   (src/backup.rs:252-256), and nothing marks the copy complete. After
   a crash, the target can hold a MANIFEST naming tables that are
   missing or truncated. Copying the MANIFEST last, after the tables are
   synced, would close that gap.
4. **`bench` cannot drop the page cache between steps.** Its steps run
   back to back in one process (src/bin/backup.rs:138-160), so a runner
   plan with D below twice RAM has no clean way to time cold reads.
5. **The table sizes from the checkpoint are not used.**
   `Checkpoint.tables` carries `(number, bytes)` (src/db.rs:1741), but
   `backup` keeps only the numbers (src/backup.rs:159). A source table
   of the wrong length would be copied, and checksummed as it is,
   without a complaint.
6. **The key-count check is coarse** for the Dec 4 data: 183,168 keys
   for 3B rows (the records' `keys`), because rows are stored in chunks.
   The CRCs carry the integrity claim.
7. **docs/backup.md line 55 says "about 270 GB free".** Today it is
   40 GiB (`df -h`, Dec 23).
8. **1 TB and 1 TiB:** the row says 1TB and the projection uses 1 TiB
   (src/bin/backup.rs:165). That is the stricter choice, but the README
   row and the projection name different units.
