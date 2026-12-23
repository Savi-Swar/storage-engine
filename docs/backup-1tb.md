# Backup and restore of 1 TB under 30 minutes: design note (unscored)

Roadmap row (README.md line 80): "Backup and restore of 1TB under 30
minutes", status "not met; 1 TB not run". This note says what the row
means, whether it can be measured on the machines this project has, and
what a later frozen prediction would measure. Nothing in it is a scored
result. Every figure is tied to a file or a code line; anything not
measured says so.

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
uses need 1.73x to 1.96x more throughput. The first run, on the busiest
machine, was the fastest; section 4 explains why that ordering is what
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
a pass. On one volume of 70 to 90 GB free that means a source of about
35 to 40 GB, close to the 29.3 GiB already run on the laptop. A run of 50
to 70 GB is possible only if the runner has a second volume to hold the
backup. Whether the current runner image mounts one is not checked
(section 7). A projection from a few percent of the target to all of it
assumes the rate holds for 30 minutes, and section 4 shows that on Dec 4
it did not hold across three runs.
