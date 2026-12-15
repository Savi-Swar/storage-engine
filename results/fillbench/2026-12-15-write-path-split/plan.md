# Plan: where the serial write path spends its time (Dec 15)

Written and pushed before any job is dispatched.

## Why

The gap split (`../2026-12-14-gap-split/`) put the fillrandom gap to
RocksDB in this engine's write path, not compaction, and picked no
change. The memtable insert alone was 0.31 of what random keys add to a
write in the fill (`../2026-12-14-memtable-insert/`), and keeping the
key inside the node sped the fill up for reasons that run did not
measure (`../2026-12-14-inline-key/`). Before picking one write-path
change, this run measures the parts of the write path in the fill
itself.

## What is measured

`Db::time_write_path(true)` (ycsb `--time-write-path`) times each write
group's serial steps. A group is the leader's turn holding the writer
lock: the stall check, the WAL write (encoding the records, then one
`write` call), the memtable inserts, and rotation. Per write, over the
load (`scripts/write_path_split.py`):

| Part   | What                                                          |
| ------ | ------------------------------------------------------------- |
| wal    | the WAL write: `wal_encode` + `wal_write` (the `write` call)   |
| mem    | the memtable inserts                                           |
| stall  | waiting for flushes or a deep L0, inside the group             |
| other  | the rest of the group (stall check, rotation, bookkeeping)     |
| gap    | wall time with the writer lock not doing a group's work: the hand-off to the next leader and client threads not yet back |

These five add up to the load's wall time per write. Two more are
reported and overlap them: `wake` (the leader handing results to its
followers after releasing the lock) and `lock_wait`.

## What runs

`job.sh` on free GitHub runners through `~/Projects/bin/offload`, three
jobs dispatched together, each about 10 minutes: this engine only, the
gap split's fill (4M records, 100 B values, 8 threads, seed 1) in cells
R (fillrandom), N (fillrandom, no compaction) and S (fillseq), 3 rounds.
Each cell runs timed (t) and untimed (u); odd rounds run t first, even
rounds u first. Each run's row is written as it finishes; each exit code
goes to `runs.tsv`.

## What I have seen already

One smoke run on the Mac (Apple M4, on battery, 200,000 records, one
round, not a measurement): fillrandom wall 3.1 µs per write = wal 1.05
(encode 0.04, write 1.01), mem 0.92, other 0.18, gap 0.93, stall 0;
groups of 4.2 writes; untimed / timed 0.99.

## How the result is read

1. The timers' cost: untimed / timed writes/s, median per order. If it
   is above 1.05 in either order on a job, that job's split is not used.
2. The pick: in cell R, the median per write of each of wal, mem, stall,
   other and gap over each order's timed rounds. The largest part is
   picked if it is the largest in both orders on every job used. If the
   jobs or orders disagree, nothing is picked from this run, and the
   outcome says what each showed.
3. Within the part picked, the larger of its pieces where it has them
   (wal: encode or the write call) says where the change goes.
4. The change gets its own prediction, with a ratio range for fillrandom
   writes/s, pushed before it is built, and its own A/B.
