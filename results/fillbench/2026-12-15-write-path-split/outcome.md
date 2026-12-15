# Outcome: where the serial write path spends its time (Dec 15)

The plan (`plan.md`), the timers and the job were pushed at 83438e6
before the three jobs were dispatched at 18:11Z, all at that commit.

**Result.** In fillrandom the memtable inserts are the largest part of
this engine's serial write path on all three runners, in both run
orders: 2.1 to 3.0 µs of 4.2 to 5.8 µs per write. Next come the gap
between groups (1.1 to 1.6 µs) and the WAL write (0.7 to 1.2 µs, almost
all of it the `write` call). Comparing fillrandom with fillseq on the
same runner, the memtable inserts are 0.83 to 0.90 of what random keys
add per write. The insert benchmark alone had put the insert at 0.31 of
it; in the fill it is most of it.

The pick: by `plan.md` read with the timers' cost checked in cell R,
jobs 1 and 2 are used and the pick is the memtable insert. Step 1 of
the plan does not name the cell; read over every cell, no job's timers
stay under 5% in both orders, no job is used and nothing is picked. The
plan picks: memtable insert (reading R) / nothing (reading any cell).
Either way, the memtable inserts are the largest part in cell R in
every job and order, 1.5 to 2.6 times the next part (1.5 to 1.6 on job
2). A third reading of step 1, the median over all of a job's pairs
with the cells pooled, keeps all three jobs and also picks the memtable
insert.

## Jobs

| Job | Offload run | CPU (4 vCPU)  | Timers' cost, R (t first / u first) | Used, reading R | Used, any cell |
| --- | ----------- | ------------- | ----------------------------------- | --------------- | -------------- |
| 1   | 49611744038 | AMD EPYC 9V74 | 1.039 / 1.005                       | yes             | no (N 1.052)   |
| 2   | 49611771524 | AMD EPYC 7763 | 0.979 / 0.996                       | yes             | no (N 1.058)   |
| 3   | 49611798285 | AMD EPYC 9V45 | 1.017 / 1.063                       | no              | no             |

Every run exited 0 and verified its 4M rows; the timing tests passed on
each runner. The timers' cost is untimed / timed writes/s paired by
round; the "u first" order has one round per job (round 2), so each of
its figures is one pair. All three runners are AMD; no Intel job ran.

## The split, fillrandom (cell R)

Per write in ns, median over each order's timed rounds (t first / u
first). The five serial parts add up to wall.

| Job | wall        | mem         | gap         | wal (write call) | other     | stall | group size  |
| --- | ----------- | ----------- | ----------- | ---------------- | --------- | ----- | ----------- |
| 1   | 5541 / 5629 | 2860 / 3046 | 1172 / 1164 | 1074 / 946 (975 / 843) | 434 / 473 | 0 / 0 | 3.28 / 3.31 |
| 2   | 5810 / 5643 | 2580 / 2433 | 1588 / 1587 | 1147 / 1160 (1014 / 1022) | 495 / 463 | 0 / 0 | 3.09 / 3.05 |
| 3   | 4186 / 4217 | 2076 / 2147 | 1078 / 1087 | 725 / 666 (648 / 588) | 307 / 317 | 0 / 0 | 3.09 / 3.15 |

- **The memtable inserts** are 0.43 to 0.54 of the wall time per write.
  The timer around them also covers building each record's internal key
  and taking the memtable read lock.
- **The gap** (the writer lock idle between groups) is 1.1 to 1.6 µs:
  the next leader taking the lock, and client threads not yet back. The
  leader then spends 2.6 to 3.8 µs per write waking its followers after
  it releases the lock (this overlaps the next group).
- **The WAL write** is one `write` call per group of about 3 writes;
  encoding the records is 0.08 to 0.14 µs per write.
- **Stalls are 0**: no write waited for a flush or a deep L0.

## Random keys against keys in order

Fillseq on the same runner (cell S), all rounds: the memtable inserts
are 0.67 to 0.86 µs per write and wall 2.6 to 3.7 µs. Fillrandom adds
2.27, 1.58 and 1.46 µs to the memtable inserts and 2.57, 1.90 and 1.62
µs to the wall time per write on jobs 1, 2 and 3: the memtable inserts
are 0.88, 0.83 and 0.90 of what random keys add. In fillseq the largest
part is the gap.

## What the result decides

Under the plan read over every cell, nothing is picked. Going ahead with
the memtable insert is this session's choice, on the reading in cell R
(and the pooled reading), made after seeing the data. The change: one aligned
allocation per node with the key's bytes before the next pointers. It
was built and A/B tested on Dec 14 (`../2026-12-14-inline-key/`), where
it made the fill 7 to 18% faster but did not merge by that rule's noise
floor, and the mechanism was not measured. It gets a new prediction,
with these timers in both arms so the A/B can show whether the gain is
in the memtable inserts, pushed before its jobs run.

## What this does not show

- Intel: all three runners were AMD. The gap to RocksDB was on Intel.
- Why the insert costs 2 to 3 µs in the fill when the benchmark alone
  measured about 1: other threads sharing the cache and the flush
  thread are candidates, not measured.
- The timers' own cost, to better than one pair's noise: two pairs of
  the same cell and order differ by up to 0.10 (0.989 and 1.089 on job
  1), so the 1.05 guard sits inside that noise, and the ratios say
  nothing about the timers' effect on each part.
