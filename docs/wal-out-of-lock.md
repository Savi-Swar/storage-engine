# WAL write outside the writer lock (Dec 29, 2026): explored, slower, dead

**UNSCORED exploration. No prediction was frozen and nothing was scored.**
This was the fourth attempt at the 500k writes/s row. Its plan said an
unscored exploration would decide whether to freeze a prediction, and a
kill rule applied: if the mechanism checks hold and the change does not
beat main, the idea is dead. The exploration decided both. Nothing from
the change is on main. The code is commit
`36b1fad6e2a8ff29dff1ff4e53e31bc0825165bd` on the branch
`profile/try-walout`, kept so the runs can be reproduced.

## The idea

After PR 201, the writer lock was held for most of a fillrandom run, and
most of that hold was the WAL `write(2)` itself. The change kept only the
stall check, the sequence numbers and a reserved WAL byte range under the
lock. Each commit group then wrote its range with `pwrite(2)` outside the
lock, and inserted into the memtable and published strictly in sequence
order. A failed range failed every group after it, and the log was cut
back to it. Synced writes stayed under the lock. The hope was that groups
would write their ranges in parallel.

## The exploration

Three offload jobs, each on a 4-vCPU GitHub runner with an ext4 disk. B is
main at `c19989029f72379abc1d6c8e3787c72a88c223b8`, C is the change. Each
job ran the Dec 22 fillrandom cell (8,000,000 records of 100 B, 8 threads,
seed 1) for 3 rounds in alternating order, one timed fillrandom per arm,
and one fillseq per arm. Then it ran a same-file `pwrite` microbenchmark:
200,000 writes of 130 B to one file from 1, 4 and 8 threads, each thread
taking the next offset under a lock. The raw files, the job script and
`figures.py`, which computes every number below, are in
`results/fillbench/2026-12-29-wal-out-of-lock/`.

| Job | Runner CPU | fillrandom C/B per round | fillseq C/B |
| --- | --- | --- | --- |
| job-1, offload 52638611854 | Intel Xeon 6975P-C | 0.686, 0.627, 0.623 | 0.590 |
| job-2, offload 52638635758 | Intel Xeon Platinum 8573C | 0.686, 0.669, 0.630 | 0.522 |
| job-3, offload 52638656558 | AMD EPYC 9V74 | 0.557, 0.525, 0.537 | 0.404 |

**All 9 fillrandom rounds were below 1**, from 0.525 to 0.686. The
mechanism checks held in every job. Per write in the timed rows, the lock
was held 0.233, 0.276 and 0.097 µs (main: 1.445, 2.101, 1.764), which is
0.161, 0.132 and 0.055 of main. It was waited on 0.100, 0.112 and
0.049 µs (main: 1.073, 1.674, 1.593), which is 0.093, 0.067 and 0.031 of
main. Both are inside the planned bounds of 0.5 and 0.3. By the kill rule,
the idea is dead.

## Why it lost

Writes to one file did not run in parallel. On the same runners, the
microbenchmark's time per write rose from 1 thread to 4, where parallel
writes would have kept it flat or lowered it. The known cause, not
measured here: on Linux, ext4 (like XFS and tmpfs) takes the file's inode
lock for a buffered write, so `pwrite` calls to one file from different
threads queue in the kernel, and contending for that lock costs more than
the engine's own lock did. In µs per write:

| Job | 1 thread | 4 threads | 8 threads |
| --- | --- | --- | --- |
| job-1 | 0.661 | 3.181 | 3.931 |
| job-2 | 0.978 | 10.472 | 10.698 |
| job-3 | 1.433 | 6.249 | 9.630 |

In C's timed rows:
- Each write's WAL time rose 1.44, 2.45 and 2.17 times over main's.
- Groups fell from 1.924, 2.029 and 2.002 records to 1.055, 1.035 and 1.014.
- Writers spent 16.394, 22.221 and 25.614 µs per write waiting for the
  groups ahead of them to publish. This is summed over all 8 writers,
  whose waits overlap.
- Process CPU rose 59%, 68% and 101%.

The engine lock was cheap to give up. The work it protected was not, and
it was serial anyway.

## Durability work, for the record

Before the exploration, the change passed the library tests, including
new ones:
- a crash image with an unwritten range before a written one recovers
  neither range, and the later write is not acknowledged while the hole is
  there;
- a failed range and every group after it fail, never reach a table, and
  stay absent after a flush and a reopen;
- a flush waits for groups in flight;
- synced writes reserve no ranges.

Each of the two negative controls was caught by a test: publishing out of
order, and rotating before groups in flight finish. An engine crash
scenario for the simulator was written but not swept, and Miri was not
run, because the exploration ended the idea first. New failpoints on the
engine write path shifted the cluster simulation's random draws and broke
three pinned seeds, until they were limited to the engine crash scenarios.
That is worth knowing before adding any failpoint to a hot path.
