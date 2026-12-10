# Outcome: TPC-C with the Raft log fsynced, on a runner

Scored against `prediction.md`: commit `1ac9b69`, pushed at 04:08:55Z on
Dec 10, before the run's branch `profile/tpcc-sync-1` (8d91327) was
pushed at 04:10:37Z. Actions run 48469969385 started at 04:10:40Z. Its
reports are in `baseline-48469969385/`, one directory per run, in the
order they ran: sync-t32-r1, nosync-t32-r1, nosync-t32-r2, sync-t32-r2,
sync-t32-r3, nosync-t32-r3, sync-t1-r1, nosync-t1-r1. Each run waited for
the one-minute load to fall below 2, for at most 120 s; the waits and
loads are in the run's log. Three waited the full 120 s; two of them
started under the gate (sync-t32-r2 and nosync-t32-r3, both at 1.89),
and sync-t1-r1 started above it, at 2.09.

| run | fsync | terminals | tpmC-equivalent | New-Order ms per commit | timestamps + prewrite + commit, share of it |
| --- | --- | --- | --- | --- | --- |
| sync-t32-r1 | on | 32 | 24,039 | 34.4 | 52.0% |
| sync-t32-r2 | on | 32 | 23,679 | 34.5 | 53.9% |
| sync-t32-r3 | on | 32 | 24,035 | 34.5 | 53.4% |
| nosync-t32-r1 | off | 32 | 34,094 | 22.2 | 43.8% |
| nosync-t32-r2 | off | 32 | 35,974 | 21.4 | 47.3% |
| nosync-t32-r3 | off | 32 | 34,176 | 22.7 | 48.3% |
| sync-t1-r1 | on | 1 | 5,150 | 5.9 | 81.7% |
| nosync-t1-r1 | off | 1 | 14,698 | 2.1 | 67.4% |

Probe (4 KiB append, then `fsync`, 5 s each): one thread 3,633 and 3,736
a second (p50 0.26 ms both times), five threads 8,220 a second together.

1. **Wrong, too low.** The fsync-on median is 24,035, above the predicted
   2,000 to 20,000. The point guess was 6,000, and the target
   (given a one-in-three chance) is met 2.4 times over. The guess assumed
   a cloud disk's fsync in milliseconds; this one takes a quarter of one.
2. **Wrong.** fsync on is 1.42x below fsync off (medians 24,035 and
   34,176), not 2x: every fsync-on run is above half the slowest fsync-off
   run (17,047).
3. **Held, barely, and for a smaller reason than predicted.** The commit
   path is 52.0% to 53.9% of a New-Order with fsync on. But the
   comparison point in the prediction (19%, Dec 8) was before the
   compaction fix; with fsync off on the same runner today it is 43.8% to
   48.3%, so fsync moves it by about 6 points, not from 19% to over 50%.
4. **Held.** One thread: 3,633 and 3,736 fsyncs a second, inside 200 to
   5,000. Five threads: 8,220, fewer than 5x one thread.
5. **Held.** All 8 runs: 0 consistency violations, 0 unknown outcomes, 0
   transactions given up.

What this does and does not show: the 10k target is met with the log
fsynced on Linux, with all five nodes on one 4-vCPU machine. It is one
runner, one seed, and a disk whose fsync is cheap; the laptop, where
every sync is a full cache flush, commits 626 to 669 with the same code
(Dec 8). The fsync-on runs here are the "before" for the leader's
parallel append (`prediction-parallel-append.md`).
