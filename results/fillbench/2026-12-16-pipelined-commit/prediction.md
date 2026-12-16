# Prediction: pipelined commit, memtable inserts outside the writer lock (Dec 16)

Written and pushed before the change exists. B is main 7fc9180 (the
inline-key node). C is B plus the change described below.

## Why this change

The roadmap's 500k writes/s on a single node is the largest measured
shortfall. On Dec 15's three runners, fillrandom ran at 198k to 261k
writes/s with main's code (the C arm of
`results/fillbench/2026-12-15-inline-key-fill/`, read with
`scripts/pipelined_fill_table.py`). Every write passes through one serial
section, the writer lock, so throughput is one over the serial time per
write.

Per write, from those timed runs (EPYC 9V74 / Xeon 8573C / Xeon 6975P-C):

| measure                         | ns per write         | note                               |
| ------------------------------- | -------------------- | ---------------------------------- |
| wall                            | 3942 / 5314 / 3991   | load seconds over records          |
| serial (lock held for a group)  | 2772 / 3660 / 2963   | 0.69 to 0.74 of wall               |
| memtable inserts, inside serial | 1614 / 2209 / 1986   | 0.58 to 0.67 of serial             |
| WAL encode and write call       | 947 / 810 / 681      |                                    |
| gap (wall - serial)             | 1182 / 1653 / 1028   | the lock not doing a group         |
| process CPU                     | 10089 / 11621 / 9296 | 4 vCPUs: a cap near 340k to 430k/s |
| records per group               | 2.85 / 3.09 / 3.02   |                                    |

The memtable inserts are serial only because the skiplist allows one
writer at a time.

## The change

1. The skiplist takes concurrent inserts. Each level is linked with a
   compare-and-swap, bottom level first, and a failed CAS re-finds the
   splice at that level. `max_height` is raised with a CAS loop. A node's
   height comes from a hash of its sequence number, not a shared RNG.
   Readers are unchanged.
2. The writer lock covers only the stall check, sequence assignment, the
   WAL write and the choice of active memtable. The leader then drops the
   lock and inserts its group. It waits until `visible_seq` equals its
   group's first sequence minus one, publishes, and only then wakes its
   followers. Every group publishes in sequence order, so a reader never
   sees a later group without an earlier one. A write is acknowledged
   only after its group is published, which is also after its WAL write,
   as before.
3. Anything that needs every assigned sequence in the memtable first
   waits under the writer lock until `visible_seq` reaches `last_seq`.
   That covers rotation, flush, split, checkpoint and set_bounds. A
   memtable is never made immutable with inserts still in flight.

## Correctness gates (each must hold, or the change does not merge)

- G1, tests on a runner: C's memtable, write-path timing and new
  `pipelined` tests pass. The new tests are:
  - concurrent inserts into one skiplist, checked against a sorted model;
  - a stress test with 8 writers and 4 readers, where every reader checks
    that the sequences it can see have no gap and that each later
    snapshot contains every key of the earlier one;
  - `tests/crash_recovery.rs`, extended so that after a kill mid-group
    the recovered state is a WAL prefix: no sequence hole below the
    recovered last sequence, and every acknowledged key present.
- G2, Miri: the memtable's unit tests pass under Miri, nightly, on a
  runner (`checks-job.sh`), with no undefined behaviour, data race or
  leak reported.
- G3, loom: a model of the concurrent insert (2 to 3 inserters on a
  small skiplist) and of the in-order publish passes every interleaving
  loom explores with at most 3 preemptions (`checks-job.sh`). If the
  model does not fit in a day it is reported as not done, and the change
  does not merge.
- G4, linearizability: a 1 h campaign over the new write path,
  `campaign/linear-skew-1h-6j` at C's commit. That is 6 chunks of 600 s
  with kill -9, pauses, partitions, disk stalls and clock steps. Every
  chunk must be linearizable with none undecided, and the campaign's
  negative-control chunk (`RKV_BREAK=local-reads`) must be caught.
  - The replicated server applies writes from one apply thread per
    shard, so this campaign mostly runs one group at a time. It
    re-earns the zero-loss and linearizability claims on the changed
    path and its new acknowledgement timing.
  - Concurrent groups in flight are covered by G1's stress and crash
    tests, G2 and G3, not by the campaign.
- G5: every A/B run exits 0 and verifies its 4,000,000 rows.

## Throughput and parts (`job.sh`, 3 runners, 4 rounds each, both orders)

Cells: R fillrandom; Rt fillrandom with `--time-write-path`; S fillseq.
Each cell has 4M records of 100 B and 8 client threads. Ratios are C/B,
paired per round, with the median per order. Measures per write come
from `scripts/pipelined_fill_table.py`.

| #   | measure                         | predicted C/B | reasoning                                                               |
| --- | ------------------------------- | ------------- | ----------------------------------------------------------------------- |
| 1   | R writes/s                      | 1.15 to 1.60  | serial falls by the memtable's share; CPU and the gap cap the rest      |
| 2   | serial per write (Rt)           | 0.30 to 0.60  | the inserts (0.58 to 0.67 of serial) leave the lock                     |
| 3   | gap per write (Rt)              | 1.00 to 2.00  | see below                                                               |
| 4   | WAL per write (Rt)              | 0.85 to 1.25  | same work; smaller groups mean more write calls per record              |
| 5   | memtable inserts per write (Rt) | 0.90 to 1.50  | now outside the lock, with CAS and parallel cache misses                |
| 6   | process CPU per write (Rt)      | 0.80 to 1.15  | less spinning on the lock; the CAS work is extra                        |
| 7   | records per group (Rt)          | 0.55 to 1.10  | a shorter serial section collects fewer waiters                         |
| 8   | S writes/s                      | 0.90 to 1.40  | sequential keys put concurrent inserts at the same tail, so CAS retries |
| 9   | fill noise floor                | under 8%      | as Dec 15                                                               |

**The gap (prediction 3)** is the time per write the lock is not doing a
group. In B it is mostly the next leader being woken, about 3.1 to 5.1
µs per group. It is not predicted to shrink: the change moves work out
of the serial section, not the handoff. It is predicted to grow per
write, because once the lock is no longer the bottleneck it also sits
idle. With serial at 0.45 of B's and R at 1.15 to 1.60, the gap works
out to 1.0 to 1.85 times B's.

**Reading a miss:**

- serial out of range: the inserts did not leave the lock.
- serial in range but R below 1.15:
  - gap above 2.0: the handoff is the limit;
  - CPU per write above 1.15: the CAS or the extra wake-ups cost more
    than the lock did.

Absolute numbers: R with C is expected at about 230k to 420k writes/s on
these runners. The 500k target is not expected to be met by this change
alone.

## Merge rule

C merges only if all of these hold:

- G1 to G5 hold;
- on every job and in both orders, R's C/B is above 1 and its gain
  exceeds the job's fill noise floor;
- on every job and in both orders, S's C/B is not below 1 by more than
  the floor.

Predictions 2 to 9 are reported and scored, but they do not decide the
merge. If C does not merge, the outcome and the data are committed with
the change reverted, and the branch is kept.

## What I have seen already

Only the Dec 15 data above. No code for this change exists when this is
pushed.
