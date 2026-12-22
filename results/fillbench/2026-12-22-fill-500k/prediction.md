# Prediction: concurrent memtable inserts, and the 500k writes/s row (Dec 22)

Written and pushed before any code for the change exists. `job.sh` in
this directory is the scored job; `score.py` will be pushed before the
first scored job is dispatched, and must apply the rules below as written.

## The roadmap row and its definition

The Dec to Feb row "500k writes/s single node" is scored here as:
**fillrandom, 8,000,000 records of 100 B values (20 B keys), 8 client
threads, WAL on and written with write(2) per write group, no fsync**,
every other setting at ycsb's defaults (64 MiB memtable, 1 compaction
thread, 256 MiB block cache, no compression), this engine built with
`cargo build --release --bin ycsb` and no RUSTFLAGS, on a GitHub-hosted
`ubuntu-latest` runner with 4 vCPUs. The figure is the row's
`load.writes_per_sec`.

The 1000 B fills and fillseq do not count toward the row. fillseq runs
here only as a guard against a regression.

## What was looked at first (exploratory, not scored)

Two runs of `explore/explore.sh` on main f5da017, through offload
50933706654 (AMD EPYC 7763) and 50933670055 (AMD EPYC 9V74). These figures
were seen before this prediction was written. None of them is a scored
result, and none is counted below.

- fillrandom ran at 339k to 343k writes/s on the 7763 and 322k to 344k
  on the 9V74 (3 plain runs each). 4 and 16 client threads gave 329k to 339k, inside
  the 8-thread runs' range; compaction off gave 346k to 372k, 4% to 11%
  above the plain runs' median on the same runner; two compaction threads
  326k to 342k.
- With the write-path timers, the writer lock is held 2.34 to 2.48 µs per
  write. Of that, the memtable inserts are 1.62 to 1.82 µs and the WAL
  write 0.57 to 0.67 µs. Groups hold 4.5 to 4.6 records.
- The CPU profile (all CPUs, 8 s) has 54% to 57% of samples under
  `sched_yield`: the handoff's spin is a `yield_now` loop, and 8 client
  threads share 4 vCPUs. Memtable inserts are 12% to 14% of samples.

The reading: the serial section sets the rate, and most of it is the
memtable inserts. The thread counts do not move it, and compaction moves
it only 4% to 11%.

## The change (C)

The writer lock keeps the stall check, sequence assignment, the WAL
write and the choice of memtable. After the WAL write the leader releases
the lock and hands every writer in the group its sequence numbers and the
memtable. **Each writer then inserts its own records**, concurrently with
the rest of its group and with other groups, into a skiplist that takes
concurrent inserts (per-level CAS). The group publishes `visible_seq`
strictly in sequence order, and a writer returns only once its sequence
numbers are visible. Every new wait in that path (for a group's turn to
publish, and for the publish) spins as the handoff does now, up to
`handoff_spin`, then parks. Rotation, flush, split, checkpoint and
`set_bounds` wait until every logged sequence is published, so a
memtable is never retired with inserts in flight.

This is not the Dec 16 pipelined commit
(`results/fillbench/2026-12-16-pipelined-commit/`), which made fills
slower. That change kept the inserts in one thread per group (the leader
inserted its whole group after releasing the lock), made the publish
wait park on a condition variable at once, and woke followers only after
the publish. It ran before the spin handoff. Here each writer inserts its
own records, and every wait spins first.

B is main at the commit named when the jobs are dispatched (f5da017 or a
later main; `builds.txt` records it).

## How it is scored

- **Jobs.** 6 jobs of `job.sh`, all at one commit of C, on
  `offload -L` (ubuntu-latest, 4 vCPUs). They go out in waves of at most
  2 at a time (the offload budget). **Every job that returns counts,
  whatever CPU it lands on.** A job that never ran, or was cancelled by
  the infrastructure before its runs started, is replaced by one new
  dispatch, and both are named in the outcome. A job that ran is never
  replaced or dropped.
- **Rounds.** 6 rounds per job. Each round runs R (fillrandom) and S
  (fillseq) once for each build. B goes first in odd rounds and C first in
  even ones. Then 2 timed rounds of R (`--time-write-path`) for the
  serial split; their rates are not scored.
- **Noise floor.** For each job, the larger of B's R spread and B's S
  spread, each as (max − min) / median over its 6 runs.
- **Pairs.** C / B paired within a round, cell by cell. For each job and
  order, the median of its 3 pairs.

## Verdicts

**The roadmap row is met** if, in every one of the 6 jobs, the median of
C's 6 R runs is at least 500,000 writes/s. Otherwise it is not met. The
outcome also gives each job's B median, the lowest single C run, and the
CPU model.

**C merges** if all of these hold:

1. In every job and both orders, the R ratio is at least 1 + that job's
   noise floor.
2. In every job and both orders, the S ratio is at least 1 − that job's
   noise floor.
3. Every gate below passes.

C can merge without meeting the row, and the row can be met only by a C
that merges.

## Gates (correctness), each on a runner, before merge

- **G1.** The full CI suite on the PR, green on all four jobs.
- **G2.** The new skiplist and publish tests under Miri.
- **G3.** loom models of: two inserters; two inserters in one gap; an
  in-order publish; and an out-of-order publish that must be caught.
- **G4.** A stress test with 8 writers and full-scan and point-read
  readers that sees no gap and no reorder. Its negative control (a build
  that publishes out of order) must fail it.
- **G5.** The crash test checks the recovered records are a WAL prefix.
- **G6.** A 1 h linearizability campaign (`jepsen`, summed load) over a
  build with the new write path finds no anomaly, and its negative
  control is caught.

## Predictions (C / B unless stated; per job and order)

| #   | Quantity                                  | Range                   |
| --- | ----------------------------------------- | ----------------------- |
| P1  | R writes/s                                | 1.25 to 1.80            |
| P2  | writer lock held per write (timed R)      | 0.25 to 0.55            |
| P3  | records per group (timed R)               | 0.40 to 1.00            |
| P4  | memtable insert time per record (timed R) | 0.80 to 1.60            |
| P5  | process CPU per write (R)                 | 0.70 to 1.20            |
| P6  | S writes/s                                | 0.85 to 1.30            |
| P7  | C's R median at least 500k                | on 3 to 6 of the 6 jobs |

P7 is a guess at the row, not the row's verdict. Main's 322k to 344k on
the EPYC 7763 and 9V74 needs 1.45x to 1.55x to reach 500k there, near the
top of P1, so the row is more likely than not to stay unmet on any job
that lands on those CPUs.

## Guide to a miss

- **P1 low, P2 held, P3 far below 0.40.** The handoff is still the limit:
  groups shrink as the lock is held for less time, as on Dec 16. The next
  step is the waits, not the inserts.
- **P1 low, P5 high.** The 4 vCPUs are full. CPU per write, the yield
  loop's share included, is the limit, not the serial section.
- **P4 above 1.60.** The concurrent skiplist itself is slower: CAS
  retries at shared splices, or cache traffic between cores.
- **P6 below 0.85.** Sequential keys all insert at the list's tail, and
  concurrent inserts there contend. That blocks the merge by rule 2,
  whatever R does.
