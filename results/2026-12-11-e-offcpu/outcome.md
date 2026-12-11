# Where E's scans and inserts wait under std's Mutex, and what switches C's tail on (outcome)

**By the rule fixed before the run, the next change is a CLOCK block
cache with lock-free hits.** On the first complete dispatch, 57% of m's
client off-CPU time on YCSB E was under the block cache (52% on the
second), above the 50% the rule needs. Under main, with `parking_lot`,
the block cache's share was larger still: 92% and 79%. **The steal
prediction failed:** steal was zero in the run phase of every C run, tail
or no tail, and the run queue was the same in both classes, so what
switches main's C tail on stays unexplained.

Provenance: prediction pushed at 39abff8. Five dated addenda before any
measurement: four after smoke runs that each stopped on a pipeline check
(an E run shorter than the window, C runs too short to sample, mangled
Rust symbols, then a window that started at a fixed delay and missed the
run phase on a slower runner), and one making the smoke run the measured
script with only the record count changed. One measured dispatch stopped
on the window check and is kept in `stopped/` (its C lines count towards
the C predictions). Scored by `runner/score.py`, which writes
`summary.json`.

| offload run | runner model     | class (main's C read p99) | what happened                         |
| ----------- | ---------------- | ------------------------- | ------------------------------------- |
| 48846125653 | AMD EPYC 9V74    | neither (40.6 us)         | stopped on the window check: `stopped/` |
| 48848022509 | AMD EPYC 7763    | no tail (19.5 us)         | complete, the scored E dispatch: `dispatches/` |
| 48849521387 | Intel Xeon 6975P-C | tail (116.1 us)         | complete: `dispatches/`               |

## Against the prediction

| measure                                                          | predicted                     | measured (scored dispatch; second dispatch) | verdict |
| ---------------------------------------------------------------- | ----------------------------- | ------------------------------------------- | ------- |
| E, m: block cache share of client off-CPU time                   | 50% or more                   | 57.4%; 51.6%                                | held    |
| E, m: share of client off-CPU time under scans                   | 60% or more                   | 93.6%; 97.8%                                | held    |
| E, client off-CPU time per operation, m over base                | 1.5x or more                  | 1.04x; 1.10x                                | missed  |
| E, off-CPU time under inserts per insert, m over base            | 3x or more                    | 7.6x; 4.0x                                  | held    |
| profile: client off-CPU time reaching an `lsm` frame, each E arm | 80% or more                   | 99.9% and 98.9%; 99.9% and 99.7%            | held    |
| C, base: mean `procs_running` in the run phase, every run        | 6 or more                     | 9.6, 9.0, 9.0                               | held    |
| C, base: steal share, tail runs 2% or more, no-tail under 2%     | as stated                     | 0.00% in every run                          | missed  |

5 of 7 held.

## What it says

- **Scans wait in the block cache, under both locks.** Under main, the
  block cache's `get` and `insert`, called from the table iterator's
  `load_data_block`, hold 79% to 92% of the scanning threads' off-CPU
  time. Under m that share falls to 52% to 57%, and the time moves to
  block reads (`Table::read_raw`) and the merge iterator, frames that hold
  no cache lock.
- **Total off-CPU time is set by the machine, not the lock.** Eight
  client threads on 4 vCPUs leave about half of all thread time off CPU
  whatever the code does: 62 to 65 seconds of each 120 thread-seconds in
  every arm. That is why the per-operation measure came out near 1.0x; it
  could not have reached 1.5x with the CPUs full, and should not have been
  predicted.
- **Inserts wait in the write path under m.** m's insert off-CPU time per
  insert was 7.6x and 4.0x main's, almost all of it under
  `DbInner::write`, part of it in the writer lock (`lsm::rt::lock::<Writer>`),
  which m does not change. Why the write path waits longer when only the
  cache's lock differs is not known.
- **Steal and run queue do not explain the switch.** The tail run (Xeon
  6975P-C, 116.1 us) and the no-tail run (EPYC 7763, 19.5 us) both had
  zero steal and a mean run queue of 9.0. m's C read p99 was 10.6 and 11.2
  us on the two. The steal reading is refuted. A run queue of 9 on 4 vCPUs
  means a thread that yields always has a runnable peer, on both runner
  types, so oversubscription alone is not the switch either.

## Limits

Off-CPU time counts every switch-out, so it includes plain preemption as
well as lock waits: the logged sample stacks show threads switched out in
random-number code, which never blocks. The bucketed output keeps only
`lsm` frames, so these runs cannot say how much of the block cache's share
is waiting on its lock and how much is preemption while running its code;
the CLOCK change's own prediction has to measure that split. Both arms
are frame-pointer builds and each E profile is one 15-second window on
one runner per class, so the scan p99s in `summary.json` are not timing
results. Steal is the hypervisor's `/proc/stat` column; a hypervisor that
under-reports it would also read as zero.
