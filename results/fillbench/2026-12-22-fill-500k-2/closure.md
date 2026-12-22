# 500k writes/s: exploration after the scored attempt; the row closes as missed (Dec 22)

Attempt 1 is PR 170 (`results/fillbench/2026-12-22-fill-500k/outcome.md`).
It scored a concurrent-insert change (C = ee31970) in 6 jobs. C's
fillrandom medians were 340,529 to 444,879 writes/s, under 500k in every
job, and C did not merge.

This exploration, approved as a second attempt, looked for a change to C
that would reach 500k on every runner. It never reached a scored run.
The rule, set before the last exploratory pair returned:

- If a variant reaches 500k on the AMD runners in both run orders, it
  gets a frozen prediction and 6 scored jobs.
- Otherwise no scored jobs run, and the row closes as missed for Dec to
  Feb.

No variant did. **Nothing here is scored.** No prediction was written,
because none was needed for a closure. The figures below are exploratory
runs, and none of them is a result for the row.

The row's definition is unchanged: fillrandom, 8,000,000 records of 100 B
values, WAL on, no fsync, 8 client threads, 4 vCPUs.

## Jobs

Every job ran at ee3197085a7c9da56132564d4e6a152135048a00, C's code. Its
script patched the runner's checkout to read one knob from the
environment; each job's `patch.txt` has the diff. With no knob set, the
patched build runs C as it is ("base" below). Every job exited 0, and
every run in it exited 0.

| Job folder                     | Offload run | CPU (4 vCPU)       | What it varied                                                                           |
| ------------------------------ | ----------- | ------------------ | ---------------------------------------------------------------------------------------- |
| `explore/explore2-51112288917` | 51112288917 | AMD EPYC 7763      | spin off, spin 200 µs, 4 memtables, 2 compaction threads, 4 threads, no compaction; perf |
| `explore/explore2-51112334631` | 51112334631 | AMD EPYC 9V45      | the same                                                                                 |
| `explore/explore3-51116166517` | 51116166517 | Intel Xeon 6975P-C | a pause-instruction spin before the yield loop; perf                                     |
| `explore/explore3-51116214766` | 51116214766 | Intel Xeon 6975P-C | the same                                                                                 |
| `explore/explore4-51128680848` | 51128680848 | Intel Xeon 6975P-C | shorter follower spins (the leader keeps its 50 µs)                                      |
| `explore/explore4-51128729460` | 51128729460 | AMD EPYC 7763      | the same                                                                                 |

`explore/summary.json` holds every figure below as each variant's lowest
and highest plain run. It comes from `python3 -I explore/summarize.py`,
which leaves out the timed and perf runs.

## What they show

**The unchanged build depends on the CPU.** C ran at:

- 475,284 to 547,344 writes/s on the Xeon 6975P-C (6 runs, 3 jobs);
- 322,336 to 341,067 on the EPYC 7763 (4 runs, 2 jobs);
- 387,685 to 427,912 on the EPYC 9V45 (2 runs).

On the 7763, 500k would need about 1.5x.

**Parking instead of spinning is far slower.** With `handoff_spin` at 0,
every wait parks at once, and C fell to:

- 65,080 to 65,111 writes/s on the 7763;
- 93,872 to 97,420 on the 9V45.

**A pause-instruction spin is slower at every length.** It spins with
`spin_loop()` before the yield loop. On the Xeon 6975P-C, both jobs, both
orders:

| Pause before the yield loop | writes/s           |
| --------------------------- | ------------------ |
| none (base)                 | 475,284 to 547,344 |
| 1 µs                        | 384,443 to 413,716 |
| 3 µs                        | 315,521 to 324,157 |
| 10 µs                       | 200,661 to 202,172 |
| 50 µs                       | 49,610 to 50,154   |

**Shorter follower spins are no faster.** The leader keeps its 50 µs lock
spin; both orders:

| Follower spin             | Xeon 6975P-C       | EPYC 7763          |
| ------------------------- | ------------------ | ------------------ |
| 50 µs (base)              | 495,298 to 516,335 | 325,359 to 326,309 |
| 20 µs                     | 494,447 to 499,166 | 316,391 to 318,746 |
| 5 µs                      | 338,565 to 348,887 | 100,682 to 101,328 |
| 0                         | 171,249 to 171,645 | 64,515 to 65,049   |
| 0 in `wait_visible` alone | 176,168 to 177,623 | 71,761 to 72,561   |

**The other settings, one run each, are outside the row's definition or
within the noise.**

| Setting               | EPYC 7763 | EPYC 9V45 |
| --------------------- | --------- | --------- |
| no compaction         | 393,818   | 517,141   |
| 4 client threads      | 379,167   | 457,071   |
| `handoff_spin` 200 µs | 343,087   | 415,421   |
| 4 immutable memtables | 337,493   | 423,468   |
| 2 compaction threads  | 329,012   | 424,779   |

No compaction and 4 client threads are outside the row's definition. Of the other three, all are inside the
base runs' range on the same runner except `handoff_spin` 200 µs on the
7763, one run 0.6% above it (343,087 against 341,067).

**The profile** (perf, 8 s, explore2's `children-c.txt` for the
yield and insert shares, `by-thread-c.txt` for idle, the `swapper`
thread):

| Share of samples               | EPYC 7763 | EPYC 9V45 |
| ------------------------------ | --------- | --------- |
| under `sched_yield`            | 45%       | 39%       |
| C's own inserts (`insert_own`) | 14%       | 13%       |
| idle                           | 3%         | 21%       |

The yield loop costs a syscall and a context switch, but every attempt
here to spin less or park sooner made C slower. The thread being waited
on needs the vCPU that the yield gives up.

## Close

No variant inside the row's definition reached 500k on an AMD runner, so
no variant was scored. On the EPYC 7763 none reached it at all (the
highest, with compaction off, was 393,818); on the EPYC 9V45 only
compaction off did (517,141), which the row's definition excludes. The
500k writes/s row closes as missed for Dec to Feb: one scored attempt
(PR 170), then exploration (6 unscored jobs) found no change reaching
500k on the EPYC 7763.
