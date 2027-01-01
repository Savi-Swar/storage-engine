# The table-handle fix: does it slow anything, and does it hold memory?

Written Jan 1, 2027, before any run of either part. Base is main 899762a; head
is the commit the scripts are dispatched at (this branch, with the fix). Same
runner type for both: GitHub's `ubuntu-24.04`, 4 vCPUs. Nothing here compares
this engine with RocksDB.

The fix: a table deleted by compaction leaves the table cache when its last
reader is done. Before it, up to 1,000 deleted tables stayed open, with their
index, filter, descriptor and disk space.

## Part 1: speed, old build against new (`ab.sh`, `score.py ab`)

Two jobs, one after the other, each on its own runner. In each job both builds
run every workload in 6 rounds: base first in rounds 1, 3, 5 and head first in
2, 4, 6. Every run starts on an empty directory after a page cache drop.

| workload | what runs | figures judged |
|---|---|---|
| `f100` | `fillrandom`, 8,000,000 records of 100 B, 8 threads | writes/s |
| `f1000` | `fillrandom`, 1,500,000 records of 1000 B, 8 threads | writes/s |
| `heavy` | `fillrandom`, 16,000,000 records of 100 B, 8 threads, 16 MiB memtable: 4 times the tables, so 4 times the deletions | writes/s, and records over load plus settle time |
| `read` | YCSB B (95% reads), 1,000,000 records of 1000 B, 4 threads, 5 s warmup, 30 s measured | ops/s, and read p99 |

Each round gives one ratio, head over base. A cell is one figure in one run
order, pooled over the two jobs: 6 ratios, judged by their median.

**The bound.** Every rate cell at or above **0.95**, and both p99 cells at or
below **1.10**. All 12 cells must pass. 0.95 because the fix removes a
correctness and resource bug, so a loss of up to 5% is worth it, and because a
smaller loss is about what these runners can resolve.

- All pass: the fix may merge, as far as speed goes.
- Any cell fails: it does not merge. I report it with both jobs' ratios.
  No job is run again for its numbers.
- A job that is void (a failed run or build, or another commit) is run once
  more; a second void ends this part as "not measured".

Each job's own medians and the spread of the base build across its rounds are
reported beside the cells. They decide nothing.

I expect no cell beyond 0.97 to 1.05. A reason it could be slower: closing a
deleted 64 MiB file now frees its blocks during the run, on the thread that
let go of it last. A reason it could be faster: pages of deleted files no
longer wait to be written.

## Part 2: memory, a 72,000,000-record fill under 1.5 GiB (`mem.sh`, `score.py mem`)

One job after part 1. `examples/memgrowth.rs` (100 B values, default options)
in a cgroup with `memory.max` 1,610,612,736 and no swap. It is the fill the
kernel killed in `results/2027-01-01-ltm-fsync-h2h-1536m/`, with another key
format. Three runs:

1. **head**, judged;
2. **base**, to see the old cause at this size. I expect it to be killed;
3. **head with `MALLOC_ARENA_MAX=1`**, judged by nothing: does one allocator
   arena shrink the part of resident memory that is not live?

**Judged on the cause, for run 1:**

- it finishes, with every row read back;
- **deleted files still open: at most 2** in every 1 s sample (one that is
  being closed as the sample is taken);
- **index and filter memory follows the live tables:** live heap in
  allocations of 16 KiB or more is at most 1.6 MiB for each live table plus
  40 MiB, in every sample. A full table of these records has about 1.4 MiB of
  index and filter; the 40 MiB is for write buffers, a compaction's output
  and tables that are open but not yet in the level counts.

**Expected peak: 750 MiB** of anonymous memory. Live: 256 MiB block cache,
up to 193 MiB of memtables, about 180 MiB for some 150 live tables, and 20 MiB
of buffers, so about 650. The rest is what the allocator keeps. In the read-back
the memtables are gone, and the first dry run showed about 250 MiB there that
live memory does not explain, which ends near the same figure.

If the three conditions hold but the peak passes **1,000 MiB**, something else
grows: the fix does not merge before that is reported and decided.

## Addendum, Jan 1, before any run of either part

After this text was written and before it was pushed, both builds ran a
24,000,000-record fill on a laptop, twice each
(`results/memory/2027-01-01-before/`): load times 61 and 72 s for base, 63 and
67 s for head. The bounds were set before that and are unchanged.

## Addendum 2, Jan 1, before any run of either part

From the verifier's read of the scripts. The workloads, the bounds and the
four memory conditions are unchanged.

- **Builds.** `score.py` takes the dispatched commit and is void unless each
  job's `machine.txt` says it built base 899762a and that commit, and they
  differ. The same job given twice is void.
- **The memory limit.** A run is void unless its cgroup's own peak is at least
  the process's highest resident sample, and at most the limit. That shows the
  process was inside.
- **A dry job first**, with both scripts at `SIZE=dry` (about a twentieth of
  the data in part 1, 8,000,000 records in part 2), to find script errors on a
  runner. Its figures are not results, and the scorer refuses them without
  `--dry`. If it finds a script error, the fix is committed before part 1 and
  listed here.
- **Time.** From the laptop's rates and the Dec 30 runner fills I expect about
  45 minutes for a part 1 job and 30 for part 2. Pessimistic: 80 and 70,
  builds included. Caps: 170 and 150 minutes, and 60 for the dry
  job.
- **What the runners resolve.** The plan gave no source for "about what these
  runners can resolve". The Dec 30 comparisons ran one build of this engine 4
  times on each of 6 runners: highest less lowest over the median was 1.3% to
  4.9% for `fillseq` and 1.8% to 13.1% for `fillrandom`, both at 100 B. On
  YCSB B, 6 runs on one runner spread 7.1%. So one pair cannot show a 5%
  loss. The median of 6 is steadier, but no earlier run measured by how much,
  and a cell may fail by noise alone. If one does, the fix still does not
  merge on this plan: I report it.

## Outcome

Written Jan 1, 2027. Every job ran at 17e8bc9, whose engine source, example
and scripts are the ones that merge. No job was void and none was repeated.
Raw output is in `runner/`, less the build and per-run logs; `score.py` gives
`scored-ab.txt` and `scored-mem.txt` from it, and a test checks that it does.

**Dry job** (offload run 53152113994, rc 0): no script error.

### Part 1, speed: all 12 cells pass

Offload runs 53153338250 (Intel Xeon 6975P-C) and 53158032901 (AMD EPYC
9V45). Ratios are head over base; p99 is better below 1.

| figure | first | median of 6 | job medians | lowest to highest | |
|---|---|---|---|---|---|
| f100 writes/s | base | 1.0250 | 1.0224, 1.0275 | 0.9767 to 1.0560 | ok |
| f100 writes/s | head | 1.0198 | 1.0233, 0.9243 | 0.9098 to 1.0292 | ok |
| f1000 writes/s | base | 1.0148 | 0.9757, 1.0382 | 0.9698 to 1.1128 | ok |
| f1000 writes/s | head | 1.0003 | 0.9993, 1.0219 | 0.9693 to 1.0237 | ok |
| heavy settled records/s | base | 1.0145 | 0.9931, 1.0155 | 0.9467 to 1.0368 | ok |
| heavy settled records/s | head | 0.9889 | 0.9618, 1.0086 | 0.9594 to 1.1038 | ok |
| heavy writes/s | base | 1.0170 | 1.0295, 1.0045 | 0.9044 to 1.0688 | ok |
| heavy writes/s | head | 0.9918 | 0.9917, 1.0760 | 0.9755 to 1.0972 | ok |
| read ops/s | base | 1.0070 | 1.0117, 1.0022 | 0.9840 to 1.0587 | ok |
| read ops/s | head | 1.0113 | 1.0051, 1.0176 | 0.9366 to 1.0429 | ok |
| read p99 | base | 0.9668 | 0.9740, 0.9359 | 0.9249 to 0.9972 | ok |
| read p99 | head | 0.9779 | 0.9770, 0.9815 | 0.9233 to 1.0565 | ok |

- **One cell was past the bound in one job:** `f100` with head first was
  0.9243 in job 2 (1.0233 in job 1), and 1.0275 in the other order of job 2.
  The plan judges the pooled median, so it passes. That runner was the noisier
  one: its base build alone spread by 24.8% on `f100`, against 11.5% in job 1.
- So these runs show no loss as large as the bound. They cannot rule out one
  of a few percent.
- I expected every cell within 0.97 to 1.05. All are, except the p99 at
  0.9668 with base first, which is on the better side.
- At a 2 s sample, base had at most 468 and 478 deleted tables open, and head
  none.

### Part 2, memory: all four conditions hold

Offload run 53163441509 (AMD EPYC 9V74), 72,000,000 records of 100 B under
1.5 GiB.

| | ended | highest resident | most deleted tables open | disk they held | highest index, filter and buffer memory |
|---|---|---|---|---|---|
| head | finished, every row read back | 805 MiB | 0 | 0 | 186 MiB |
| base | killed by the kernel in the read-back | 1,502 MiB at the last sample | 890 | 47.5 GiB | 955 MiB |
| head, one allocator arena | finished, every row read back | 544 MiB | 0 | 0 | 186 MiB |

- **The cause is gone:** no deleted table was open at any sample. Large
  allocations stayed within 1.6 MiB for each live table plus 11 MiB, where 40
  was allowed.
- **The peak was 805 MiB, not the 750 I expected.** Live memory at the peak
  was 446 MiB, less than the 650 I had added up, because the memtables are
  empty by the time the read-back opens every table. Memory that is resident
  but not live was 360 MiB, more than I allowed for.
- **The unexplained 250 MiB stays unexplained.** With one allocator arena the
  peak in one run was 544 MiB. That fits freed memory held in several arenas,
  but one run of each does not show it: while compaction settled, the default
  run held less memory that was not live (at most 96 MiB) than the one-arena
  run (191 MiB). Only the read-back differs the other way. The engine's
  default is unchanged.
- **Index and filter memory still grows with the live tables,** about 1.3 MiB
  each here, up to `max_open_files` of them. The fix removes the dead ones.
- **Base loaded faster here:** 366 s, against 407 s for head and 402 s for
  head with one arena, so head took 10% to 11% longer. This part was not
  designed to compare speed: base ran once, the order was fixed, and base
  alone varied by up to 31.1% between rounds in part 1. Part 1's 16,000,000
  record fills and the laptop's 24,000,000 record pairs show no such gap. A
  real cost that appears only in larger fills, or only under a memory limit,
  is not ruled out. (Measured later the same day, in
  `results/memory/2027-01-01-fill-72m/`: on a Xeon 6975P-C the gap did not
  repeat, in three pairs at 8 GiB and three at 1.5 GiB. This run's EPYC 9V74
  was not drawn again.)
