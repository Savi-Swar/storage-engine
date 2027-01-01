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
