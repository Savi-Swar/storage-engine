# Does the table-handle fix slow a 72,000,000-record fill?

Written Jan 1, 2027, before any run. In the fix's memory check
(`results/memory/2027-01-01-table-handle-fix/`), 72,000,000 records under
1.5 GiB loaded in 407 s and 402 s with the fix and in 366 s without it. That
was one run of the old build, in a fixed order, in a part that judged memory
only. This job compares the two at that size. The fix is already on main and
stays there whatever this says: the old build is killed in that fill and can
take files from under an older iterator.

## What runs

One job on one `ubuntu-24.04` runner with 4 vCPUs. Base is 899762a, head is
the commit the job is dispatched at, whose engine source is main's with the
fix. Both run `examples/memgrowth.rs`, the program that showed the gap, with
100 B values and default options, on an empty directory after a page cache
drop, in a cgroup without swap.

1. **Try-out:** 1,000,000 records with each build. If either fails, the job
   stops there.
2. **Three pairs at 8 GiB:** base then head, head then base, base then head.
3. **Head alone at 1.5 GiB,** up to three fills, each started only if the job
   is less than 105 minutes old.

**Why 8 GiB.** The old build was killed at 1.5 GiB, so that limit can void its
runs. The most it can hold is about 2 GiB: 1,000 open tables at 1.07 MiB,
256 MiB of block cache, 193 MiB of memtables and the 360 MiB or so the
allocator kept. Under 8 GiB either build has at least 6 GiB left for the page
cache, so this tests the size of the fill and not memory pressure.

## What is judged

Each pair gives a ratio of rates, head over base (base's seconds over
head's), for two figures:

- **load:** seconds until the last record is written;
- **settled:** seconds until compaction has nothing left to do.

The timeline has one sample a second, so a time near 400 s is good to 0.3%.

| verdict | when |
|---|---|
| **within the bound** | the median of the three ratios is at least 0.95, and so is the median in each run order, and neither build's three times spread by more than 10% of their median |
| **slower** | the median of the three ratios is under 0.95, and every head run took longer than every base run |
| **not settled** | anything else |

Each figure gets its own verdict, and the worse one is the job's: slower, then
not settled, then within. Base goes first in two pairs and head in one, so
"each run order" is a median of two ratios and a single one.

**What I will say, decided now:**

- **Within the bound:** no loss of 5% or more at this size. The 366 s was not
  a cost of the fix, as far as three pairs show.
- **Slower, median under 0.90:** the fix costs that much here. I look for
  where the time goes, and the README says that the published write ratios to
  RocksDB are from the older build and by how much the current one differs.
- **Slower, median from 0.90 to 0.95:** the same words and the same work. A
  loss past the bound is a loss. I add that three pairs on one runner give its
  size only roughly.
- **Not settled,** too noisy or the orders disagree: the README's Limits say
  that a loss at this size is not ruled out, and how large the lowest ratio
  was. I ask before running more.
- No run is repeated for its numbers. A failed run or another commit makes the
  job void, and a void job is run once more.

**The 1.5 GiB fills have no bound.** They ran after the pairs, not between
them. I report their median load time over head's at 8 GiB, as a sign of what
the limit costs.

I expect within the bound, at 0.97 to 1.02: the speed jobs' 16,000,000-record
fills and a laptop's 24,000,000-record pairs showed no gap. A loss would most
likely come from freeing the blocks of deleted files, which the old build put
off until it exited.

## Time

About 8 minutes a fill, so 50 for the pairs, 25 for the fills at 1.5 GiB and 5
for the builds: 80 minutes. Pessimistic: 12 minutes a fill, so the pairs end
after 77 and the last of the later fills after 113. The cap is 120. Each run's
output is written as it goes, so a cut job still scores if its pairs are
complete.
