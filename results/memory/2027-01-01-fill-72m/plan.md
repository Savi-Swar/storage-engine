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

1. **Try-out:** 1,000,000 records with each build, and 8,000,000 at 1.5 GiB
   stopped after the load as in part 3. If any of it fails, the job stops
   there.
2. **Three pairs at 8 GiB:** base then head, head then base, base then head.
3. **Up to three pairs at 1.5 GiB,** in the same order, load only: each fill is
   stopped when its last record is written. This is the limit the gap showed
   at, and the old build finishes the load there. A pair starts only if the
   job is less than 97 minutes old.

**Why 8 GiB.** The old build was killed at 1.5 GiB, so that limit can void its
runs. The most it can hold is about 2 GiB: 1,000 open tables at 1.07 MiB,
256 MiB of block cache, 193 MiB of memtables and the 360 MiB or so the
allocator kept. Under 8 GiB either build has at least 6 GiB left for the page
cache, so these pairs test the size of the fill and not memory pressure. They
say nothing about the 1.5 GiB limit, which is what part 3 is for.

**Disk.** The old build can hold up to 1,000 deleted tables, about 55 GiB, next
to about 12 GiB of live ones: 67 GiB. The job is void on a runner with less
than 78 GiB free after the builds. The last two runners had 84 and 88.

## What is judged

Only the pairs at 8 GiB. Each gives a ratio of rates, head over base (base's seconds over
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

- **Within the bound:** no loss of 5% or more was seen in three pairs at
  8 GiB. That does not clear the 366 s, which was at 1.5 GiB.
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

**The pairs at 1.5 GiB have no verdict,** because there may be only one. I
report every ratio. If head loads slower in every pair and the median is under
0.95, I say so in the README's Limits next to the verdict above, as a loss seen
under a tight memory limit, and look for the cause. If not, I say that the gap
did not repeat. With no pair finished, the 366 s stays an open question.

I expect within the bound, at 0.97 to 1.02: the speed jobs' 16,000,000-record
fills and a laptop's 24,000,000-record pairs showed no gap. A loss would most
likely come from freeing the blocks of deleted files, which the old build put
off until it exited.

## Time

About 8 minutes a fill at 8 GiB and 7 for a load at 1.5 GiB: 5 for the builds,
50 for the pairs, 42 for the later ones, 97 in all. Pessimistic: 12 and 10, so
the pairs end after 77 and one later pair after 97. The cap is 120, because
two hours is what this job was given. That is 1.5 times the pessimistic end of
the judged part. Each run's output is written as it goes, so a cut job still
scores if its judged pairs are complete.

## Outcome

Offload run 53172109337, Jan 1, 2027, at commit 4edad56, on an Intel Xeon
6975P-C. Everything above this heading is as it was at that commit. All 12
fills ran and none was killed for memory.

**Within the bound.** No loss of 5% or more was seen in three pairs at 8 GiB.
That does not clear the 366 s, which was at 1.5 GiB.

| figure | base, s | head, s | head's rate over base's | median | base first | head first |
|---|---|---|---|---|---|---|
| load | 247, 238, 239 | 240, 241, 239 | 1.0292, 0.9876, 1.0000 | 1.0000 | 1.0146 | 0.9876 |
| settled | 285, 281, 280 | 277, 277, 283 | 1.0289, 1.0144, 0.9894 | 1.0144 | 1.0091 | 1.0144 |

No build's three times spread by more than 3.8%.

**The gap did not repeat at 1.5 GiB on this Xeon 6975P-C.** The fix loaded in
245 s, 239 s and 241 s against 248 s, 253 s and 249 s for the old build: rate
ratios of 1.0122, 1.0586 and 1.0332. At 8 GiB one build's own times spread by
up to 3.8%, so only the second is beyond that, and this is not a claim that the
fix is faster. These pairs carry no verdict.

**What this does not settle.**

- The fills that showed the gap ran on an AMD EPYC 9V74, and this runner was a
  Xeon 6975P-C. A cost that shows only on that model is not ruled out.
- The 366 s itself is not explained. It was one run of the old build.
- The pairs at 1.5 GiB stop at the last record, so they say nothing about the
  compaction and the read-back after it. The old build was killed in the
  read-back.

The old build still showed its bug here: at 8 GiB it had 903 to 910 deleted
tables open at its peak, and at 1.5 GiB 758 to 804. The fix had none.

`scored.txt` is `score.py`'s output on `runner/`.
