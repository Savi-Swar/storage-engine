# Where C's readers yield, with whole stacks (outcome)

**By the rule fixed before the run: one bucket holds at least half of
pin's switch-outs, the block cache (94.5%), so the next change goes after
the block cache's shard lock**, with its own prediction and an order-split
A/B of C's read p99 on this runner model. On main, as shipped, the table
cache holds most of them (85.4%), which the prediction did not expect.

Provenance: the prediction was committed at 7d39a1c and pushed at 14:09Z
on Dec 11; addenda followed at 7d44f51 (gate on the tail, not the runner
model), c1bc479 (the `ycsb-main` comm bug) and 0473540 (DWARF did not
unwind; frame pointers; a smoke run first), each pushed before the
dispatches it covers. Ten dispatches in all, every log in `runner/`:

| offload run | runner model              | what happened                                                                       |
| ----------- | ------------------------- | ----------------------------------------------------------------------------------- |
| 48799296543 | AMD EPYC 7763             | not a Xeon 6975P-C (model guard), no build                                          |
| 48799683540 | AMD EPYC 9V45             | same                                                                                |
| 48800065130 | Intel Xeon 6975P-C        | setup failed: 403 fetching the pin commit by SHA                                    |
| 48800523378 | AMD EPYC 9V74             | model guard, no build                                                               |
| 48800909610 | AMD EPYC 7763             | model guard, no build                                                               |
| 48801294837 | Intel Xeon Platinum 8370C | model guard, no build                                                               |
| 48802052255 | Intel Xeon 6975P-C        | gate passed (main p99 160.9 us); no buckets: comm was `ycsb-main`                   |
| 48803100149 | Intel Xeon 6975P-C        | gate passed (159.7 us); DWARF stacks 0.4% unwound: inconclusive                     |
| 48804312401 | AMD EPYC 9V74             | ungated frame-pointer smoke run (200,000 records), 99.3% unwound; not a measurement |
| 48804874817 | Intel Xeon 6975P-C        | **the decision run**: gate passed (109.8 us), 100% and 99.9% unwound                |

The decision run's buckets are in `runner/buckets-main.json` and
`runner/buckets-pin.json` (from `buckets.py`, unchanged since 7d39a1c);
its rows and full output are in `runner/run-48804874817.txt`. Both
binaries there were built with frame pointers, which the shipped build
does not have; the run is a profile and is not timed against anything.

## Against the prediction (decision run, 3,000,000 operations of C each)

| measure                                     | predicted    | measured               | verdict       |
| ------------------------------------------- | ------------ | ---------------------- | ------------- |
| switch-outs that are `sched_yield`          | 90% or more  | main 98.9%, pin 93.5%  | held          |
| switch-outs that reach an `lsm` frame       | 80% or more  | main 100.0%, pin 99.9% | held          |
| main: block cache share                     | 40% or more  | 13.7%                  | missed        |
| main: table cache share                     | 20% to 60%   | 85.4%                  | missed: above |
| pin: block cache share                      | 70% or more  | 94.5%                  | held          |
| pin: table cache share                      | 5% or less   | 0.0%                   | held          |
| `RwLock` share, each binary                 | 10% or less  | 0.0%, 0.0%             | held          |
| pin's switch-outs per operation over main's | 0.5x to 1.0x | 0.20x                  | missed: below |

## What it says (switch-outs, most of them yields)

- **Nearly all of the switch-outs are on the two caches' shard locks:**
  99.1% of main's and 94.5% of pin's. On main,
  424,480 client switch-outs (0.14 per operation): 362,560 under the table
  cache's `open_table`, 58,221 under the block cache. With the table cache
  off the read path (pin), 85,311 (0.028 per operation), of which 69,861
  are under the block cache's `get` (a hit, which takes the shard mutex to
  move the entry to the front of the LRU list) and 10,764 under its
  `insert` (after a miss). None are under a `RwLock`, and none under the
  memtable. Of pin's remainder, 2,129 are `Arc<Block>::drop_slow` under
  the block cache's `insert` (see Limits), and 2,032 are under `read_raw`,
  which takes no lock, so most likely block reads rather than yields; 93.5%
  of pin's switch-outs are `sched_yield` (98.9% of main's).
- **Fewer yields did not shorten the tail.** Pin yielded a fifth as often
  as main, and its read p99 in this run was 135.8 us against main's 109.8
  us; in the timed A/B (`results/2026-12-11-pin-tables/`) it was 0.98x
  main's. One reading, not measured here: a yield on 4 vCPUs shared by 8
  client threads costs the yielding read on the order of 100 us, so as
  long as more than about 1% of reads yield at least once, the p99 is that
  cost, however many there are. Main yields about 14 times per 100
  operations, pin about 3. If that reading is right, a change moves C's
  p99 only if it brings the yields below about 1 per 100 operations.
- **What is not the cause.** No `yield_now`, crossbeam `snooze` or spin
  loop of the engine's own is on the read path; the yields are
  `parking_lot`'s `SpinWait` (3 spins, then up to 7 `sched_yield` before
  it parks), which every contended `parking_lot` `Mutex` goes through. The
  block reads (`read_raw`) happen outside the shard lock already.
- **Runner models and C's tail (main, read p99).** Intel Xeon 6975P-C:
  110 to 161 us in the three profiled runs here (104 to 144 us in the
  pin-tables A/B). AMD EPYC 9V74: 21 to 28 us (pin-tables first run). The
  EPYC 7763, EPYC 9V45 and Xeon Platinum 8370C runs exited before
  building, so their tails are not measured.

## Limits

One decision run per binary, 3,000,000 operations, with `perf` attached,
from frame-pointer builds, not the shipped one; the runs are not timed
against anything. The bucket rule takes the first frame containing
`lsm::`, which also matches generic frames such as `Arc<lsm::...>`: pin's
2,129 `Arc<Block>::drop_slow` switch-outs under the block cache's `insert`
were counted as an `lsm` frame with no lock, not as the block cache. The
shares above are the rule's, as computed. The link between the yield rate and the p99 is a reading, to be
tested by the next change's prediction.
