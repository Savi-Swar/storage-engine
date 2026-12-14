# Prediction: the key's bytes inside the memtable node (Dec 14)

Written and pushed before the change is built.

## Why

The memtable insert benchmark (`../2026-12-14-memtable-insert/outcome.md`)
found that random keys make an insert 0.65 to 1.22 µs slower on three
Intel runners, and that the insert's search is all of that. Its
pre-written rule picked one change: keep the key's bytes inside the
skiplist node.

Today a node is one allocation holding two boxed slices (key, value) and
twelve next pointers, and the key and the value are two more allocations.
The search compares the target with the key of each node it visits, so
each visit loads the node's line and then the key's, which is elsewhere
in memory.

## The change

One allocation per node, 64-byte aligned:

| Offset                   | Field                                      |
| ------------------------ | ------------------------------------------ |
| 0                        | key length and value length (4 bytes each) |
| 8                        | the key's bytes                            |
| 8 + key, rounded up to 8 | twelve next pointers                       |
| after them               | the value's bytes                          |

With the fill's 28-byte internal keys, the key is at bytes 8 to 35 and
next pointers 0 to 2 at bytes 40 to 63, in the node's first cache line. A
visit at levels 0 to 2 then loads one line instead of two; at higher
levels, two lines that are next to each other.

What stays as it is:

- The memtable's size accounting. Each record is still charged its key,
  its value and 128 bytes, the old node's size, so a memtable holds the
  same records and the engine flushes at the same points.
- Twelve next pointers in every node (not one per level of its height),
  the height distribution, and the search code.
- The single writer, readers without locks, and the memory order of every
  load and store.

## What runs

`job.sh` on free GitHub runners through `~/Projects/bin/offload`, three
jobs dispatched together, each building B (the engine before the change,
at 12e93e0) and C (the commit checked out) on the same runner:

- C's memtable tests and both benches' tests; the memtable's tests under
  Miri (nightly), which checks the unsafe code for undefined behaviour.
- membench, 10 rounds, one round of each binary per round.
- The fill for this engine only, the gap split's flags (4M records, 100 B
  values, 8 threads): fillrandom (R), fillrandom with no compaction (N),
  fillseq (S), 4 rounds.

B runs first in odd rounds and C in even rounds; each order is scored on
its own. Ratios are C / B paired within a round, then the median over the
rounds of one order. The noise floor is the widest (max - min) / median
of one binary in one arm or cell and one order.

## Predictions

Each holds or misses for each job and each order on its own.

1. membench, rand insert: C / B is 0.55 to 0.90. (65%)
2. membench, rand seek: C / B is 0.50 to 0.90. (65%)
3. membench, seq insert: C / B is 0.70 to 1.05: one allocation instead of
   three, no worse in order. (70%)
4. Fill R, this engine's writes/s: C / B is 1.02 to 1.15. (55%)
5. Fill N: C / B is 1.02 to 1.15. (55%)
6. Fill S: C / B is 0.97 to 1.10. (70%)
7. B and C flush the same number of times in every cell. (90%)
8. Write amplification within 2% between B and C in every cell. (85%)
9. C's tests and Miri pass, every run exits 0 and every fill verifies
   its 4M rows. (85%)

## What the result decides

The change merges only if:

- prediction 9 holds on every job;
- on every job, in both orders, fill R's C / B is above 1.0 and its gain
  is larger than that job's noise floor;
- and on every job, in both orders, fill S's C / B is not below 1.0 by
  more than the noise floor.

Otherwise the change does not merge: the outcome is committed and the
engine stays as it is.

## What it cannot show

- The AMD EPYC 9V45, unless a job lands on it.
- Why the fill gains what it gains: the fill's random-key extra time was
  0.31 the insert's on the one CPU measured both ways, so most of it is
  elsewhere.
- Memory use: the accounting is held fixed on purpose, so the bytes a
  memtable really takes fall (one allocation of about 240 bytes instead
  of 128 plus two more) without the engine using that room.
