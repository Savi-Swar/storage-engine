# Prediction: the memtable insert on its own (Dec 14)

Written and pushed before any runner job of this benchmark was dispatched.

## Why

The gap split (`../2026-12-14-gap-split/outcome.md`) found that random
keys add time to each write in the serial part of this engine's write
path, with compaction off, no stall, and CPUs idle:

| CPU (runner)       | fillseq, with compaction off | fillrandom, with compaction off | F: random keys add |
| ------------------ | ---------------------------- | ------------------------------- | ------------------ |
| AMD EPYC 9V45      | 2.63 µs a write              | 4.53 µs                         | 1.90 µs            |
| Intel Xeon 6975P-C | 2.13 µs                      | 4.56 µs                         | 2.43 µs            |

The likely place is the memtable insert, which the group's leader does
for every record of its group (`src/db.rs`). That was inferred, not
measured. This run measures the insert alone.

## What runs

`src/bin/membench.rs`, through `job.sh`, on free GitHub runners with
`~/Projects/bin/offload`. Three jobs, dispatched together; which CPU each
lands on is the runner pool's choice. Each job runs 10 rounds. A round
fills fresh memtables to the fill's size (64 MiB, about 262,000 records of
a 20-byte key and a 100-byte value), one per arm, and times each fill:

- `seq`: the fillseq keys, ascending.
- `rand`: the fillrandom keys.
- `alloc`: the insert's allocations with no skiplist (a stand-in).

After `seq` and `rand`, every key is looked up again on the full table:
the insert's search alone, at full size. Odd rounds run seq, rand, alloc;
even rounds alloc, rand, seq. Each order is scored on its own.

Definitions, all on medians over the rounds of one order:

- E = rand's ns per insert minus seq's: what random keys add to an insert.
- Search share = (rand's ns per seek minus seq's) / E.
- Noise floor = the widest (max - min) / median of one arm's insert time
  in one order.

## What I have seen already

One smoke run on the Mac (Apple Silicon, on battery, 2 rounds, not a
measurement, not committed): seq 147 and 124 ns per insert, rand 554 and
685 ns, alloc 55 and 44 ns, seek seq 108 and 107 ns, seek rand 691 and
696 ns. E 407 and 561 ns; search share 1.43 and 1.05. The ranges below
were written after seeing it.

## Predictions

Each holds or misses for each job and each order on its own.

1. E is 0.3 to 2.5 µs. (70%)
2. The search share is 0.8 to 1.6: the search is what random keys make
   slower, not the allocation or the linking. (70%)
3. alloc's ns per insert is under 0.15 of rand's. (80%)
4. seq's insert is under 300 ns. (75%)
5. On a job whose CPU the gap split measured (the two above), E / F is 0.2
   to 0.8: the insert alone is part of the fill's extra time, not all of
   it. In the fill other threads share the cache with the leader, which
   this bench does not reproduce. Not scored on other CPUs. (55%)
6. The noise floor is under 20%. (75%)
7. The bench's tests pass and the run exits 0 (every seek finds its key).
   (95%)

## What the result decides

One change, picked before seeing the runners' numbers:

- If on every job, in both orders, the search share is 0.6 or more and E
  is 0.3 µs or more, and on any job with a CPU the gap split measured
  E / F is 0.2 or more: the change is to make the search touch fewer cache
  lines, by keeping the key's bytes inside the node (one allocation per
  node instead of three). Each node visited then costs one cache line to
  compare instead of two. It gets its own prediction before it is built.
- If alloc's insert is 0.3 or more of rand's in both orders on every job:
  the change is fewer allocations per insert.
- Otherwise no change is picked from this run.

## What it cannot show

- The fill's conditions: other threads building values, the flush thread
  reading the previous memtable, the WAL. The bench is one thread alone.
- Why random keys cost what they cost (cache misses or branch misses):
  it times, it does not count.
- `alloc` is a stand-in with the same sizes; the node type is private.
