# Outcome: the memtable insert on its own (Dec 14)

> **Dec 16 note: RocksDB's build.** This run had no RocksDB arm. The EPYC 9V45 result it names, this engine ahead of RocksDB, comes from `fillbench/2026-12-14-gap-split`, which built RocksDB for rustc's default x86 target, so its CRC32C ran in software; the EPYC 9V45 was not in the Dec 16 rerun. See the [audit](../../../docs/rocksdb-build-audit.md).

The prediction (`prediction.md`) was pushed at c3070e7 before the three
jobs were dispatched at 16:30Z, all at that commit.

**Result.** On all three runners, random keys make an insert into this
engine's memtable 0.65 to 1.22 µs slower than keys in order, and by
this run's measure the insert's search is most of that: looking the keys
up again on the full table costs random keys 1.09 to 1.27 times as much
extra. That measure reads high by an amount not measured here (below),
so "all of it" is not shown. The allocations are 5 to 6% of a random
insert. By the rule written beforehand the change is to keep the key's
bytes inside the skiplist node. On the one CPU the gap split also
measured (Xeon 6975P-C), the insert alone is 0.31 of the time random keys
add to a write in the fill, an estimate across two runs on two machines
of that model that could be 0.17 to 0.57 (below).

Commit 12e93e0's title says "the search is all of it"; the words in this
file are the ones that hold.

## Jobs

| Job | Offload run | CPU (4 vCPU)              | L3      | Rounds | rc  |
| --- | ----------- | ------------------------- | ------- | ------ | --- |
| 1   | 49335524925 | Intel Xeon Platinum 8573C | 260 MiB | 10     | 0   |
| 2   | 49335556258 | Intel Xeon 6975P-C        | 480 MiB | 10     | 0   |
| 3   | 49335589371 | Intel Xeon Platinum 8573C | 260 MiB | 10     | 0   |

No job landed on the AMD EPYC 9V45, so nothing here is about that CPU.
Each job built the bench, passed its 3 tests, and found every key again
in every round. Each runner folder holds `machine.txt` with `lscpu`, the
job's log `offload-log.txt`, the bench's output, its rows and
`summary.json` (`scripts/membench_table.py` on the rows; a test
regenerates it). `score.py` writes `scored.json` from the summaries.

## Figures

Medians over the 5 rounds of each order (seq first / alloc first), ns
per insert or per lookup:

| Job        | seq insert | rand insert | alloc   | seq seek  | rand seek   | E (rand - seq insert) | Search share |
| ---------- | ---------- | ----------- | ------- | --------- | ----------- | --------------------- | ------------ |
| 1, 8573C   | 195 / 196  | 1355 / 1413 | 73 / 74 | 170 / 169 | 1544 / 1569 | 1160 / 1217           | 1.18 / 1.15  |
| 2, 6975P-C | 133 / 133  | 897 / 889   | 45 / 43 | 118 / 118 | 1088 / 1079 | 765 / 756             | 1.27 / 1.27  |
| 3, 8573C   | 155 / 156  | 825 / 806   | 49 / 47 | 139 / 139 | 872 / 872   | 670 / 650             | 1.09 / 1.13  |

Both orders agree on every job, within 5%.

- **The search is most of it, by this measure.** The share divides the
  extra time of a lookup on the full table by the extra time of an insert
  averaged over a table growing from empty, so it reads high: a lookup
  on a small table costs less than on the full one. How much it reads
  high was not measured. A sweep of the memtable's size on one runner
  (`--memtable-mib`) would measure it; none was run. The rule's line
  (0.6) is met as the prediction defines the share.
- **Allocation is small.** The stand-in for the insert's three
  allocations costs 43 to 74 ns, 0.05 to 0.06 of a random insert.
- **The same CPU model differs by 1.8x between hosts.** Jobs 1 and 3 ran
  on the same model and measured E of 1.16 to 1.22 µs and 0.65 to 0.67
  µs. One job's figure is that machine's, not the CPU model's.
- **Against the fill, on the 6975P-C:** E is 0.76 µs and F, what random
  keys add to a write in the fill with compaction off, was 2.43 µs
  (`../2026-12-14-gap-split/scored.json`): E / F is 0.31 in both orders.
  E is this run's job 2 and F the gap split's job 49312449275, two hours
  earlier: two machines matched by CPU model. Jobs 1 and 3 above show two
  machines of one model 1.8 times apart, and within that factor E / F is
  0.17 to 0.57. So the insert is a part of the fill's extra time, and
  whether it is a third or more than half is not settled by this run. The fill differs
  from the bench in other threads sharing the cache, the flush thread
  reading the previous memtable, and the WAL.

## Predictions, scored

Each job and order was scored on its own; the two orders agree on every
cell, so each cell is one verdict. A test checks every verdict word
against `scored.json`.

| #   | Prediction                                               | Job 1, 8573C  | Job 2, 6975P-C      | Job 3, 8573C  |
| --- | -------------------------------------------------------- | ------------- | ------------------- | ------------- |
| 1   | E is 0.3 to 2.5 µs                                       | Held          | Held                | Held          |
| 2   | The search share is 0.8 to 1.6                           | Held          | Held                | Held          |
| 3   | alloc is under 0.15 of rand                              | Held          | Held                | Held          |
| 4   | seq's insert is under 300 ns                             | Held          | Held                | Held          |
| 5   | E / F is 0.2 to 0.8 where the gap split measured the CPU | not scored    | Held: 0.31 in both orders | not scored    |
| 6   | The noise floor is under 20%                             | Missed: 59.9% | Missed: 67.5%       | Missed: 64.1% |
| 7   | The tests pass and the run exits 0                       | Held          | Held                | Held          |

What I got wrong: the noise floor. On every job, seq and rand are slower
in round 1 than in any later round (seq 220 to 310 ns against 131 to 198
after it), which is what a process's first touch of fresh memory looks
like. The prediction's floor counts that round, so it missed on all
three. Without round 1 the floor is 14.8%, 4.5% and 3.4%. The decision
does not depend on round 1: the medians move by 1.2% at most without it, and
every figure the rule reads is far from its line (shares 1.09 to 1.27
against 0.6, E 650 to 1217 ns against 300).

## What the result decides

By the rule: every job, in both orders, has a search share of 0.6 or more
and E of 0.3 µs or more, and the one job on a CPU the gap split measured
has E / F 0.31, above 0.2. The change picked: key bytes inside the node.
That is, keep the key's bytes inside the skiplist node, so each node the
search visits costs one cache line to compare instead of two. The allocation line (0.3 of rand) is not
met anywhere (0.05 to 0.06).

That change can only reach the insert's share of the fill's extra time:
on the 6975P-C 0.31 of it by this run's estimate, 0.17 to 0.57 within the
machine-to-machine factor above. It gets its own prediction, on this
bench and on the fill, before it is built.

## What this does not show

- The AMD EPYC 9V45, where this engine was ahead of RocksDB in the fill.
- Why the search costs what it costs (cache misses, branch misses): the
  bench times, it does not count.
- That the key inline will halve the search: a node visited costs one
  line for the node and one for its key now, but how many of those lines
  are already in cache is not measured here.
- Two of three jobs ran on one CPU model, and those two disagree by 1.8x.
- How much of E the search is when both are taken over the same table
  sizes: the share as defined compares a full-table lookup with an
  insert averaged over the growth.
