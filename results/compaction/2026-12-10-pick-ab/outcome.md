# Round-robin against min-overlap file picking (outcome, Dec 10)

> **Dec 16 note: RocksDB's build.** This run had no RocksDB arm. The RocksDB amplification it quotes comes from Dec 10 runner runs that built RocksDB for rustc's default x86 target, so its CRC32C ran in software; those are byte counts, which stand. See the [audit](../../../docs/rocksdb-build-audit.md).

Offload run 48582879810 (created 15:38:30Z; the prediction's branch was
created at 15:38:19Z), on 63948c4 (main's code plus the prediction), one
GitHub runner: AMD EPYC 9V45, 4 vCPUs, Linux 7.0. 1 compaction thread,
`--compaction-pick rr` against `min`, the order alternating by round.
Script and output: `runner/run-48582879810.txt`; rows: `runner/pick-1m.jsonl`
(72) and `runner/pick-10m.jsonl` (16); ratios by order and verdicts:
`runner/summary.json`.

Ratios are min-overlap over round-robin, medians, given as (rounds where
round-robin ran first / rounds where min-overlap ran first).

## Against the prediction

| measure                                       | predicted      | measured                              | verdict                 |
| --------------------------------------------- | -------------- | ------------------------------------- | ----------------------- |
| write amp after the settle, 1M, A and F       | 0.84x to 0.92x | A 0.830 / 0.837, F 0.830 / 0.830      | missed, below the range |
| the same, B to E                              | 0.90x to 1.02x | 0.983 to 1.001                        | held                    |
| write amp at the end of the run, 10M, A and F | 0.88x to 0.97x | A 0.995 / 0.988, F 1.005 / 0.996      | missed: no difference   |
| space amp after the settle, 1M                | 0.95x to 1.10x | 1.000 (B to E), 1.063 to 1.070 (A, F) | held                    |
| ops/s, every workload, both passes            | 0.90x to 1.10x | 0.948 to 1.061                        | held                    |
| read p99, 1M                                  | 0.80x to 1.25x | 0.926 to 1.030                        | held                    |

**Decision, by the rule fixed before the run: the default stays
round-robin.** Write amplification is not below 0.95x at 10,000,000
operations on A or F, in either order.

## What the difference is

At 1,000,000 operations the two picks end the run phase close together
(write amp 3.53 round-robin, 3.51 and 3.49 min-overlap on A and F; ratio
0.98x to 1.00x). The difference is in the settle that follows: round-robin's compacts 0.64 to 0.99 of the client's bytes, in 3.9 to 9.8 seconds;
min-overlap's 0.28 to 0.45, in 1.9 to 3.1 seconds. Settled, round-robin is at
4.53 and min-overlap at 3.76 to 3.77. So min-overlap leaves less compaction
owed at that moment; how much of that a store under steady load would ever
pay is what the 10M pass was for, and there the two are the same: write
amplification 2.81 to 2.88 against 2.77 to 2.84, with 339 to 473 write
stalls a run and 135 to 566 MB outside the tree's levels at the end on both. This runner's compaction was behind the client at 10M operations,
where the Dec 10 statistics-off runner's had no stalls (and there 1 thread
with min-overlap was at 1.09x RocksDB's against round-robin's 1.17x). The
10M comparison here was read at the end of the run, without a settle.

The README's settled 1M figures (the default at 1.28x RocksDB's) came from
another runner (`results/compaction/2026-12-10-offtree/`), whose rows show the
same pattern more weakly: medians over A and F, at the end of the run
round-robin 3.70, min-overlap 3.55, RocksDB 3.13; after the settle 4.36,
3.79 and 3.41, round-robin's settle compacting 0.36 to 1.07 of the client's
bytes and min-overlap's 0.28 to 0.32. There the default is above RocksDB by
about 1.18x at the end of the run and 1.28x settled, so the settle is part
of its gap, not most of it.

Not measured: a 10M pass with a settle, and a runner where compaction keeps
up at 10M; either could separate the picks where this run did not.

## Limits

One runner, 6 rounds at 1M and 4 at 10M, 1 compaction thread only, A to F
at 1,000,000 records. Throughput on a shared runner is only compared
between the two picks in the same job, by order, not reported as a figure.
