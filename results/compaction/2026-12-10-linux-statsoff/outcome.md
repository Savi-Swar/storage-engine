# The Linux amplification study with RocksDB's statistics off (outcome, Dec 10)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software. The figures here are byte counts, which do not depend on how fast a checksum runs, though a faster RocksDB could be at a different point in its compactions when space is read. Any RocksDB run time here is from the slower build. Not rerun; see the [audit](../../../docs/rocksdb-build-audit.md).

Offload run 48547698810 (created 12:38:34Z, eight seconds after the
prediction's push at 12:38:26Z), on b6c0f44, one GitHub runner: AMD EPYC
7763, 4 vCPUs, Linux 7.0. The script and its output are in
`runner/run-48547698810.txt`; the 72 rows are `runner/ycsb-10m.jsonl` and
`runner/ycsb-1m.jsonl` (36 each: 4 of our configurations and RocksDB with
statistics on and off, A and F, 3 runs). `runner/summary.json` has the
medians, ratios and verdicts below. Tables by `scripts/amp_study_table.py`
on the committed rows; they equal the ones the runner printed. Write
amplification is the operating system's per-process count for every
configuration; ratios are to RocksDB with statistics off.

## Against the prediction

| measure (medians of 3)                                            | predicted                        | measured                                     | verdict                                            |
| ----------------------------------------------------------------- | -------------------------------- | -------------------------------------------- | -------------------------------------------------- |
| RocksDB's write amp, statistics off over on, A and F, both passes | 0.95x to 1.05x                   | 0.9999x to 1.0001x                           | held                                               |
| RocksDB's space amp, statistics off over on                       | 0.85x to 1.15x                   | 0.998x to 1.000x                             | held                                               |
| this engine's write amp over RocksDB's (off), 10M operations      | 0.98x to 1.20x, all 8 inside 20% | 1.09x to 1.17x, all 8 inside 20%             | held                                               |
| the same, 1M operations                                           | 1.10x to 1.25x                   | 1.12x to 1.28x; 7 of 8 inside the prediction | missed: F, 4 threads, round-robin at 1.28x (below) |
| this engine's space amp over RocksDB's (off), 10M operations      | inside 20% in 6 to 8 of 8        | 8 of 8, 0.95x to 1.03x                       | held                                               |

So RocksDB's statistics do not change its bytes: write amplification is
2.89 at 10,000,000 operations and 3.38 at 1,000,000 with them on or off,
space amplification 1.33 and 1.20, the same to two decimals on both
workloads, while statistics off ran it 1.8x (A) and 2.1x (F) faster at
10M operations (114k against 62k ops/s, 104k against 49k). The README's
caveat that RocksDB's bytes were counted while statistics slowed it is
answered for amplification: the ratios do not depend on them.

## The tables

10,000,000 operations:

| Workload | Configuration           | write amp (vs RocksDB off) | space amp (vs RocksDB off) |
| -------- | ----------------------- | -------------------------- | -------------------------- |
| A        | 1 thread, round-robin   | 3.39 (1.17x)               | 1.37 (1.03x)               |
| A        | 1 thread, min-overlap   | 3.13 (1.09x)               | 1.32 (0.99x)               |
| A        | 4 threads, round-robin  | 3.31 (1.15x)               | 1.26 (0.95x)               |
| A        | 4 threads, min-overlap  | 3.16 (1.10x)               | 1.32 (0.99x)               |
| A        | RocksDB, statistics on  | 2.89 (1.00x)               | 1.33 (1.00x)               |
| A        | RocksDB, statistics off | 2.89                       | 1.33                       |
| F        | 1 thread, round-robin   | 3.39 (1.17x)               | 1.37 (1.03x)               |
| F        | 1 thread, min-overlap   | 3.15 (1.09x)               | 1.33 (1.00x)               |
| F        | 4 threads, round-robin  | 3.38 (1.17x)               | 1.32 (0.99x)               |
| F        | 4 threads, min-overlap  | 3.15 (1.09x)               | 1.31 (0.99x)               |
| F        | RocksDB, statistics on  | 2.89 (1.00x)               | 1.33 (1.00x)               |
| F        | RocksDB, statistics off | 2.89                       | 1.33                       |

1,000,000 operations: write 1.12x to 1.18x RocksDB's on A and 1.13x to
1.16x on F except F with 4 threads and round-robin, 1.28x; space 0.97x to
0.99x except that configuration, 1.66x (ranges in the runner log).

## Not the Dec 8 figures

The ratios are not the Dec 8 ones (`docs/amplification.md`, paired-3: 0.96x
to 1.09x write, 1.05x to 1.22x space at 10M operations). RocksDB's own figures barely moved (write 2.84 and 2.85 then, 2.88 now, both by its own count with statistics on), so the change is
on this engine's side, and it is in compaction: the flush writes 0.52 of
the client's bytes in both runs, while compaction writes 1.58 to 1.83 of them here against 1.18 to 1.58 on Dec 8, and space amplification is 1.26 to 1.37 here against 1.53 to 1.77 (medians of 3). Dec 8's runs stalled writers 482 to 827
times a run (medians); none of these stalled at all. Compaction keeping
up more closely, writing more and leaving less on disk, fits both changes.
This run cannot say why: the runner differs (Dec 8's rows have no machine
fields), and main has compaction changes since Dec 8's build (787ea63),
among them 834deca (a split shard's reserved keys no longer keep it
compacting) and d2867d9 (the group-commit hand-off). Every configuration
is still inside the 20% target on write amplification at 10M operations,
by a smaller margin, and now inside it on space in all 8.

## Bytes outside the tree (the 1M miss)

In 4 of the 72 runs, all with 4 threads and round-robin at 1M operations
(F's three, one of A's), the directory held 830 to 928 MB more than the
tree's levels; in every other run of ours the difference is 6 to 38 MB.
In the same 4 runs the operating system counted this process writing
5.3% to 6.5% more than the engine's own count, against 0.01% to 0.2% in
the others. So bytes were written and left on disk that the engine's
counters and its current version do not include. The run phase's bytes and
directory size are read right after its last operation, with no settle
(`one_workload` in `src/bin/ycsb.rs`; the rows' `settled` is the load
phase's), so background compaction may still have been running, and the
engine adds a compaction's written bytes to its count only when it installs
the result (`src/compaction.rs`). A compaction in flight would show as
both, but that is not tested; the first test is a rerun of 4 threads and
round-robin at 1M operations that settles before measuring. That is what
puts F's 4-thread round-robin at 1.28x write and 1.66x space at 1M
operations, outside the 20% target; by the engines' own counts (RocksDB's
with statistics on) it is 1.21x. It is not explained here. It may also be
the 1.04x to 1.08x gap between the OS count and this engine's own count
on YCSB A and F in run 48542473646, which this run does not show
otherwise (0.01% to 0.2%).

## Limits

One runner, one run of the workflow, three runs per configuration, A and F
only, 1,000,000 records. The runner's throughput is not a result; the
speeds above only show that statistics off ran RocksDB faster while its
bytes stayed the same.
