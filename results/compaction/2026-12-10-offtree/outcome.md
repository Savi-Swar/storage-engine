# Bytes outside the tree at the end of a 1M-operation run (outcome, Dec 10)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software. The figures here are byte counts, which do not depend on how fast a checksum runs, though a faster RocksDB could be at a different point in its compactions when space is read. Any RocksDB run time here is from the slower build. Not rerun; see the [audit](../../../docs/rocksdb-build-audit.md).

Offload run 48569308608 (created 14:33:50Z; the prediction's commit was
pushed at 14:33:33Z), on b28285a, one GitHub runner: Intel Xeon 6975P-C,
4 vCPUs, Linux 7.0. The job first ran the harness's tests (17 passed,
including the two new ones) and clippy, then the study: YCSB A and F,
1,000,000 records of 1,000 B, 1,000,000 operations, 8 threads, this
engine's 4 configurations and RocksDB with statistics off, 5 runs each in
rotating order, every run with `--settle-after-run`. The script and output
are in `runner/run-48569308608.txt`, the 50 rows in `runner/ycsb.jsonl`,
the figures below in `runner/summary.json`.

"Off-tree" is a run's directory size minus the bytes of the tree's levels.

## Against the prediction

| measure                                                     | predicted                                             | measured                                                                                                        | verdict                                                                                      |
| ----------------------------------------------------------- | ----------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| end of run: runs of ours with more than 100 MB off-tree     | at least 1 of 40, most with 4 threads and round-robin | 37 of 40: all 10 of three configurations, 7 of 10 with 4 threads and min-overlap                                | held for "at least 1"; missed for "most with 4 threads and round-robin": every configuration |
| end of run, in those runs: where the excess is              | table files beyond the levels over 100 MB, not `.log` | table files 99 to 725 MB beyond the levels (over 100 MB in 36 of 37), write-ahead logs 36 to 38 MB in every run | held in 36 of 37 (the other 99.3 MB) |
| after the settle: off-tree bytes, every run of ours         | under 60 MB                                           | under 0.01 MB in all 40                                                                                         | held                                                                                         |
| after the settle: process count over the engine's own count | under 1.005                                           | 1.0001 in all 40                                                                                                | held                                                                                         |
| after the settle: space amp over RocksDB's (off), medians   | inside 20% in all 8                                   | 0.96x to 1.03x, all 8                                                                                           | held                                                                                         |
| after the settle: write amp over RocksDB's (off), medians   | 1.05x to 1.30x                                        | 1.11x to 1.28x                                                                                                  | held                                                                                         |

So the bytes outside the tree are compactions still running when the run
phase is measured (H1): their outputs are table files that are on disk but
not yet in a level, and the engine adds their bytes to its count only when
it installs them. Settling finished them in 0.03 to 5.8 seconds; then no
run of ours had bytes outside the tree, and the operating system's count
and the engine's agree to 0.01%. Nothing was left behind (H2 not
supported).

## The 1M figures depend on when they are read

On this runner a compaction was still running at the end of 37 of 40 runs;
on the Dec 10 statistics-off runner (AMD EPYC 7763) at 1M operations, 4 of 24. RocksDB too: its write amplification is 3.13 and 3.25 (A, F) at the end
of the run and 3.40 and 3.41 after its settle. The end-of-run ratios at 1M
operations therefore say as much about the runner's speed as about the
engines. Settled space amplification is steadier (this engine's ranges at most 0.09 wide, against up to 0.53 at the end); settled write amplification is not: with 4 threads and min-overlap it spans 3.17 to 4.33, its two low runs (3.17) are two of the 3 where no compaction was running at the end and the settle took under 0.05 s; the third settled at 3.91, so whether a large compaction has just run varies from run to run.

| Workload | Configuration           | write amp, settled (vs RocksDB) | space amp, settled (vs RocksDB) |
| -------- | ----------------------- | ------------------------------- | ------------------------------- |
| A        | 1 thread, round-robin   | 4.36 (1.28x)                    | 1.07 (0.96x)                    |
| A        | 1 thread, min-overlap   | 3.79 (1.11x)                    | 1.12 (1.01x)                    |
| A        | 4 threads, round-robin  | 4.11 (1.20x)                    | 1.13 (1.02x)                    |
| A        | 4 threads, min-overlap  | 3.91 (1.15x)                    | 1.14 (1.03x)                    |
| A        | RocksDB, statistics off | 3.41                            | 1.11                            |
| F        | 1 thread, round-robin   | 4.36 (1.28x)                    | 1.07 (0.96x)                    |
| F        | 1 thread, min-overlap   | 3.79 (1.12x)                    | 1.12 (1.01x)                    |
| F        | 4 threads, round-robin  | 4.10 (1.21x)                    | 1.12 (1.01x)                    |
| F        | 4 threads, min-overlap  | 4.14 (1.22x)                    | 1.11 (1.00x)                    |
| F        | RocksDB, statistics off | 3.40                            | 1.11                            |

(Medians of 5; `python3 scripts/amp_study_table.py --after-settle runner/ycsb.jsonl`.)

Settled at 1,000,000 operations, space amplification is inside the 20%
target in all 8 configurations and write amplification in 3 of 8: the
default (1 thread, round-robin) is at 1.28x on both workloads.

By run order (each of our runs over RocksDB's run in the same round and
workload, settled): runs of ours that came before RocksDB's give a median
of 1.18x write and 1.02x space, those after it 1.24x and 1.00x. Both orders
put write amplification above RocksDB's by more than 10%.

## Limits

One runner, one run of the workflow, 5 runs per configuration, A and F
only, 1,000,000 records. The end-of-run readings (directory size, files by
extension, the levels) are taken a few milliseconds apart while compactions
run, so they do not add up exactly. A settle runs compaction until nothing
is left to pick, which is more than a store under steady load would have
done; the settled figures are a bound in that direction, the end-of-run
ones in the other. Throughput is not a result.
