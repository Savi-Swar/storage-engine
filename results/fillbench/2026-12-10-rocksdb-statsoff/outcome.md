# RocksDB with statistics off against this engine on a runner: outcome (Dec 10)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2, while this engine's CRC32 used the CPU's instructions. On Dec 16, building both for x86-64-v3 with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the cells measured, each inside its job's noise. RocksDB's figures here are from the slower build, so the ratios to RocksDB may flatter this engine. Not rerun; see the [audit](../../../docs/rocksdb-build-audit.md).

Run 48542473646, one GitHub runner (Intel Xeon 6975P-C, 4 CPUs, Linux
7.0.0-1018-aws, clock source `tsc`), commit 2cdcf33 (main 822c692 plus the
prediction, committed before the run). 6 rounds in alternating order;
every fill verified 4,000,000 rows. Medians of 6, with the range of the 6
runs; every run is in `runner/summary.json`, raw rows in
`runner/run-48542473646.txt`. Write amplification is the operating
system's per-process count for both engines.

| workload | RocksDB | this engine | RocksDB over this engine | runs overlap |
| --- | --- | --- | --- | --- |
| fillseq writes/s | 379.6k (322.2k to 384.2k) | 478.2k (475.9k to 519.0k) | 0.79x | no |
| fillrandom writes/s | 319.6k (312.5k to 323.0k) | 226.5k (212.5k to 241.0k) | 1.41x | no |
| YCSB A ops/s | 313.2k (301.8k to 320.0k) | 324.1k (302.1k to 344.9k) | 0.97x | yes |
| YCSB F ops/s | 283.8k (274.5k to 294.7k) | 302.4k (293.3k to 321.2k) | 0.94x | yes |

| workload | RocksDB write amp | this engine write amp | this engine over RocksDB |
| --- | --- | --- | --- |
| fillseq | 2.03 | 2.32 | 1.14x |
| fillrandom | 3.54 | 5.46 | 1.54x |
| YCSB A | 3.13 | 3.34 | 1.07x |
| YCSB F | 3.14 | 3.70 | 1.18x |

Read latency, YCSB A: p99 14.9 µs for RocksDB against 31.9 µs for this
engine, p99.9 41.3 against 107.9 µs. YCSB F: p99 12.9 against 32.3 µs,
p99.9 28.2 against 105.5 µs.

| prediction | result | verdict |
| --- | --- | --- |
| fillseq 0.55x to 0.90x | 0.79x | right |
| YCSB A and F 0.55x to 0.95x | A 0.97x, F 0.94x | A missed, F right |
| fillrandom above 1.0x, most likely 1.2x to 1.6x | 1.41x | right |
| fillseq write amp, this engine above RocksDB | 2.32 against 2.03 | right |

What this says, on this runner only: with its statistics off, RocksDB
writes random keys 1.41x faster than this engine, and this engine writes
sequential keys 1.26x faster. On YCSB A and F the two are within each
other's run-to-run range, and RocksDB's reads have under half this engine's
p99 and p99.9. This engine writes more bytes per byte of user
data on every workload, 1.54x RocksDB's in fillrandom.

Not covered: one runner, one CPU type (the AMD EPYC 9V45 runner gave
RocksDB 0.62x in fillseq with statistics off, run 48530280920); YCSB B, C,
D and E; the laptop, where the README's figures come from.

On this engine, the process count read above its own count on YCSB A (3.34
against 3.20) and F (3.70 against 3.47), and equal to it in the fills; the
difference is bytes the engine does not count, not looked into here.
