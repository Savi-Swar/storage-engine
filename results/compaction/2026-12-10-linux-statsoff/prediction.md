# The Linux amplification study with RocksDB's statistics off (prediction, Dec 10, before the run)

The README's Linux amplification figures (Dec 8, `docs/amplification.md`)
counted RocksDB's bytes with its statistics on, which slowed it 2x to 3.6x
on a runner (`results/fillbench/2026-12-10-rocksdb-runner/`). This run
repeats the study on main's code (this commit) on one runner with RocksDB
twice, statistics on and statistics off (`AMP_ROCKSDB_STATS="on off"`),
and every configuration's write amplification from the operating system's
per-process count, so the engines are counted the same way. Two passes on
the same runner: a 10,000,000-operation run phase (as the README's
headline figures) and the harness's 1,000,000. YCSB A and F, 1,000,000
records of 1,000 B, 8 threads, 3 runs per configuration in rotating order.

What the earlier runs give: the OS count read 1.008x RocksDB's own count
in fillseq, and 1.04x to 1.08x this engine's own count on YCSB A and F
(run 48542473646), so on the OS count this engine's ratios to RocksDB
should come out a few percent above the Dec 8 ones (0.96x to 1.09x at
10M operations, 1.12x to 1.16x at 1M, by the engines' own counts).

| measure (medians of 3) | predicted |
| --- | --- |
| RocksDB's write amp, statistics off over on, A and F, both passes | 0.95x to 1.05x |
| RocksDB's space amp, statistics off over on | 0.85x to 1.15x |
| this engine's write amp over RocksDB's (off), 10M operations, 8 configurations | 0.98x to 1.20x, all 8 inside the 20% target |
| the same, 1M operations | 1.10x to 1.25x |
| this engine's space amp over RocksDB's (off), 10M operations | inside 20% in 6 to 8 of 8 |

If RocksDB's bytes move more than 5% between statistics on and off, the
Dec 8 ratios are not re-checked by this run alone: they then depend on
how fast RocksDB ran, and the README says so.
