# RocksDB with statistics off against this engine on a runner (prediction, Dec 10, before the run)

Every RocksDB number on a runner so far ran with RocksDB's statistics on,
which cost it 2.2x to 3.6x (`results/fillbench/2026-12-10-rocksdb-runner/`).
This run compares the two engines with RocksDB's statistics off
(`--rocksdb-stats off`, PR 98), on one GitHub runner, 6 rounds in
alternating order: fillseq and fillrandom (4M x 100 B, 8 threads), YCSB A
and F (1M x 1000 B, 1M operations, 8 threads). Arms: `o` RocksDB, `l` this
engine, both from commit 822c692. Write amplification for both is the
operating system's per-process count (`process_write_amplification`),
which read 1.008x RocksDB's own count on Linux. The job records the CPU.

What the earlier runs give: with statistics off, RocksDB's fillseq was
0.81x this engine's on an Intel Xeon 6975P-C runner (370k against 456k/s)
and 0.62x on an AMD EPYC 9V45 runner (248k against 398k/s); YCSB A 0.90x
and 0.58x. With statistics on, RocksDB lost little going from fillseq to
fillrandom (133k to 118k/s) while this engine halved (461k to 219k/s).

| measure (medians of 6) | predicted |
| --- | --- |
| fillseq, RocksDB over this engine | 0.55x to 0.90x (this engine faster) |
| YCSB A and F, RocksDB over this engine | 0.55x to 0.95x |
| fillrandom, RocksDB over this engine | above 1.0x, most likely 1.2x to 1.6x (RocksDB faster) |
| fillseq write amplification, process count | this engine above RocksDB's (2.32 against about 2.07) |

The ranges span the two CPU types seen so far; the CPU this run gets is
recorded and the verdicts are read against it. A result outside a range
is reported as a miss, not re-run.
