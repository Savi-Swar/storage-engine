# YCSB A to F on the laptop with RocksDB's statistics on and off (prediction, Dec 10, before the run)

The README's YCSB comparison (`results/2026-12-03/ycsb.jsonl`, Apple M4,
macOS) ran RocksDB with `enable_statistics()`, a cost this engine does not
pay, and is marked unverified. On Linux runners statistics made RocksDB
2.8x slower on fillseq and 3.6x slower on YCSB A (run 48518439895), and
1.8x (A) and 2.1x (F) slower at 10,000,000 operations (run 48547698810).
Its cost on macOS has not been measured. This run measures it and gives
the comparison with statistics off.

Setup, same as the Dec 3 pass: main at this commit, one release binary
with `--features rocksdb-bench`, 1,000,000 records of 1,000 B, 1,000,000
operations, 8 client threads, `sync=false`, every run from a fresh load.
Three arms: this engine with its defaults (`lsm`), RocksDB with
`--rocksdb-stats on` (as on Dec 3) and with `--rocksdb-stats off`. Six
rounds over A to F; within a workload, round r runs the three arms in the
r-th of the six possible orders, so every arm runs first, second and third
twice, and each pair of arms runs in each order three times. One HARD bench
lock for the whole timed set, on AC power, with the quiet gate (`cpubusy`
at or under 1.5) and the top processes recorded before it and the
power source and `cpubusy` logged before every run.

Every ratio is a median over its arm's 6 runs, and is also reported for
the 3 rounds where the numerator's arm ran first of the pair and the 3
where it ran second. A difference counts only if both of those are on the
same side of 1.0.

| measure | predicted |
| --- | --- |
| RocksDB statistics off over on, throughput, A and F | 1.3x to 3.0x |
| the same, B, C, D | 1.05x to 1.8x |
| the same, E | 1.0x to 1.5x |
| RocksDB statistics off over on, read p99 (A to D, F) | 0.5x to 1.0x |
| this engine over RocksDB with statistics off, throughput, A and F | 0.35x to 0.85x |
| the same, B to E | 0.5x to 1.05x |
| this engine over RocksDB with statistics on, throughput, every workload | 0.75x to 1.3x (as on Dec 3) |

What the README does with it, fixed now: the YCSB row and the "RocksDB
ran with statistics on" note get the statistics-off ratios from this run,
by workload, whatever they are; a workload whose ratio is not on the same
side of 1.0 in both orders is reported as no measured difference. Write
amplification is not compared here (macOS's per-process byte count lags
the run; the Linux runs above give the statistics-off bytes).
