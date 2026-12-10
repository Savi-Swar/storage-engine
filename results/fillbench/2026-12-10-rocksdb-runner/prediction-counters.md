# Counters without the cost? (prediction, Dec 10, before the run)

Run 48518439895 showed RocksDB's statistics, as the bench enables them
(`enable_statistics()`, default level `kExceptDetailedTimers`), cost it 2.8x
in fillseq and 3.6x on YCSB A on a Linux runner, and that dropping only the
timers (`ExceptTimers`) changed nothing. The bench needs only RocksDB's
byte counters (WAL, flush and compaction bytes) for write amplification.
`ExceptHistogramOrTimers` keeps the counters and skips the histograms
(knob value `SE_RDB_STATS=counters`; a local smoke run shows the WAL and
flush byte counters still filled).

Arms, one GitHub runner, 4 rounds in rotating order, each running fillseq
(4M x 100 B, 8 threads), YCSB A and YCSB F (1M x 1000 B, 1M operations, 8
threads): `r` statistics default, `c` counters only, `o` statistics off,
`l` this engine. The job records the CPU model.

| measure | predicted |
| --- | --- |
| `c` against `o`, fillseq and YCSB A and F ops/s | within 10%: the cost is in the histograms |
| `c` against `r` | at least 2x faster on fillseq |
| `c` write amplification against `r`'s | equal within 2% (same counters) |

If `c` is not within 10% of `o`, the counters themselves cost it on this
runner, and the bench must count RocksDB's bytes another way (the operating
system's per-process count, or RocksDB's always-on internal compaction
stats), not with statistics at any level.
