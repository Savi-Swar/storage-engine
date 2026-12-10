# Counters without the cost? Outcome (Dec 10)

Run 48530280920, one GitHub runner (AMD EPYC 9V45, 4 CPUs, Linux
7.0.0-1020-azure, clock source `tsc`), commit a0be9ac, 4 rounds in rotating
order. The prediction was committed in a0be9ac before the run. Medians of 4
runs; ranges and every run are in `runner/counters-summary.json`, raw rows
in `runner/counters-48530280920.txt`.

| arm | fillseq writes/s | YCSB A ops/s | YCSB F ops/s | A read p99 |
| --- | --- | --- | --- | --- |
| `r` statistics on (default level) | 100.3k | 86.7k | 67.1k | 89.5 µs |
| `c` counters only (`ExceptHistogramOrTimers`) | 106.2k | 103.1k | 80.6k | 75.7 µs |
| `o` statistics off | 247.9k | 192.9k | 189.1k | 22.5 µs |
| `l` this engine | 397.9k | 333.3k | 311.4k | 22.9 µs |

| prediction | result | verdict |
| --- | --- | --- |
| `c` within 10% of `o` | `o` is 2.34x `c` in fillseq, 1.87x on A, 2.35x on F | wrong |
| `c` at least 2x `r` in fillseq | 1.06x (A 1.19x, F 1.20x) | wrong |
| `c` write amplification equal to `r`'s within 2% | 2.0218 against 2.0226 | right |

So the cost is in the counters, not the histograms: on this runner, any
statistics level that keeps the byte counters costs RocksDB about 2x. The
bench cannot count RocksDB's bytes with its statistics without slowing it.

The other way named in the prediction works on Linux. The bench already
reads the operating system's per-process write count (`/proc/self/io`
`write_bytes`, after a `sync()`) in the fill workloads. In the 8 fillseq
runs with statistics (`r` and `c`), it read 1.0079 to 1.0088 times RocksDB's
own count. With statistics off it gave a write amplification of 2.075
against 2.039 with them on: RocksDB at full speed wrote 1.8% more in
fillseq.

The bench change that follows: `--rocksdb-stats on|counters|off`, recorded
in every row as `rocksdb_stats`, and the process count added to the YCSB
workloads (`run.process_write_amplification`), so a statistics-off run still
has a byte count on Linux. On macOS the process count can lag (0.80 times
the engine's count on GitHub's macOS runner, Dec 7), so a laptop
statistics-off run measures speed only and takes its byte counts from a
separate statistics-on run.

This runner is not the one in run 48518439895 (Intel Xeon 6975P-C), where
statistics cost RocksDB 2.82x in fillseq and 3.63x on A; here `o` over `r`
is 2.47x in fillseq and 2.23x on A. Both are runners with 4 CPUs.
