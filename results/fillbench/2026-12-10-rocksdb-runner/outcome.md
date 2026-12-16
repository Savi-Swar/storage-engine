# RocksDB at 0.29x on a runner: it was the bench's statistics (outcome, Dec 10)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2. The comparisons here set RocksDB against itself in that one build, so they stand, but RocksDB's absolute rates and latencies are from the slower build. See the [audit](../../../docs/rocksdb-build-audit.md).

Prediction: `prediction.md`, committed with the experiment knob in
f687e70 and pushed at 09:48:37Z, before the run. Offload run 48518439895
on that commit: one GitHub runner, Intel Xeon 6975P-C, 4 vCPUs, KVM,
clock source `tsc`. Five arms, 4 rounds in rotating order, each running
fillseq (4M x 100 B, 8 threads) and YCSB A (1M x 1000 B, 1M operations, 8
threads). Raw log with every JSON line and the OPTIONS files:
`runner/diag-48518439895.txt`; medians and ranges: `runner/summary.json`.

## Results (median of 4, range)

| arm | fillseq writes/s | YCSB A ops/s | A read p99, µs | A read p999, µs |
| --- | --- | --- | --- | --- |
| `r` RocksDB, statistics on (as in every earlier run) | 131.2k (125.6k to 132.3k) | 79.3k (79.1k to 81.3k) | 115.3 | 296.4 |
| `t` RocksDB, statistics `ExceptTimers` | 131.7k (130.9k to 132.9k) | 80.9k | 114.9 | 290.0 |
| `o` RocksDB, statistics off | 370.1k (367.5k to 371.2k) | 287.6k (284.3k to 315.7k) | 17.3 | 45.8 |
| `n` RocksDB, statistics on, `-C target-cpu=native` | 133.0k (126.9k to 134.0k) | 83.2k | 110.5 | 286.5 |
| `l` this engine (main) | 455.5k (454.1k to 460.4k) | 319.2k (306.2k to 336.8k) | 33.1 | 104.3 |

## What it means, plainly

This was a configuration error in the benchmark. With statistics on, as
`src/bin/ycsb.rs` has always run RocksDB, RocksDB on this Linux runner
wrote 2.82x slower in fillseq and served YCSB A 3.63x slower, with a read
p99 6.7x higher, than the same build with statistics off. The cost is not
the clock: the clock source is `tsc` at 21 ns a read, and dropping only
the timers (`t`) changed nothing. The statistics bookkeeping itself costs
it that much on this runner. Why it costs so much here is not established.

Every other suspect was cleared:

- **Build:** not a debug build (`NDEBUG` always, release opt-level), and
  hardware crc32c (`n`) changed fillseq by +1.4%.
- **Options:** the OPTIONS file RocksDB wrote matches `docs/fillbench.md`
  in every setting checked: WAL on and not synced (`manual_wal_flush=false`,
  `wal_bytes_per_sync=0`), `write_buffer_size=67108864`,
  `max_write_buffer_number=3`, L0 triggers 4, 20 and 36,
  `max_bytes_for_level_base=268435456`, multiplier 10, 64 MiB files, 7
  levels, static level targets, no compression, 4 KiB blocks, a Bloom
  filter, `max_background_jobs=2`.

Against the prediction: the options (held), the clock (held: `tsc`, 21
ns), `t` within 15% of `r` (held), `n` +0% to +15% (held, +1.4%), this
engine at about 460k (held, 455.5k). `o` within 15% of `r`: wrong, by
2.8x. And with statistics off RocksDB is still not within 0.85x of this
engine's fillseq rate (0.81x), though it is on YCSB A (0.90x), where its
read p99 is half this engine's.

## Which earlier numbers this touches

- **RocksDB numbers from Linux runners.** Run 48507091865
  (`../2026-12-10-combining/`) had RocksDB at 0.29x; that number is this
  error, and it was never used. The compaction study's Linux runs
  (`results/compaction/2026-12-08-linux/`, `docs/amplification.md`) report
  byte counts only and state that their throughput is not a result, so no
  RocksDB throughput or latency from a runner is published. Their RocksDB
  byte counts come from the same statistics. Bytes do not depend on speed
  directly, but RocksDB ran about 3x slower there than it would have, which
  changes how compaction keeps up with the writes. Whether its write and
  space amplification there change with statistics off is not checked yet.
- **Laptop numbers (macOS),** which every RocksDB throughput and latency in
  the README comes from: they ran with statistics on too. Whether
  statistics cost RocksDB anything on macOS is not measured. One unquiet
  look on the laptop (battery, another process at 99% CPU, 200k records:
  not a result) put statistics on and off within 1% of each other. A quiet
  check is needed before the README's RocksDB figures can be called clean.

## Next

The bench needs RocksDB's byte counters without this cost: either a
cheaper statistics level that still has the counters
(`ExceptHistogramOrTimers` is untested), or RocksDB's bytes taken from
the operating system's count for the process and the directory size, as
this engine's cross-check already does. Then the runner comparison and the
Linux amplification figures can be rerun with it. The experiment knob
(`SE_RDB_STATS`) is on branch `profile/rocksdb-baseline`, not on main.
