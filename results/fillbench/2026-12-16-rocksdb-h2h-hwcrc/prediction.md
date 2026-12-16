# Prediction: the RocksDB head-to-head again, with RocksDB's hardware CRC32C (Dec 16)

Written and pushed before any job of this run is dispatched.

## Why

The first run (`../2026-12-16-rocksdb-h2h/`) found this engine writing faster
than RocksDB in 10 of 12 fill results. Checking that run's fairness before
publishing turned up one difference between the arms:

- RocksDB 8.10 is compiled by `librocksdb-sys` 0.16.0, which passes
  `-msse4.2` and `-mpclmul` to the C++ compiler only when rustc's target has
  those features. rustc's default `x86_64-unknown-linux-gnu` target has
  `fxsr`, `sse` and `sse2` only, and the job set no `RUSTFLAGS`.
- On x86, RocksDB 8.10 chooses its CRC32C at compile time: without
  `__SSE4_2__` it uses the table-driven software version
  (`util/crc32c.cc`: "runtime detection no longer supported on x86").
  RocksDB checksums every WAL record and every table block with it.
- This engine checksums its WAL records and table blocks with `crc32fast`,
  which picks a hardware path at run time.

So the first run compared this engine against a RocksDB whose checksums ran
in software. This run builds both arms with
`RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"`. That
gives RocksDB `-msse4.2 -mpclmul` (hardware three-way CRC32C) and
`-mavx2 -mbmi -mlzcnt`, as RocksDB's own non-portable build would on these
CPUs. All three runner CPU models seen so far support x86-64-v3 and
PCLMULQDQ. Each job checks what RocksDB itself reports in its LOG and stops
unless it says `Fast CRC32 supported: Supported on x86`.

Everything else is as in the first run: the same cells, 4 rounds per job
(2 per run order), arms interleaved in each round, RocksDB's statistics off,
8 client threads, and 3 jobs for the 100 B fills plus 3 for the 1000 B fills
and YCSB A and B. One more job builds the first run's way (`BUILD=default
CELLS=none`) and only records what that RocksDB reports, to confirm the
cause on a runner.

## Settings both arms share (from `src/bin/ycsb.rs` at this commit)

- **Durability:** WAL on for both. RocksDB's `WriteOptions` are the
  defaults plus `set_sync(false)`: `disableWAL` is false, and
  `manual_wal_flush` is false, so each write group's WAL bytes go to the
  operating system with write(2). This engine runs `SyncPolicy::Never`,
  which writes each write group's WAL with write(2) and no fsync. Neither
  arm fsyncs.
- **Compression:** none for both (`DBCompressionType::None`;
  `Compression::None`).
- **Memtable:** 64 MiB for both, with room for 2 immutable memtables
  awaiting flush (RocksDB's `max_write_buffer_number` 3 is the active one
  plus 2).
- **Block cache:** 256 MiB LRU for both, 4 KiB blocks, and 10-bit bloom
  filters (RocksDB's `whole_key_filtering` default).
- **Level shape:** for both, L0 triggers 4/20/36, a 256 MiB base level,
  ×10 per level, 64 MiB target files, 7 levels, static level sizes
  (RocksDB's `level_compaction_dynamic_level_bytes` false).
- **Background threads:** RocksDB `max_background_jobs = 2`; this engine
  has 1 flush thread and 1 compaction thread.
- **Allocator:** the system allocator for both; neither build uses
  jemalloc.
- **Build:** one `cargo build --release` per job, with lto "thin" and
  codegen-units 4 for the Rust side. `cc` compiles RocksDB with the
  runner's `c++`, `-O3` (cargo's opt-level 3) and `-DNDEBUG`. Each job
  records the compiler version and the command line that compiled
  `util/crc32c.cc`.

## Predictions (this engine / RocksDB, median of each run order)

The first run's figures, for reference:

- Intel Xeon 6975P-C: 100 B fillseq 2.143 to 2.284, fillrandom 1.246 to
  1.344.
- AMD EPYC 7763: 100 B fillseq 5.257 to 5.295, fillrandom 3.508 to 3.698.
- 1000 B on Xeon / EPYC 9V74: fillseq 1.146 to 1.953, fillrandom 0.945 to
  1.333.

My guess is that the checksum is a small part of RocksDB's write cost at
these record sizes. On the Xeon, RocksDB spent about 10 µs of client CPU
per 100 B write; a software CRC32C over a ~130-byte WAL record costs
roughly 0.1 to 0.3 µs, and the block checksums at flush run on a background
thread. So I expect RocksDB to gain a little, not enough to change a
verdict.

- **Q1.** RocksDB's median fill rate on each CPU model that appears in both
  runs rises by 0% to 15% over the first run's median for that cell. This
  engine's moves by under 5% either way.
- **Q2.** Xeon 6975P-C, 100 B: fillseq 1.8 to 2.4, fillrandom 1.05 to 1.40,
  this engine faster beyond the noise in both.
- **Q3.** The 1000 B fills: 0.85 to 2.0 over all jobs. The fillrandom cell
  is the one that could tie or lose on the Xeon, as before.
- **Q4.** YCSB A 1.2 to 2.4, YCSB B 1.1 to 1.5. This engine's read p99 on B
  on the Xeon stays above 2x RocksDB's.
- **Q5.** If a job draws an AMD EPYC 7763, its RocksDB still runs 100 B
  fillseq at under 40% of its Xeon rate. That is, the 7763 gap does not come
  from the CRC32C. Its cause is not measured here; the first run showed
  RocksDB's client threads using about 2.2x as much CPU per write there as on
  the Xeon (176.9 s against 80.6 s for 8,000,000 writes).
- **Q6.** The `BUILD=default` probe reports
  `Fast CRC32 supported: Not supported on x86`, and every hwcrc job reports
  `Supported on x86`. The `checksum`, compression and option lines are the
  same on every runner.
- **Q7.** Write amplification is 1.0 to 1.7 times RocksDB's in every fill
  cell.

## Scoring and what is published

- **Verdict rule:** as in the first run. A verdict is "faster" or "slower"
  only if both run orders' medians lie beyond that job's noise floor (the
  widest rate spread of one engine in one order); otherwise "no
  difference". Jobs on different CPU models are reported per CPU, not
  pooled.
- **Comparison with the first run:** Q1 compares across jobs on different
  runners. A change counts only if it is larger than both runs' noise
  floors on that CPU model.
- **README line 12:** replaced by this run's figures, led by the Intel
  Xeon 6975P-C, the CPU with the smallest ratio. Any AMD EPYC 7763 figure
  appears only with its CPU named and RocksDB's own slowdown on that CPU
  beside it. Write amplification and the Xeon's YCSB B read p99 go in the
  same paragraph. The first run's figures stay in its outcome, described
  there as measured against a software-CRC32C RocksDB. The Dec 7 laptop
  line stays as a dated line. That RocksDB was built on Apple Silicon,
  where Apple's clang defines `__ARM_FEATURE_CRC32` by default, which turns
  on RocksDB's `HAVE_ARM64_CRC` (`util/crc32c_arm64.h`), so its CRC32C was
  in hardware. This run does not check that build's LOG.
- **If an hwcrc job's RocksDB does not report hardware CRC32C**, the job
  stops, and its cells are rerun, not published.
