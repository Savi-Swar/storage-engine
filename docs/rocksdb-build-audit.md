# RocksDB's build on x86 runners: an audit (Dec 16)

## What was wrong

Until Dec 16, every run on a Linux GitHub runner built RocksDB for rustc's
default x86 target, `x86_64-unknown-linux-gnu`, whose CPU features stop at
SSE2. `librocksdb-sys` (0.16, RocksDB 8.10) passes `-msse4.2`, `-mpclmul`
and `-mavx2` to the C++ compiler only when rustc's target features include
them, and on x86 RocksDB picks its CRC32C code when it is compiled. So
RocksDB computed the CRC32C of every write-ahead-log record with its
table-driven software code, and its XXH3 block checksums used the SSE2 path
rather than AVX2. This engine's CRC32 (`crc32fast`) checks the CPU when it
runs, so on the same runners it used the hardware instructions. Apart from one
diagnostic arm (in `fillbench/2026-12-10-rocksdb-runner`, below), no run
set CPU flags for either engine: the same default build gave RocksDB's C++
code less to work with than this engine's Rust code found at run time.

RocksDB's own log shows it. In the probe job 49754793270, built the old way,
it reports `Fast CRC32 supported: Not supported on x86`. In every job of the
Dec 16 rerun, built with
`RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"`, it
reports `Supported on x86`
([outcome](../results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/outcome.md)).

Runs on the Apple M4 laptop are not affected. Apple clang defines
`__ARM_FEATURE_CRC32`, so RocksDB used the ARM CRC32 instructions there.

## How much it mattered

This was measured once, on Dec 16. Rebuilding both engines for x86-64-v3
with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the 8 cells
that ran on the same CPU model with both builds: fills at 100 B and 1000 B,
and YCSB A and B, on a Xeon 6975P-C and an EPYC 7763. This engine's rate
changed by −3.9% to +5.0%. Every change was inside its job's noise floor
(7.6% to 28.3%), so the run gives the direction and a rough size, not a
precise figure. YCSB C to F and the read latency tails were not run with
the new build.

So x86 runner figures from before Dec 16 that compare this engine with
RocksDB may flatter this engine: by a few percent at 100 B, and possibly
more at 1000 B. The write comparison was rerun. Everything else below is
labelled, not rerun: each listed outcome has a dated note at its top, and so
do the README and docs passages that use them.

## Every published RocksDB comparison

Host is the CPU model the RocksDB rows ran on. "Software" means RocksDB
was built for the default x86 target, as described above.

### In the README

| Where | Run | Host | RocksDB's CRC32C | What it compares | Status |
| --- | --- | --- | --- | --- | --- |
| Write-throughput row, Dec 16 figures | `fillbench/2026-12-16-rocksdb-h2h-hwcrc` | Xeon 6975P-C, Xeon Platinum 8573C, Xeon Platinum 8370C, EPYC 7763 | hardware (x86-64-v3 + PCLMULQDQ) | this engine and RocksDB: fills, YCSB A and B | current |
| Write-throughput row, Dec 7 figures, and the "Write throughput against RocksDB (Dec 7)" section | `fillbench/2026-12-07T1300Z`, `fillbench/2026-12-07T0027Z`, `fillbench/2026-12-07T1425Z` | Apple M4 | hardware (ARM) | this engine and RocksDB: fills | stands; RocksDB's statistics were on, as noted there |
| YCSB row, laptop figures; the YCSB table | `2026-12-03`, `2026-12-10-laptop-statsoff` | Apple M4 | hardware (ARM) | this engine and RocksDB: YCSB A to F | stands |
| YCSB row, "On a Linux runner (Dec 11)" | `2026-12-11-read-path-runner` | Xeon 6975P-C | software | this engine and RocksDB: YCSB B, C, D throughput and read p99 | labelled, not rerun |
| YCSB row, "RocksDB 9.6 us" | `2026-12-11-cache-lock-arms` | Xeon 6975P-C | software | RocksDB's read p99 as a reference | labelled |
| Write-throughput row's Dec 15 note ("the later fill comparisons with RocksDB, on runners") | points to the two `docs/fillbench.md` runs below | | | | labelled |
| "RocksDB ran with statistics on" note | `fillbench/2026-12-10-rocksdb-runner`, `2026-12-11-f-statsoff-runner` | Xeon 6975P-C; EPYC 7763 | software, in every arm | RocksDB against itself, statistics on and off | stands: both arms share the build; labelled because RocksDB's absolute rates come from it |
| Compaction study, and the amplification row of the roadmap table | `compaction/2026-12-08-linux`, `compaction/2026-12-10-linux-statsoff`, `compaction/2026-12-10-offtree`, `compaction/2026-12-10-runner-vs-code` | not recorded for Dec 8; EPYC 7763, Xeon 6975P-C, EPYC 9V74 | software | byte counts: write and space amplification | stands, labelled (see below) |

### In `docs/`

| Where | Run | Host | RocksDB's CRC32C | What it compares | Status |
| --- | --- | --- | --- | --- | --- |
| `fillbench.md`, "Group commit without a hand-off (Dec 10)" | `fillbench/2026-12-10-combining` | Xeon 6975P-C | software | RocksDB's fill rate against this engine's, already set aside there as a statistics error | labelled |
| `fillbench.md`, "RocksDB's 0.29x on the runner" | `fillbench/2026-12-10-rocksdb-runner` | Xeon 6975P-C; EPYC 9V45 | software (one extra arm built with `target-cpu=native`, statistics on) | RocksDB against itself; RocksDB's absolute rates | labelled; its "building with the runner's CPU features changed nothing" is qualified there |
| `fillbench.md`, "With RocksDB's statistics off, on a runner (Dec 10)" | `fillbench/2026-12-10-rocksdb-statsoff` | Xeon 6975P-C | software | this engine and RocksDB: fills, YCSB A and F | labelled; for fills, superseded by the Dec 16 run |
| `fillbench.md`, "Where the fillrandom gap is" (Dec 14) | `fillbench/2026-12-14-gap-split` | Xeon 6975P-C; EPYC 9V45 | software | this engine and RocksDB: fills, with compaction on and off | labelled |
| `amplification.md`, Dec 8 and Dec 10 sections | the four `compaction/` runs above | as above | software | byte counts; one aside gives RocksDB's run time | labelled |

### Only in `results/`

These outcomes give RocksDB figures from an x86 runner, but the README and
docs do not use them. Each one now has the dated note.

| Run | Host | What it gives for RocksDB |
| --- | --- | --- |
| `2026-12-11-clock-cache` | Xeon 6975P-C, EPYC 7763, Xeon Platinum 8573C | read p99 as a reference; ratios |
| `2026-12-11-pin-tables` | EPYC 9V74, Xeon 6975P-C | ratios to RocksDB; read p99 |
| `2026-12-11-std-mutex` | EPYC 7763, Xeon Platinum 8573C | read p99 as a reference |
| `2026-12-12-block-cache-shards` | none of its own | quotes `2026-12-11-std-mutex`'s RocksDB p99 |
| `2026-12-13-shard-dose` | Xeon 6975P-C | ratios to RocksDB, for one decision rule |
| `fillbench/2026-12-16-rocksdb-h2h` | Xeon 6975P-C, EPYC 9V74, EPYC 7763 | the first Dec 16 run; not used, with its own notice at the top |

### Pages

The site uses only the laptop's `results/2026-12-03` for its RocksDB
comparisons. Its one runner statement is about RocksDB's bytes with its
statistics on and off, which is RocksDB against itself in byte counts. It
stands.

## Byte counts

A faster checksum does not change what a flush or a compaction writes. It
could change when compactions run. The space amplification read at the end
of a short run depends on how far compaction had got
([amplification](amplification.md)), so a faster RocksDB might read a
little differently there. That was not measured.

## Runs on x86 with no RocksDB arm

These ran this engine only, so the build does not touch them:
`2026-12-11-c-offcpu`, `2026-12-11-e-offcpu`, `2026-12-12-clock-lock-split`,
`2026-12-12-table-cache-std`, `compaction/2026-12-10-pick-ab`,
`fillbench/2026-12-14-inline-key`, `fillbench/2026-12-15-inline-key-fill`,
`fillbench/2026-12-15-write-path-split`, `fillbench/2026-12-16-pipelined-commit`
and `fillbench/2026-12-16-spin-handoff`.

## How this list is kept honest

`scripts/test_h2h_committed.py` (`RocksdbBuildAudit`) fails if a results
folder has RocksDB rows from a host other than the Apple M4 and is not named
here. It also fails if a labelled folder's outcome lacks the note.
