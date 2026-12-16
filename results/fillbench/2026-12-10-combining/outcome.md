# Group commit without a hand-off: outcome (Dec 10). Not shipped

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2, while this engine's CRC32 used the CPU's instructions. On Dec 16, building both for x86-64-v3 with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the cells measured, each inside its job's noise. RocksDB's figures here are from the slower build, so the ratios to RocksDB may flatter this engine. Not rerun; see the [audit](../../../docs/rocksdb-build-audit.md).

Prediction: `prediction.md`, committed before any code (7b863b9, 08:09Z)
and its RocksDB addendum before the run (bead22c, 08:24Z). The code is on
branch `claude/group-commit-combining` (1485a43) and is not merged.

## The run

Offload run 48507091865: one GitHub runner, Intel Xeon 6975P-C, 4 vCPUs,
16 GB, Linux 7.0.0-1018-aws, rustc 1.100.1. Three arms built in the same
job, each in its own target directory: main `d3c7654` (lsm), this change
`bead22c` (lsm), and RocksDB (rocksdb crate 0.22, from the second binary).
6 rounds, each arm once per round, in a different order each round. Every
arm ran YCSB A and F (1M records of 1,000 B, 1M operations, 8 threads) and
fillseq and fillrandom (4M records of 100 B, 8 threads). The 1-minute
load was 3.5 to 7.2 through the run, on 4 vCPUs. Raw log with every JSON
line: `runner/ab3-48507091865.txt`; medians and ranges:
`runner/summary.json`.

Three earlier jobs give no data: 48503298577 (two arms, no RocksDB) was
cancelled when RocksDB was asked for in the same job; 48504377289 and
48505733120 stopped at the script's same-binary check, because cargo
reused the first arm's build when both arms shared a target directory.

## Results (median of 6, range)

| measure | main | this change | change | prediction |
| --- | --- | --- | --- | --- |
| fillseq, writes/s | 461.3k (457.1k to 483.4k) | 458.9k (453.5k to 466.3k) | -0.5%, ranges overlap | +5% to +20%: wrong |
| fillrandom, writes/s | 218.6k (202.5k to 237.2k) | 267.9k (244.5k to 280.1k) | +22.5%, ranges apart | +0% to +15%: wrong, larger |
| YCSB A read p999, µs | 103.8 (93.1 to 115.0) | 180.1 (170.6 to 202.8) | +73.5%, higher in 6 of 6 rounds | within 15%: wrong |
| YCSB F read p999, µs | 108.7 (95.3 to 125.1) | 225.7 (200.3 to 259.1) | +107.7%, higher in 6 of 6 | within 15%: wrong |
| YCSB A read p99, µs | 32.7 | 53.6 | +64.0% | within 10%: wrong |
| YCSB F read p99, µs | 36.1 | 59.8 | +65.6% | within 10%: wrong |
| YCSB A ops/s | 323.1k | 390.4k | +20.8%, higher in 6 of 6 | not predicted |
| YCSB F ops/s | 295.8k | 337.5k | +14.1%, higher in 6 of 6 | not predicted |
| puts per group, fillseq | 2.70 | 1.77 | smaller | lower: held |
| puts per group, fillrandom | 3.18 | 2.12 | smaller | lower: held |

Medians over the 6 runs: in fillseq this change combined 1.61M of its 2.26M
groups (71%) and handed leadership over 95k times; in fillrandom, 1.41M of
1.89M (75%) and 112k.

## Against the decision rule

The rule, fixed before the run: ship only if the read p999 medians on A and
F are within 15% of main's and not above main's in every round, and
fillseq gains at least 5% with the ranges apart. Both parts fail: the read
p999 is 73% and 108% higher, in every round, and fillseq did not move. It
does not ship; `src/db.rs` on main is unchanged.

What the run says:

- The idea's premise fails for fillseq on this runner: taking the next
  leader's wake off the critical path did not raise the fillseq rate. Groups
  got smaller (2.70 to 1.77 puts), so the change did more WAL writes for the
  same data, which may have cancelled what it saved. That is a reading of
  the counters, not a measurement.
- Without any spinning, a faster write path still cost the reads their
  tail on this runner. YCSB A and F also completed 14% to 21% more
  operations, all 8 client threads on 4 vCPUs; a closed-loop run that does
  more writes leaves the readers less CPU, so this run cannot separate the
  hand-off from the extra load. An open-loop run at a fixed rate would.
- fillrandom gained 22.5%, outside the noise of this run. It is not a
  result to ship on, given the reads.

## RocksDB on this runner: not a result

In the same job RocksDB wrote 132.8k/s in fillseq (131.8k to 134.2k) and
118.1k/s in fillrandom, and served 82.6k ops/s on YCSB A with a read p99
of 112 µs. That is 0.29x main's write rate in fillseq (against either arm) and 0.54x
main's in fillrandom (0.44x this change's), the opposite
of every laptop slot (RocksDB 1.4x to 1.7x faster), and outside the
addendum's predicted range for main / RocksDB: 3.47 in fillseq, about four
times the 0.85 bound, and 1.85 in fillrandom, about twice it.
Its stall counter was 0 in every run. Nothing here explains it: RocksDB's
write threads spin and yield, which on 4 vCPUs shared by 8 client threads
could cost it, but that was not measured. Until it is explained (for
example a run with 4 threads, or with RocksDB's adaptive yield off), these
RocksDB numbers are recorded and not used, in the README or anywhere else.

**Explained later the same day** (`../2026-12-10-rocksdb-runner/outcome.md`,
run 48518439895): the bench runs RocksDB with statistics on, and on this
runner that alone made it 2.8x slower in fillseq and 3.6x slower on YCSB A.
With statistics off it wrote 370k/s against this engine's 456k. The
numbers above stay as measured and stay unused.
