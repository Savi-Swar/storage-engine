# Outcome: this engine against RocksDB with RocksDB's hardware CRC32C (Dec 16)

`prediction.md` and `job.sh` were pushed at b98cb11 at 08:17:26Z (GitHub's push time). The jobs were created from 08:17:30Z, all at b98cb11. Its engine and harness code
is main c7fab2f's (main is now e17afaa, which changes only a test).

**Result.**

- **Xeon 6975P-C, 100 B.** On the Intel Xeon 6975P-C, the CPU with the
  smallest ratio, this engine writes 100 B records at 2.100 to 2.185 times
  RocksDB's rate with fillseq, and 1.291 to 1.297 with fillrandom. It is
  faster beyond the noise in both. Its write amplification is 1.252 to 1.551
  times RocksDB's.
- **1000 B depends on the CPU.** On two Xeon models (6975P-C, Platinum
  8573C) the ratios run from 0.788 to 1.122, with no difference beyond
  those jobs' noise floors (28.3% and 19.9%). RocksDB is ahead on three of
  the four cells' medians there. On a Xeon Platinum 8370C, this engine is
  1.407 to 1.867 times as fast.
- **AMD EPYC 7763, 100 B.** The 100 B ratios are 5.179 to 5.302 (fillseq)
  and 3.368 to 3.455 (fillrandom), because RocksDB itself ran at under 30%
  of its Xeon 6975P-C rate there.
- **YCSB.** A ran at 1.216 to 1.429 times RocksDB's ops/s, and B at 1.193
  to 1.382: faster beyond the noise on the Xeon Platinum 8573C and 8370C,
  no difference beyond the noise on the Xeon 6975P-C (that job's floor is
  28.3%). On the Xeon 6975P-C, this engine's YCSB B read p99 was 3.971 to
  5.658 times RocksDB's.

Rebuilding both arms for x86-64-v3 with PCLMULQDQ raised RocksDB's median
rate by 1.4% to 19.1% in all 8 cells that ran on the same CPU model in both
runs. Each change is inside that cell's noise floor. This engine moved by
-3.9% to +5.0%. The rebuild changed more than RocksDB's CRC32C (see
"Correction" below), so the change is not the CRC32C's alone.

## Is the comparison fair

The four checks asked for before publishing:

1. **Durability is the same on both arms.**
   - WAL on for both, and neither fsyncs.
   - RocksDB's `WriteOptions` are the defaults with `set_sync(false)`:
     `disableWAL` false. Its LOG confirms `manual_wal_flush: 0` and
     `use_fsync: 0` on every runner, so each write group's WAL goes to the
     operating system with write(2).
   - This engine runs `SyncPolicy::Never`: each write group's WAL with
     write(2) and no fsync.
2. **RocksDB's build is the same on every runner.**
   - **Code and compiler.** `librocksdb-sys` 0.16.0+8.10.0 (RocksDB 8.10.0),
     compiled in the job by `cc` with the runner's `c++` (Ubuntu GCC 13.3.0
     on all seven runners) and `-DNDEBUG`. Rust is rustc 1.100.1; both sides
     use cargo's release profile (opt-level 3).
   - **CPU features.** Both arms were built with
     `RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"`
     (`build.txt` per job), which makes `librocksdb-sys` pass `-msse4.2
-mpclmul -mavx2 -mbmi -mlzcnt`. Neither side uses jemalloc.
   - **RocksDB's own report.** In its LOG, every measurement job's RocksDB
     says `Fast CRC32 supported: Supported on x86`. The probe job (49754793270,
     Xeon 6975P-C), built the first run's way with no RUSTFLAGS, says `Not
supported on x86`. That confirms the first run's RocksDB computed the CRC32C of its WAL records
     in software.
   - **Not recorded.** The compiler's command line for `util/crc32c.cc`: the
     job looked for cc's output in the wrong place (`compile.txt` says so).
     RocksDB's LOG line above is the evidence for its CRC32C.
   - **The EPYC 7763.** The build there is the same build: the flags come from
     rustc's target, not the host. Its RocksDB runs slower because it uses
     more CPU per write there. In the first run its client threads used
     176.9 s of CPU for 8,000,000 writes on the 7763, against 80.6 s on the
     Xeon 6975P-C, while this engine's rose 1.5x. Why is not measured, so
     the 7763 figures are reported with that slowdown beside them and never
     lead.
3. **Compression and cache are the same.**
   - No compression on either: RocksDB's LOG says `compression:
NoCompression` and `bottommost_compression: Disabled`.
   - 256 MiB LRU block cache, 4 KiB blocks and 10-bit bloom filters on both.
     RocksDB checksums its table blocks with XXH3 (`checksum: 4` in its LOG,
     `checksum=kXXH3` in its OPTIONS file) and its WAL records with CRC32C.
     This engine uses `crc32fast` for both.
   - RocksDB's OPTIONS file and its LOG's option lines (addresses masked) are
     identical on all seven runners (`score.py` checks both).
4. **The README leads with the Xeon 6975P-C** figures. The EPYC 7763's
   appear only with RocksDB's own slowdown beside them. Write amplification
   and the Xeon's YCSB B read p99 are in the same paragraph.

Other settings, the same for both: 64 MiB memtables with room for 2
immutable ones, L0 triggers 4/20/36, a 256 MiB base level ×10 per level,
64 MiB files, 7 levels, and static level sizes. RocksDB has 2 background
jobs; this engine has 1 flush thread and 1 compaction thread. All runs use 8
client threads, and every runner has 4 vCPUs.

## Correction (Dec 16, after review): what was in software

The prediction (line 18) and `job.sh`'s header say the first run's RocksDB
computed "every WAL record and every table block" checksum in software.
That is wrong for the blocks:

- **Blocks use XXH3.** RocksDB 8.10 checksums its table blocks with XXH3
  (`checksum=kXXH3` in every committed OPTIONS file, `checksum: 4` in the
  LOG).
- **Only CRC32C was in software.** CRC32C covers the WAL records, and that
  is the part that ran in software in the first run.
- **XXH3 also changed.** XXH3 picks its vector code at compile time as well
  (`util/xxhash.h`): SSE2 in the first run's build, AVX2 in this one's.
- **Nothing else changes.** Both pushed files stay as written. The
  measurement, the figures and the README's statement that this build
  "uses its hardware CRC32C" are unaffected.

## Jobs

| Offload run | CPU                       | Cells     | Noise floor | Job exit code |
| ----------- | ------------------------- | --------- | ----------- | ------------- |
| 49751763247 | AMD EPYC 7763             | S1 R1     | 7.6%        | 0             |
| 49751924780 | AMD EPYC 7763             | S1 R1     | 6.3%        | 0             |
| 49752082702 | Intel Xeon 6975P-C        | S1 R1     | 9.3%        | 0             |
| 49751843601 | Intel Xeon Platinum 8573C | S2 R2 A B | 19.9%       | 0             |
| 49752005139 | Intel Xeon 6975P-C        | S2 R2 A B | 28.3%       | 0             |
| 49754708499 | Intel Xeon Platinum 8370C | S2 R2 A B | 8.2%        | 0             |
| 49754793270 | Intel Xeon 6975P-C        | probe     |             | 0             |

- **Runs.** Every measurement job passed the harness's 26 tests, every run
  exited 0, every fill verified all its rows, and every YCSB run did all
  1,000,000 operations from an empty L0.
- **The two wide floors** both come from the 1000 B fillseq cell. On the
  Xeon 6975P-C job, this engine ran at 222.2k to 295.6k writes/s within one
  order and RocksDB at 207.2k to 272.0k. On the 8573C job, this engine ran
  at 145.8k to 178.0k.
- **Same cell in the first run.** The 1000 B fillseq cell on the Xeon
  6975P-C set a 26.8% floor in the first run too.

## Figures

This engine / RocksDB, median of each run order's 2 rounds (RocksDB first /
this engine first). Rates are each engine's own median.

| Offload run | CPU                 | Cell                 | RocksDB /s      | this engine /s    | Rate ratio    | Write amp or read p99 ratio | Verdict                        |
| ----------- | ------------------- | -------------------- | --------------- | ----------------- | ------------- | --------------------------- | ------------------------------ |
| 49752082702 | Xeon 6975P-C        | S1 fillseq 100 B     | 373.1k / 387.3k | 813.6k / 813.2k   | 2.185 / 2.100 | 1.258 / 1.252               | this engine faster             |
| 49752082702 | Xeon 6975P-C        | R1 fillrandom 100 B  | 312.2k / 313.0k | 404.9k / 404.1k   | 1.297 / 1.291 | 1.551 / 1.535               | this engine faster             |
| 49751763247 | EPYC 7763           | S1 fillseq 100 B     | 110.6k / 106.8k | 571.7k / 565.7k   | 5.179 / 5.302 | 1.122 / 1.161               | this engine faster             |
| 49751924780 | EPYC 7763           | S1 fillseq 100 B     | 108.1k / 109.9k | 569.1k / 570.6k   | 5.265 / 5.194 | 1.123 / 1.123               | this engine faster             |
| 49751763247 | EPYC 7763           | R1 fillrandom 100 B  | 94.2k / 91.4k   | 321.7k / 315.8k   | 3.424 / 3.455 | 1.528 / 1.521               | this engine faster             |
| 49751924780 | EPYC 7763           | R1 fillrandom 100 B  | 92.6k / 89.9k   | 313.7k / 302.8k   | 3.388 / 3.368 | 1.537 / 1.530               | this engine faster             |
| 49752005139 | Xeon 6975P-C        | S2 fillseq 1000 B    | 239.6k / 268.4k | 258.9k / 257.5k   | 1.122 / 0.958 | 1.089 / 1.075               | no difference beyond the noise |
| 49751843601 | Xeon Platinum 8573C | S2 fillseq 1000 B    | 179.3k / 171.4k | 166.5k / 161.9k   | 0.928 / 0.943 | 1.073 / 1.126               | no difference beyond the noise |
| 49754708499 | Xeon Platinum 8370C | S2 fillseq 1000 B    | 198.8k / 200.5k | 366.6k / 374.4k   | 1.844 / 1.867 | 0.985 / 1.015               | this engine faster             |
| 49752005139 | Xeon 6975P-C        | R2 fillrandom 1000 B | 181.8k / 154.9k | 143.1k / 144.3k   | 0.788 / 0.931 | 1.029 / 1.049               | no difference beyond the noise |
| 49751843601 | Xeon Platinum 8573C | R2 fillrandom 1000 B | 118.6k / 122.0k | 107.6k / 105.2k   | 0.908 / 0.862 | 1.029 / 1.038               | no difference beyond the noise |
| 49754708499 | Xeon Platinum 8370C | R2 fillrandom 1000 B | 141.1k / 143.7k | 198.5k / 207.8k   | 1.407 / 1.448 | 1.080 / 1.016               | this engine faster             |
| 49752005139 | Xeon 6975P-C        | A YCSB A             | 355.4k / 353.6k | 459.7k / 430.0k   | 1.293 / 1.216 | 1.325 / 1.436               | no difference beyond the noise |
| 49751843601 | Xeon Platinum 8573C | A YCSB A             | 255.1k / 257.2k | 319.9k / 324.0k   | 1.254 / 1.259 | 1.035 / 0.999               | this engine faster             |
| 49754708499 | Xeon Platinum 8370C | A YCSB A             | 258.4k / 243.9k | 361.0k / 348.6k   | 1.398 / 1.429 | 0.931 / 0.898               | this engine faster             |
| 49752005139 | Xeon 6975P-C        | B YCSB B             | 859.2k / 891.0k | 1025.3k / 1084.1k | 1.193 / 1.217 | 5.658 / 3.971               | no difference beyond the noise |
| 49751843601 | Xeon Platinum 8573C | B YCSB B             | 695.4k / 695.2k | 851.8k / 856.7k   | 1.225 / 1.232 | 1.390 / 1.411               | this engine faster             |
| 49754708499 | Xeon Platinum 8370C | B YCSB B             | 664.4k / 674.2k | 918.0k / 902.1k   | 1.382 / 1.339 | 1.110 / 1.193               | this engine faster             |

On every Xeon 6975P-C row, YCSB's "no difference" verdicts come from that
job's 28.3% floor, which the 1000 B fillseq cell set. YCSB A's and B's own
spreads on that job are 5.6% or less. The verdict rule uses one floor per job, as
the prediction said.

## Against the first run (Q1)

The median of each engine's per-order medians, as a change from the first
run, on the CPU models that ran the same cells in both runs:

| CPU          | Cell | RocksDB | This engine | Wider of the two floors |
| ------------ | ---- | ------- | ----------- | ----------------------- |
| EPYC 7763    | S1   | +3.2%   | +2.2%       | 7.6%                    |
| EPYC 7763    | R1   | +4.7%   | −0.5%       | 7.6%                    |
| Xeon 6975P-C | S1   | +3.6%   | −0.2%       | 9.3%                    |
| Xeon 6975P-C | R1   | +1.4%   | −1.2%       | 9.3%                    |
| Xeon 6975P-C | S2   | +19.1%  | −3.9%       | 28.3%                   |
| Xeon 6975P-C | R2   | +9.7%   | −3.6%       | 28.3%                   |
| Xeon 6975P-C | A    | +13.2%  | +3.0%       | 28.3%                   |
| Xeon 6975P-C | B    | +11.8%  | +5.0%       | 28.3%                   |

RocksDB rose in all 8 cells and this engine moved both ways. None of the changes is larger than its floor, so this run does not show how
much the rebuild is worth to RocksDB. It shows the direction, and that at
100 B it is a few percent. The rebuild gave RocksDB hardware CRC32C for its
WAL, AVX2 for its XXH3 block checksums, and `-mavx2 -mbmi -mlzcnt`
everywhere, and built this engine for x86-64-v3 too; which part moved
RocksDB's rate was not separated.

## Predictions, scored

| #   | Prediction                                                                                    | Measured                                                         | Held                                                                     |
| --- | --------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- | ------------------------------------------------------------------------ |
| Q1  | RocksDB's fill rate up 0% to 15% on each CPU model in both runs; this engine within 5%        | RocksDB +1.4% to +19.1% on the fills; this engine −3.9% to +2.2% | no: the Xeon 6975P-C's 1000 B fillseq rose 19.1%, inside its 28.3% floor |
| Q2  | Xeon 6975P-C 100 B: fillseq 1.8 to 2.4, fillrandom 1.05 to 1.40, both faster beyond the noise | 2.100 to 2.185; 1.291 to 1.297; both faster                      | yes                                                                      |
| Q3  | 1000 B fills 0.85 to 2.0 over all jobs                                                        | 0.788 to 1.867                                                   | no: the Xeon 6975P-C's fillrandom, RocksDB first, was 0.788              |
| Q4  | YCSB A 1.2 to 2.4, B 1.1 to 1.5; Xeon 6975P-C B read p99 above 2x                             | A 1.216 to 1.429; B 1.193 to 1.382; p99 3.971 to 5.658           | yes. On the other two Xeons the B p99 was 1.110 to 1.411                 |
| Q5  | EPYC 7763 RocksDB 100 B fillseq under 40% of its Xeon 6975P-C rate                            | 29.6% at most                                                    | yes                                                                      |
| Q6  | Probe reports software CRC32C, every job hardware; options identical                          | as predicted, OPTIONS files and LOG option lines identical       | yes                                                                      |
| Q7  | Write amp 1.0 to 1.7 in every fill cell                                                       | 0.985 to 1.551                                                   | no: the 8370C's 1000 B fillseq, RocksDB first, was 0.985                 |

The 1000 B cells were the most uncertain part of both predictions, and they
came out more CPU-dependent than either guessed. Three different Xeon models
gave three different answers: a probable small loss, no difference, and a
1.4x to 1.9x win.

## Limits

- Runners only, with 4 vCPUs; the laptop has not been rerun.
- 2 rounds per order per job. The 1000 B fillseq cell is noisy on two
  CPUs.
- Each cell ran on two or three CPU models, one job each, except the EPYC
  7763's two 100 B jobs.
- The compile line for RocksDB's `crc32c.cc` was not captured.
- CPU time per write is in the rows but not analysed here.
- 8 client threads only; RocksDB's statistics off.
