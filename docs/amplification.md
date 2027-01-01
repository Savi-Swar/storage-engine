# Write and space amplification on YCSB A and F

> **Dec 16 note: RocksDB's build on Linux runners.** The runner runs here built RocksDB for rustc's default x86 target, which computed its write-ahead log's CRC32C in software. The figures are byte counts, which do not depend on how fast a checksum runs, though a faster RocksDB could be at a different point in its compactions when space is read. RocksDB's run times here (one aside) are from the slower build. See the [audit](rocksdb-build-audit.md).

The target is write and space amplification within 20% of RocksDB. The
README's compaction study covered workload A on the laptop. This page adds
workload F, finds where the extra bytes come from, and records what changed.

Everything here was measured by `scripts/amp_study.sh` on one GitHub Actions
Linux runner (the `amp-study` workflow): 1,000,000 records of 1,000-byte
values loaded, then 1,000,000 operations, 8 client threads, three runs per
configuration from a fresh load, in rotating order. The figures are byte
counts (the engines' own counters and the directory size at the end of the
run), not timings, so a shared runner is good enough for them. Its
throughput is not a result. The directory size leaves out tables that
compaction had deleted and this engine still held open (the README's Limits).

RocksDB's byte counts up to Dec 8 come from its statistics
(`enable_statistics()`), which on a Linux runner made RocksDB several times
slower (Dec 10, `results/fillbench/2026-12-10-rocksdb-runner/`). The Dec 10
rerun at the end of this page ran RocksDB with statistics on and off on one
runner: its write and space amplification were the same to two decimals
either way, so the ratios do not depend on them. Its ratios differ from
Dec 8's for another reason, on this engine's side.

## Before: no configuration is inside 20% on both workloads

Run 48072710195, commit ae901de
(`results/compaction/2026-12-08-linux/before/ycsb.jsonl`). Medians of three;
the ratio is to RocksDB's median.

| Workload | Configuration          | write amp    | space amp    |
| -------- | ---------------------- | ------------ | ------------ |
| A        | 1 thread, round-robin  | 3.78 (1.12x) | 1.68 (1.40x) |
| A        | 1 thread, min-overlap  | 3.87 (1.15x) | 1.42 (1.18x) |
| A        | 4 threads, round-robin | 4.07 (1.21x) | 1.26 (1.05x) |
| A        | 4 threads, min-overlap | 4.01 (1.19x) | 1.26 (1.05x) |
| A        | RocksDB                | 3.37         | 1.20         |
| F        | 1 thread, round-robin  | 4.12 (1.22x) | 1.55 (1.29x) |
| F        | 1 thread, min-overlap  | 3.87 (1.15x) | 1.50 (1.25x) |
| F        | 4 threads, round-robin | 4.07 (1.21x) | 1.77 (1.47x) |
| F        | 4 threads, min-overlap | 4.07 (1.21x) | 1.26 (1.05x) |
| F        | RocksDB                | 3.37         | 1.20         |

The default (1 thread, round-robin) is outside the target on space on A and
on both figures on F. The best configuration, 4 threads with min-overlap,
is inside on A and 1% outside on F's write amplification; one of its three
F runs ended at a space amplification of 1.77.

## Where the bytes go

Bytes written per byte the client wrote, by where they were written
(medians of three; load and run together):

| Workload | Configuration          | log  | flush | compaction | total |
| -------- | ---------------------- | ---- | ----- | ---------- | ----- |
| A        | 1 thread, round-robin  | 1.02 | 1.00  | 1.76       | 3.78  |
| A        | 4 threads, min-overlap | 1.02 | 1.00  | 1.99       | 4.01  |
| A        | RocksDB                | 1.01 | 0.80  | 1.57       | 3.37  |
| F        | 1 thread, round-robin  | 1.02 | 1.00  | 2.10       | 4.12  |
| F        | 4 threads, min-overlap | 1.02 | 1.00  | 2.04       | 4.07  |
| F        | RocksDB                | 1.01 | 0.80  | 1.57       | 3.37  |

RocksDB's flush writes 0.80 of what the client wrote, and ours writes all of
it. Both workloads update keys drawn from a Zipfian distribution, so one
memtable holds many versions of the popular keys. RocksDB writes the newest
version of each to the table file. Our flush wrote every version and left
the older ones for the first compaction to drop. That is 0.20 of the 0.41 to
0.75 gap; the rest is compaction.

## Flush only what a reader can see: prediction, written before measuring

The change: a flush leaves out a version when a newer version of the same
key is visible to every snapshot (the rule compaction already applies).

- Flush bytes fall from 1.00 to between 0.78 and 0.85 of the client's bytes
  on A and on F.
- Compaction's written bytes do not change beyond the spread between runs
  (about 0.15): compaction already dropped those versions, so its output is
  the same. The bytes it reads fall.
- So write amplification falls by 0.15 to 0.22 in every configuration of
  ours: on A to between 3.56 and 3.63 with the default and 3.79 to 3.86 with
  4 threads and min-overlap; on F to between 3.90 and 3.97 and between 3.85
  and 3.92. Every configuration would then be inside 20% of RocksDB's 3.37
  on write amplification (under 4.05).
- The load phase does not change: it writes each key once.
- Space amplification does not improve by more than the spread between
  runs. It is measured when the run ends and depends on how much compaction
  is still owed. The default would stay outside the target on space.

## Results: the flush writes 0.81 of the client's bytes; the totals moved less than runners differ

Three runs of the `amp-study` workflow. In each, every configuration of ours
ran on two builds back to back on one runner, alternating which went first
(`scripts/amp_study.sh` with a base commit): the base is main before the
change (5ee9a55) and the head is the change. The first unpaired "after" run
was thrown away: it had landed on a runner whose RocksDB figures differed
from the "before" run's, so its difference could not be told from the
runner's. Tables below are by `scripts/amp_pair_table.py`, medians of three
with the range.

| Run | What it is |
| --- | --- |
| 48085255273, `same-binary/` | Both arms ran the base's binary by a build mistake (211d4e9 fixed it, and the workflow now fails when the two binaries are identical). Kept as the noise floor: what the order of two runs alone does. |
| 48092590847, `paired-1/` | Base against head. The runner stalled writes: 211 to 562 stalls a run of ours, where the other runs had almost none. |
| 48098900302, `paired-2/` | Base against head, on a runner like the "before" run's. |

The noise floor: with one binary in both arms, the medians of write
amplification differed between the arms by up to 0.17 and of space
amplification by up to 0.22 (workload F, 1 thread, min-overlap, both).

The two paired runs are not comparable with each other. On paired-1's runner
compaction wrote 1.3 to 1.7 of the client's bytes where paired-2's wrote 1.9
to 2.1, most runs ended with one memtable not yet flushed (25 flushes where
paired-2 always made 26: 23 of 24 base runs and 9 of 24 head runs), and
RocksDB's own space amplification was 1.48 on A against 1.20. So
each run is read on its own, base against head.

### paired-2 (few stalls)

| Workload | Configuration          | write amp, base     | write amp, head        | space amp, base     | space amp, head        | flush, base | flush, head |
| -------- | ---------------------- | ------------------- | ---------------------- | ------------------- | ---------------------- | ----------- | ----------- |
| A        | 1 thread, round-robin  | 4.04 (4.04 to 4.12) | 3.93 (3.86 to 3.97) \* | 1.38 (1.25 to 1.58) | 1.18 (1.18 to 1.51)    | 1.00        | 0.81        |
| A        | 1 thread, min-overlap  | 3.91 (3.87 to 3.96) | 3.89 (3.77 to 3.89)    | 1.45 (1.41 to 1.48) | 1.17 (1.17 to 1.44)    | 1.00        | 0.81        |
| A        | 4 threads, round-robin | 4.07 (4.01 to 4.11) | 3.78 (3.73 to 3.83) \* | 1.82 (1.26 to 1.99) | 1.54 (1.19 to 1.63)    | 1.00        | 0.81        |
| A        | 4 threads, min-overlap | 4.01 (4.01 to 4.07) | 3.89 (3.78 to 3.92) \* | 1.26 (1.26 to 1.26) | 1.19 (1.19 to 1.73)    | 1.00        | 0.81        |
| A        | RocksDB                | 3.37 (3.37 to 3.38) |                        | 1.20 (1.20 to 1.20) |                        | 0.80        |             |
| F        | 1 thread, round-robin  | 4.16 (4.13 to 4.34) | 3.93 (3.90 to 4.11) \* | 1.25 (1.19 to 1.43) | 1.18 (1.15 to 1.55)    | 1.00        | 0.81        |
| F        | 1 thread, min-overlap  | 4.12 (3.87 to 4.13) | 3.85 (3.80 to 3.89)    | 1.24 (1.24 to 1.46) | 1.17 (1.17 to 1.17) \* | 1.00        | 0.81        |
| F        | 4 threads, round-robin | 4.01 (4.01 to 4.13) | 3.83 (3.79 to 3.93) \* | 1.26 (1.26 to 1.77) | 1.86 (1.19 to 1.91)    | 1.00        | 0.81        |
| F        | 4 threads, min-overlap | 3.97 (3.97 to 4.01) | 3.83 (3.78 to 3.88) \* | 1.26 (1.26 to 1.26) | 1.19 (1.19 to 1.19) \* | 1.00        | 0.81        |
| F        | RocksDB                | 3.37 (3.37 to 3.38) |                        | 1.20 (1.20 to 1.20) |                        | 0.80        |             |

\* the two builds' ranges do not overlap.

### paired-1 (a stalling runner)

| Workload | Configuration          | write amp, base     | write amp, head        | space amp, base     | space amp, head        | flush, base | flush, head |
| -------- | ---------------------- | ------------------- | ---------------------- | ------------------- | ---------------------- | ----------- | ----------- |
| A        | 1 thread, round-robin  | 3.35 (3.35 to 3.62) | 3.19 (3.19 to 3.46)    | 1.69 (1.55 to 1.72) | 1.44 (1.38 to 1.48) \* | 0.96        | 0.80        |
| A        | 1 thread, min-overlap  | 3.26 (3.26 to 3.26) | 3.12 (3.12 to 3.12) \* | 1.69 (1.69 to 1.75) | 1.38 (1.38 to 1.38) \* | 0.96        | 0.81        |
| A        | 4 threads, round-robin | 3.53 (3.19 to 4.16) | 3.37 (3.16 to 3.42)    | 1.70 (1.37 to 2.13) | 1.49 (1.20 to 1.71)    | 0.96        | 0.81        |
| A        | 4 threads, min-overlap | 3.62 (3.19 to 3.65) | 3.16 (3.16 to 3.47)    | 1.76 (1.70 to 2.26) | 1.20 (1.20 to 1.52) \* | 0.96        | 0.81        |
| A        | RocksDB                | 3.32 (3.32 to 3.39) |                        | 1.48 (1.32 to 1.48) |                        | 0.80        |             |
| F        | 1 thread, round-robin  | 3.35 (3.35 to 3.35) | 3.15 (3.15 to 3.21) \* | 1.75 (1.74 to 1.75) | 1.50 (1.45 to 1.56) \* | 0.96        | 0.80        |
| F        | 1 thread, min-overlap  | 3.26 (3.26 to 3.26) | 3.12 (3.12 to 3.12) \* | 1.75 (1.69 to 1.75) | 1.45 (1.40 to 1.45) \* | 0.96        | 0.81        |
| F        | 4 threads, round-robin | 3.61 (3.53 to 3.62) | 3.37 (3.16 to 3.66)    | 2.13 (1.79 to 2.20) | 1.20 (1.19 to 1.69) \* | 0.96        | 0.81        |
| F        | 4 threads, min-overlap | 3.66 (3.19 to 3.84) | 3.37 (3.16 to 3.64)    | 1.70 (1.59 to 2.02) | 1.40 (1.20 to 1.60)    | 0.96        | 0.80        |
| F        | RocksDB                | 3.39 (3.32 to 3.39) |                        | 1.18 (1.17 to 1.18) |                        | 0.80        |             |

### Against the prediction

| Predicted | paired-2 | paired-1 |
| --- | --- | --- |
| Flush bytes fall from 1.00 to between 0.78 and 0.85 | 1.00 to 0.81: held | 0.96 to 0.80 or 0.81: held (one memtable unflushed in 23 of 24 base runs and 9 of 24 head runs) |
| Compaction's written bytes change by less than 0.15 | 7 of 8 configurations; A with 1 thread and min-overlap rose 0.17, ranges apart | 7 of 8; A with 4 threads and min-overlap fell 0.31, ranges overlapping |
| Write amplification falls by 0.15 to 0.22 in every configuration | fell in all 8, by 0.02 to 0.29; inside the band in 1 of 8 | fell in all 8, by 0.15 to 0.46; inside the band in 3 of 8 |
| Workload A with the defaults ends between 3.56 and 3.63 | 3.93: missed | 3.19: missed |
| Every configuration inside 20% of RocksDB on write amplification | by medians yes (worst 3.93, 1.16x); one run of 24 outside (F, 1 thread, round-robin, 4.11, 1.22x) | yes (worst median 3.37, 1.01x; worst run 3.66, 1.08x) |
| The load phase does not change | held within the noise floor: within 0.07 in 7 of 8; F with 1 thread and round-robin base 3.14, head 3.27 (0.13) | held: 2.69 and 2.69 |
| Space amplification does not improve beyond the spread | medians fell in 7 of 8, by 0.07 to 0.28, ranges apart in 2; F with 4 threads and round-robin rose 0.60 (1.26 to 1.86), ranges overlapping | missed: fell in all 8, by 0.21 to 0.93; ranges apart in 6 |
| The default stays outside the target on space | missed: 1.18 on A and on F against RocksDB's 1.20 (0.98x); one run of three on each at 1.51 and 1.55 | A 1.44 against 1.48 (0.97x); F 1.50 against 1.18 (1.27x), outside |

What held is what was reasoned from the bytes: the flush writes 0.19 less
of the client's bytes (0.16 where one memtable is left unflushed) and the
load is untouched. What missed is everything predicted about totals. The
absolute levels were predicted from the "before" run's 3.78 (commit
`ae901de`, A with 1 thread and round-robin). In the paired runs the base
build, `5ee9a55`, measured 4.04 in that configuration on paired-2's runner
and 3.35 on paired-1's, so the base moves between runs by more than the
change is worth. The size of the fall in a
configuration is the flush's 0.19 plus or minus a change in compaction's
bytes that is as large as the noise floor's 0.17.

The fall in space amplification was not predicted and is not explained. The
run phase of these studies is 1,000,000 operations, which takes 2.7 to 6.2
seconds for ours, so the space amplification read at its end is a reading of how far
compaction had got at one moment a few seconds after the load. A longer run
phase is the next section.

## A longer run phase: 10,000,000 operations (paired-3)

Run 48103477576: the same pairing (base 5ee9a55, the head with the flush
change) with a run phase of 10,000,000 operations instead of 1,000,000, so
the run phase takes 34 to 61 seconds for ours and 105 to 143 for RocksDB. Each
run flushed 103 memtables. No prediction was written for this run before
it; it was started to see whether the short run phase explained the space
figures above.

| Workload | Configuration          | write amp, base     | write amp, head        | space amp, base     | space amp, head        | flush, base | flush, head | compaction, base | compaction, head |
| -------- | ---------------------- | ------------------- | ---------------------- | ------------------- | ---------------------- | ----------- | ----------- | ---------------- | ---------------- |
| A        | 1 thread, round-robin  | 3.26 (3.24 to 3.27) | 2.72 (2.60 to 2.77) \* | 2.35 (2.12 to 2.38) | 1.68 (1.63 to 1.86) \* | 1.01        | 0.52        | 1.22             | 1.18             |
| A        | 1 thread, min-overlap  | 3.25 (3.12 to 3.25) | 2.74 (2.57 to 2.74) \* | 2.00 (1.73 to 2.30) | 1.69 (1.50 to 2.05)    | 1.01        | 0.52        | 1.21             | 1.20             |
| A        | 4 threads, round-robin | 3.46 (3.35 to 3.62) | 3.04 (2.87 to 3.08) \* | 1.87 (1.87 to 2.38) | 1.73 (1.50 to 1.76) \* | 1.01        | 0.52        | 1.42             | 1.49             |
| A        | 4 threads, min-overlap | 3.45 (3.44 to 3.46) | 2.96 (2.93 to 2.97) \* | 2.07 (1.70 to 2.16) | 1.70 (1.59 to 1.72)    | 1.01        | 0.52        | 1.41             | 1.41             |
| A        | RocksDB                | 2.84 (2.84 to 2.85) |                        | 1.60 (1.42 to 1.64) |                        | 0.51        |             | 1.32             |                  |
| F        | 1 thread, round-robin  | 3.28 (3.26 to 3.33) | 2.77 (2.73 to 2.97) \* | 2.12 (1.90 to 2.15) | 1.77 (1.64 to 1.78) \* | 1.01        | 0.52        | 1.24             | 1.23             |
| F        | 1 thread, min-overlap  | 3.27 (3.26 to 3.33) | 2.78 (2.75 to 2.85) \* | 1.97 (1.83 to 2.38) | 1.60 (1.57 to 1.67) \* | 1.01        | 0.52        | 1.23             | 1.23             |
| F        | 4 threads, round-robin | 3.40 (3.35 to 3.41) | 3.12 (2.90 to 3.24) \* | 1.72 (1.66 to 2.08) | 1.53 (1.37 to 1.63) \* | 1.01        | 0.52        | 1.36             | 1.58             |
| F        | 4 threads, min-overlap | 3.48 (3.44 to 3.49) | 2.94 (2.93 to 3.03) \* | 1.66 (1.56 to 1.74) | 1.71 (1.40 to 1.92)    | 1.01        | 0.52        | 1.44             | 1.40             |
| F        | RocksDB                | 2.85 (2.81 to 2.86) |                        | 1.45 (1.36 to 1.67) |                        | 0.51        |             | 1.34             |                  |

\* the two builds' ranges do not overlap.

What it shows:

- **The flush writes half of the client's bytes, as RocksDB's does.** 0.52
  against the base's 1.01 and RocksDB's 0.51. With ten operations per record
  on a zipfian key choice, about half the versions in a memtable have a
  newer version in the same memtable. In the short run it was a fifth.
- **Write amplification fell in all eight configurations, by 0.27 to 0.54,
  ranges apart in every one.** Compaction's written bytes did not move
  beyond the ranges in any configuration (largest change: F with 4 threads
  and round-robin, 1.36 to 1.58, ranges overlapping).
- **Against RocksDB's 2.84 (A) and 2.85 (F), every configuration is inside
  20% on write amplification**: 0.96x to 0.97x with 1 compaction thread, the
  setting matched to this harness's RocksDB (`max_background_jobs = 2`), and
  1.03x to 1.09x with 4 threads. The worst single run of 24 is 1.13x (F, 4
  threads, round-robin). The base was 1.14x to 1.22x.
- **Space amplification is inside 20% in seven of eight configurations by
  medians, and the default on F is the one outside**: 1.77 against 1.45,
  1.22x. On A the four are 1.05x to 1.08x; on F the other three are 1.05x,
  1.10x and 1.18x. The base was 1.15x to 1.47x (1.145 at the low end). Space amplification fell in
  seven of eight (by 0.14 to 0.67, ranges apart in five) and rose by 0.05
  in one, ranges overlapping. RocksDB's own three runs span 1.42 to 1.64 on
  A and 1.36 to 1.67 on F, so a median of three is a coarse reading here.
- **Write stalls fell.** The base stalled writers 1,806 to 3,727 times a run
  on A and 387 to 1,868 on F; the head 545 to 1,649 and 117 to 852. The
  runner's throughput is not a result, and none is reported.

So with a run phase long enough for a memtable to hold several versions of
a key, the flush leaves out 0.49 of the client's bytes, not the 0.19 of the
short runs, and write amplification meets the target in every
configuration. Space amplification meets it everywhere but the default
configuration on F, at 1.22x on a reading whose spread is as large as the
gap.

Limits: one runner, one run of the workflow, three runs per configuration;
the committed rows' machine fields are empty (the harness did not fill them
on Linux; this PR's `ycsb.rs` change does, for later runs), so "one runner"
rests on the workflow being one job;
1,000,000 records, so the tree has three levels; the figures are for
zipfian A and F only.

## With RocksDB's statistics off (Dec 10)

Run 48547698810 (`results/compaction/2026-12-10-linux-statsoff/`, prediction
committed before it): main's code at b6c0f44 on one runner (AMD EPYC 7763,
4 vCPUs), RocksDB twice, with statistics on and off, and every
configuration's write amplification from the operating system's
per-process count, so both engines are counted the same way. A and F, a
10,000,000-operation pass and a 1,000,000-operation pass, three runs each.

| Workload | Configuration | write amp (vs RocksDB off) | space amp (vs RocksDB off) |
| --- | --- | --- | --- |
| A | 1 thread, round-robin | 3.39 (1.17x) | 1.37 (1.03x) |
| A | 1 thread, min-overlap | 3.13 (1.09x) | 1.32 (0.99x) |
| A | 4 threads, round-robin | 3.31 (1.15x) | 1.26 (0.95x) |
| A | 4 threads, min-overlap | 3.16 (1.10x) | 1.32 (0.99x) |
| A | RocksDB, statistics on | 2.89 (1.00x) | 1.33 (1.00x) |
| A | RocksDB, statistics off | 2.89 | 1.33 |
| F | 1 thread, round-robin | 3.39 (1.17x) | 1.37 (1.03x) |
| F | 1 thread, min-overlap | 3.15 (1.09x) | 1.33 (1.00x) |
| F | 4 threads, round-robin | 3.38 (1.17x) | 1.32 (0.99x) |
| F | 4 threads, min-overlap | 3.15 (1.09x) | 1.31 (0.99x) |
| F | RocksDB, statistics on | 2.89 (1.00x) | 1.33 (1.00x) |
| F | RocksDB, statistics off | 2.89 | 1.33 |

(10,000,000 operations, medians of 3.)

- **Statistics do not change RocksDB's bytes.** Write amplification 2.89 at
  10M operations and 3.38 at 1M, space 1.33 and 1.20, the same to two
  decimals with statistics on and off, while statistics off ran it about
  twice as fast.
- **At 10M operations every configuration is inside 20% on both write
  (1.09x to 1.17x) and space (0.95x to 1.03x).** At 1M operations write is
  1.12x to 1.18x on A and 1.13x to 1.16x on F, except F with 4 threads and
  round-robin.
- **These are not the Dec 8 ratios, and the difference is this engine's.**
  RocksDB's write amplification moved from 2.84 and 2.85 to 2.88 (its own
  count, statistics on). Ours rose from 2.72 to 3.12 (paired-3, head) to
  3.13 to 3.39, and its space amplification fell from 1.53 to 1.77 to 1.26 to
  1.37. The flush writes the same 0.52 of the client's bytes; compaction
  writes 1.58 to 1.83 of them against 1.18 to 1.58, and no run stalled a
  writer where Dec 8's stalled 482 to 827 times. The runner differs and main
  has compaction changes since Dec 8's build (834deca, d2867d9); this run
  does not separate the two. A later paired run did not separate them by
  its pre-set rule either, but showed that main's code gives Dec 8-like
  figures on a stalling runner, so a runner change alone can produce a
  move of that size
  ([The Dec 8 build against main on one runner](#the-dec-8-build-against-main-on-one-runner-dec-10)).
- **Bytes outside the tree.** In 4 runs, all with 4 threads and round-robin
  at 1M operations, the directory held 830 to 928 MB more than the tree's
  levels (6 to 38 MB in every other run), and the process wrote 5.3% to
  6.5% more than the engine counted. That is F's 1.28x write and 1.66x
  space at 1M operations, outside the 20% target. These runs were not measured again, but they have the signature that a settle removed in all 40 runs of a follow-up on another runner, compactions still running when the run phase was measured (next section), so that is very likely what they were.

The run phase's figures, here and on Dec 8, for both engines, are read
right after the last operation, with no settle (the load phase settles;
the run phase does not), so they include whatever compaction has not yet
done; the two studies are measured the same way.

Limits: one runner, one run, three runs per configuration, A and F only.

## Bytes outside the tree: compactions still running (Dec 10)

Run 48569308608 (`results/compaction/2026-12-10-offtree/`, prediction
committed before it), on another runner (Intel Xeon 6975P-C, 4 vCPUs): A
and F at 1,000,000 operations, this engine's 4 configurations and RocksDB
with statistics off, 5 runs each, every run measured at the end of the run
phase as before and again after a settle (`ycsb --settle-after-run`, which
flushes and waits until no compaction runs or is picked).

- **At the end of the run phase, 37 of 40 runs of ours had more than 100 MB
  outside the tree's levels**, in every configuration, in table files (more than 100 MB beyond the levels in 36 of 37 of those runs, 99 MB in the other; the write-ahead logs were 36 to 38 MB in every run). The process
  had written up to 14% more than the engine's count.
- **After the settle, none had any** (under 0.01 MB), and the operating
  system's count matched the engine's to 0.01% in all 40. So the bytes were
  compactions still running: outputs on disk, not yet in a level, and not
  yet in the engine's count, which adds a compaction's bytes when it
  installs the result. No file was left behind.
- **How many compactions are running at the end depends on the runner**: 37
  of 40 runs here, 4 of 24 at the same size on the EPYC 7763 runner above.
  RocksDB has the same effect: 3.13 and 3.25 at the end against 3.40 and
  3.41 settled. At 1,000,000 operations the end-of-run figures are a
  reading of a moment.
- **Settled, at 1,000,000 operations**: space amplification 0.96x to 1.03x
  RocksDB's, all 8 configurations inside 20%; write amplification 1.11x to
  1.28x, inside 20% in 3 of 8 (the default, 1 thread with round-robin, is at
  1.28x on both workloads). Runs of ours before RocksDB's in a round give a
  median of 1.18x write, those after it 1.24x.

Limits: one runner, 5 runs per configuration. A settle compacts until
nothing is left to pick, more than a store under load would have done by
then, so settled and end-of-run figures bound the comparison from two
sides. The 10,000,000-operation figures above had 6 to 38 MB outside the tree in every run, so no large compaction output was on disk outside the tree when they were read.

## Round-robin or min-overlap as the default (Dec 10)

Run 48582879810 (`results/compaction/2026-12-10-pick-ab/`, prediction and
decision rule committed before it), on an AMD EPYC 9V45 runner: 1
compaction thread, round-robin against min-overlap picking, A to F at
1,000,000 operations with a settle after each run (6 rounds) and A and F at
10,000,000 operations (4 rounds), the order alternating by round and every
ratio reported for both orders.

- After the settle at 1M operations, min-overlap's write amplification is
  0.83x round-robin's on A and F (3.76 against 4.53) and 0.98x to 1.00x on
  B to E; space amplification is 1.00x on B to E and 1.06x to 1.07x on A
  and F.
- That difference is the settle's: at the end of the run phase the two are
  within 2% (3.49 to 3.51 against 3.53), and round-robin's settle then
  compacts 0.64 to 0.99 of the client's bytes against min-overlap's 0.28 to
  0.45.
- At 10M operations, read at the end of the run, the two write the same
  (0.988x to 1.005x by order). On this runner compaction was behind the
  client there (339 to 473 write stalls a run for both).
- Throughput and read p99 are within 10% on every workload in both orders.

By the decision rule the default stays round-robin: the 10M pass shows no
write saving. A 10M pass with a settle, or one on a runner where
compaction keeps up, could still separate the two: on the stall-free
statistics-off runner above, 1 thread with min-overlap wrote 3.14 against
round-robin's 3.39 at 10M operations (0.93x), but that was not an A/B in
one job with alternating order, so it does not change the decision.

## The default becomes min-overlap (Dec 24)

This is a new decision, made on other grounds than the Dec 10 rule. That
rule is still not met at 10,000,000 operations, and nothing here claims
that min-overlap writes less, or runs faster, than round-robin at that
size.

**The Dec 10 rule and where it stands.** The rule fixed before the Dec 10
run (`results/compaction/2026-12-10-pick-ab/prediction.md`) was: make
min-overlap the default if its write amplification is below 0.95x
round-robin's on A and F in both passes and both orders, with no
workload's ops/s or read p99 worse by more than 10% in both orders. On the
Dec 23 scored jobs (`results/amp-20/2026-12-23-scored/`), min-overlap over
round-robin in the same job, 1 thread, after the settle, 12 pairs per size:

| Operations | Pairs below 0.95x | Median | Range |
| --- | --- | --- | --- |
| 1,000,000 | 11 of 12 | 0.878x | 0.743x to 0.977x |
| 10,000,000 | 5 of 12 | 0.973x | 0.895x to 1.005x |

So the write-amplification part of the rule is met at 1M and not at 10M.
"Both orders" is not tested by these jobs either: min-overlap ran before
round-robin in 2 of the 12.

**The grounds for the switch** are the amplification row this change is
for: which configuration stays inside 1.20x of RocksDB.

- **Dec 23, scored** (12 jobs, 1 thread): min-overlap is inside 1.20x of
  RocksDB in every run of its 4 cells on write and on space (write 0.95x
  to 1.08x). Round-robin is not: write at 1M is up to 1.35x on A and 1.23x
  on F.
- **Throughput** in the Dec 23 jobs, min-overlap over round-robin in the
  same job (1 thread, 6 jobs per workload and size): medians 1.00x to
  1.04x, single pairs 0.91x to 1.18x. The order within a job was not
  alternated, so this shows no loss, not a gain. The Dec 10 A/B, which
  did alternate, had throughput and read p99 within 10% on every workload.

**Unscored, exploratory** (`results/amp-20/2026-12-24-explore/`, round 3,
the retry branch, 10M settled, one run pair per job, four jobs). These
figures are not a test of the Dec 10 rule and are not counted above. On
the three runners where this engine stalled writers under 100 times,
round-robin wrote 1.21x, 1.21x and 1.32x RocksDB's bytes and min-overlap
1.06x each time (min-overlap over round-robin: 0.81x to 0.88x); on the
fourth both were within 1.04x of RocksDB (min-overlap over round-robin
1.02x). Round-robin's level-1 merges on those three read 4.5 to 6.1 GB of
level 2, min-overlap's 1.61 to 1.65 GB. This is why the retry's prediction
expects round-robin to miss at 10M on some runners.

So `Options::compaction_pick` now defaults to `MinOverlap`, as RocksDB's
does, and `ycsb --compaction-pick` to `min`. Round-robin stays as an
option. Every result in this repository dated before Dec 24 that ran "the
defaults" ran round-robin. Round-robin itself changed in the same PR: it
takes a file with nothing under it in the next level first (a move with
no rewrite), which removed its 1M misses in the unscored runs but not its
10M ones.

## The Dec 8 build against main on one runner (Dec 10)

Run 48661006649 (`results/compaction/2026-12-10-runner-vs-code/`, prediction
and decision rule committed before it), on an AMD EPYC 9V74 runner. The
Dec 8 paired-3 head (787ea63) and main (792e0c4, whose engine code is the
statistics-off run's) ran back to back in `scripts/amp_study.sh`'s paired
mode: every configuration, A and F, 10,000,000 operations, 4 rounds.

- **Head over base, medians by order.** Write amplification is 0.954x to
  1.044x in all 14 order cells. Space amplification is 0.892x to 1.140x,
  with 3 cells outside the predicted 0.90x to 1.10x, never on the same side
  in both orders. By the rule fixed before the run, the result is "not
  separated": a code effect of up to about 14% on space amplification at
  the end of the run phase is not ruled out.
- **Main's code on this runner gives Dec 8's figures.** This runner is an
  AMD EPYC 9V74; the statistics-off runner was an EPYC 7763, and Dec 8's
  model was not recorded. Write amplification here is 2.76 to 3.10 from the
  operating system's count, against 3.13 to 3.39 on the statistics-off
  runner. Space amplification is 1.50 to 1.84 against 1.26 to 1.37. Every
  run here stalled writers (339 to 1,023 times); none did there.
- **RocksDB.** Its write amplification was 2.84 to 2.89 on all three
  runners. Its space amplification on F was steady (1.33 here and on the
  statistics-off runner), but on A it rose with this runner: 1.36 to 1.65,
  median 1.61, against 1.33.

So a runner change alone can move this engine's figures by as much as
they moved between Dec 8 and Dec 10: where compaction falls behind the
writers, it writes less during the run phase and leaves more on disk at
its end. Whether the code also contributes on a stall-free runner like
the statistics-off one was not measured: the Dec 8 build has not run on
one. This comparison is an observation across runners of different
models, not paired, and not part of the decision rule.

On this runner, space amplification on F is outside the 20% target in both
round-robin configurations: 1.39x with 1 thread, 1.25x with 4. On A it is
1.03x to 1.13x, against a RocksDB whose own A space amplification was
higher here than on the statistics-off runner. Write amplification is
inside the target everywhere (0.96x to 1.08x).

`amp_study.sh`'s alternation did not balance the orders over 4 rounds:
both 4-thread min-overlap configurations ran the head first every time.
