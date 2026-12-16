# Block-cache shard dose, with RocksDB as a matched arm (outcome)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software and its XXH3 block checksums with SSE2, while this engine's CRC32 used the CPU's instructions. On Dec 16, building both for x86-64-v3 with PCLMULQDQ changed RocksDB's rate by +1.4% to +19.1% in the cells measured, each inside its job's noise. RocksDB's figures here are from the slower build, so the ratios to RocksDB may flatter this engine. Not rerun; see the [audit](../../docs/rocksdb-build-audit.md).

**Nothing merges.** No candidate (`s32`, `s48`, `s64`) passed rule A
(against main) or rule B (within 1.5x of the matched RocksDB arm) on any
of the four scored dispatches. **All four scored dispatches ran on the
Xeon 6975P-C. The Xeon Platinum 8573C is untested: no candidate passed
or failed on it.** The 8 measured dispatches gave no tail dispatch on
that model. So,
as the prediction states, this run has no merge decision. A scored 8573C
dispatch could not have changed that: a merge needs a pass on one scored
dispatch on each Intel model, and every candidate failed both rules on
every 6975P-C dispatch.

**The dose curve is clean and repeats across four dispatches.**

- More block-cache shards cut C's read p99 against main:
  - `s32` 0.58x to 0.81x;
  - `s48` 0.24x to 0.35x;
  - `s64` 0.18x to 0.21x.
- They raise E's scan p99 in step:
  - `s32` 1.25x to 1.26x;
  - `s48` 1.45x to 1.47x;
  - `s64` 1.59x to 1.62x.
- E's insert, B's update and D's insert p99 rise with them.
- There is no shard count where C's cut arrives before E's cost: the
  one that reaches 0.3x on C (`s64`, and `s48` on two dispatches) is
  already 1.45x or more on E's scan.

**Main and every arm fail rule B on point reads, not on writes or
scans.**

- Against RocksDB on the same runner, `s64`'s point-read p99s are:
  - C 2.4x to 3.1x;
  - A 2.1x to 2.2x;
  - B 1.8x;
  - D 1.6x to 1.7x;
  - F 2.4x to 2.5x.
- F's read-modify-write p99 is 1.4x to 1.6x.
- A's and F's read p99s barely move with the shard count (`s64` 0.85x to
  0.97x of main's).
- Rule B's second test (not worse than both main and RocksDB) held for
  every arm on every cell.
- RocksDB's E insert p99 is 16.8x to 18.5x main's and its E scan p99 is 3.0x,
  so all of our arms are far inside 1.5x of RocksDB on E.
- The gap to RocksDB that the roadmap rule measures is the point-read
  tail. More block-cache shards close part of C's and B's share of it,
  not A's or F's.

**Rule B was added after the shard run's results (PR 121) were seen.** It
was written in the addendum before any measured dispatch of this run,
and scored only on this run's dispatches.

**Not structural.** RocksDB, through the same harness on the same runner
model, with the same 8 client threads on 4 vCPUs, holds C's read p99 at
9.2 to 9.7 us, against main's 129.6 to 131.0 us. The remaining read-tail
gap is not a property of 8 threads on 4 vCPUs.

## Provenance

- The prediction (7dde956), its addendum and the six-arm runner were
  pushed at e4101d3 (07:13:18Z) before any measured dispatch.
- Every dispatch below ran at e4101d3, from 07:13:40Z on. The branch's
  later commits add only `analyse.py`, `summary.json`, `runner-tail/` and
  this file. `prediction.md` and `runner/` are byte-identical to e4101d3.
- The runner fetches each arm by SHA and stops if two arms build the
  same binary. It also stops if any row lacks `settle_l0_empty: true`, so
  every arm, RocksDB included, starts its run phase with an empty L0.
- `analyse.py` checks:
  - each row's commit, engine, size, thread count and settle flag;
  - that the six arms ran every workload in every round in the runner's
    order.
- It recomputes the `SHARDS`, `OFFCPU` and `WAKE` counts from the raw
  `bpftrace` output and checks them against the lines the runner printed.
  It writes `summary.json`.
- No money was spent: all runs used the free GitHub runners of
  `Savi-Swar/offload`.

| offload run | started (UTC) | runner model        | class (main's round-1 C read p99) | what happened                    |
| ----------- | ------------- | ------------------- | --------------------------------- | -------------------------------- |
| 49080682829 | 07:13:40      | Xeon Platinum 8573C | notail (14.0 us)                  | smoke (`SMOKE=1`), not scored    |
| 49082874306 | 07:38:52      | AMD EPYC 9V74       | neither (51.0 us)                 | try 1, stopped after round 1's C |
| 49084192046 | 07:54:04      | AMD EPYC 7763       | notail (17.3 us)                  | try 2, stopped after round 1's C |
| 49085520446 | 08:09:14      | AMD EPYC 9V74       | neither (64.1 us)                 | try 3, stopped after round 1's C |
| 49086877533 | 08:24:25      | Xeon 6975P-C        | tail (128.1 us)                   | try 4, **scored**                |
| 49096688693 | 10:10:09      | Xeon 6975P-C        | tail (135.4 us)                   | try 5, **scored**                |
| 49106477898 | 11:55:57      | Xeon 6975P-C        | tail (128.3 us)                   | try 6, **scored**                |
| 49116804305 | 13:41:31      | AMD EPYC 7763       | notail (17.1 us)                  | try 7, stopped after round 1's C |
| 49118318682 | 13:56:42      | Xeon 6975P-C        | tail (132.2 us)                   | try 8, **scored**; cap reached   |

The 8573C, which showed the tail in the shard run, came up once, for the
smoke run, and its main C read p99 there was 14.0 us (no tail). The 8573C
question from the prediction (std's table cache alone on that model)
stays open.

## Results: ratios against main

Overall ratios (median over 8 rounds against main's), one column per
scored dispatch in the order of the table above. The per-order ratios
are in `summary.json`. A candidate's failing cells below failed in both
orders, except three that sit at their bound:

- `s32`'s E scan on try 4 (1.25x overall, one order above) and try 8
  (1.26x overall, one order inside at 1.248);
- `s32`'s D throughput on try 5 (0.94x in one order);
- `s48`'s C read on three dispatches (0.24x to 0.35x overall; one order
  above 0.3x).

| cell         | `s16`               | `s32`               | `s48`               | `s64`               | `rocks`                 |
| ------------ | ------------------- | ------------------- | ------------------- | ------------------- | ----------------------- |
| C read p99   | 1.06 1.06 1.07 1.05 | 0.81 0.71 0.77 0.58 | 0.35 0.28 0.33 0.24 | 0.18 0.18 0.19 0.21 | 0.07 0.07 0.07 0.07     |
| E scan p99   | 0.99 1.00 1.01 1.00 | 1.25 1.26 1.26 1.26 | 1.45 1.46 1.47 1.46 | 1.59 1.61 1.60 1.62 | 2.96 3.01 3.00 3.00     |
| E insert p99 | 1.00 0.99 0.98 0.99 | 1.90 1.87 1.89 1.90 | 2.70 2.70 2.72 2.86 | 3.30 3.35 3.31 3.42 | 16.76 17.33 17.97 18.49 |
| B update p99 | 1.05 1.05 1.06 1.07 | 1.21 1.21 1.25 1.23 | 1.29 1.30 1.32 1.30 | 1.36 1.36 1.42 1.32 | 1.24 1.29 1.35 1.22     |
| D insert p99 | 1.02 1.08 1.02 1.02 | 1.18 1.23 1.15 1.16 | 1.19 1.24 1.17 1.22 | 1.23 1.27 1.24 1.21 | 1.16 1.17 1.13 1.13     |
| B read p99   | 0.74 0.72 0.77 0.72 | 0.45 0.46 0.49 0.49 | 0.39 0.41 0.39 0.42 | 0.35 0.37 0.37 0.41 | 0.20 0.21 0.20 0.23     |
| D read p99   | 0.85 0.88 0.87 0.84 | 0.64 0.63 0.67 0.59 | 0.56 0.57 0.57 0.53 | 0.56 0.53 0.53 0.50 | 0.33 0.33 0.32 0.31     |
| A read p99   | 0.95 0.99 1.01 0.98 | 0.95 0.96 0.98 0.97 | 0.96 0.94 0.95 0.94 | 0.93 0.97 0.97 0.96 | 0.44 0.46 0.44 0.45     |
| F read p99   | 0.94 0.95 0.95 0.95 | 0.89 0.90 0.89 0.93 | 0.84 0.88 0.90 0.88 | 0.85 0.87 0.89 0.88 | 0.36 0.35 0.36 0.36     |

Main's medians across the four dispatches:

- C read p99 129.6 to 131.0 us;
- E scan p99 477.1 to 483.6 us;
- E insert p99 142.4 to 144.8 us.

RocksDB's medians, in the same order: 9.2 to 9.7, 1,431.0 to 1,438.2 and
2,386.9 to 2,676.7 us.

**Rule A**, every dispatch:

- `s32` fails on C read (not cut to 0.3x), E scan, E insert, B update
  and D insert. On try 5 it also fails D's throughput (0.94x in one
  order).
- `s48` fails on E scan, E insert, B update and D insert, and on C read
  on three of the four.
- `s64` fails on E scan, E insert, B update and D insert. Its C read
  passes.
- Every other throughput passes (0.95x or more).

## Results: rule B, against the matched RocksDB arm

Overall ratios against RocksDB's medians. B1 needs 1.5x or less, overall
and in each order.

| cell         | main                    | `s16`                   | `s32`                  | `s48`               | `s64`               |
| ------------ | ----------------------- | ----------------------- | ---------------------- | ------------------- | ------------------- |
| C read p99   | 13.50 14.00 13.92 14.18 | 14.35 14.79 14.89 14.83 | 10.87 10.00 10.73 8.21 | 4.73 3.94 4.56 3.48 | 2.37 2.53 2.58 3.06 |
| B read p99   | 4.97 4.78 4.89 4.39     | 3.69 3.44 3.75 3.18     | 2.23 2.19 2.39 2.15    | 1.94 1.94 1.92 1.85 | 1.76 1.75 1.80 1.78 |
| D read p99   | 3.08 3.06 3.13 3.21     | 2.61 2.68 2.73 2.70     | 1.95 1.93 2.10 1.91    | 1.74 1.76 1.79 1.71 | 1.72 1.62 1.66 1.60 |
| A read p99   | 2.29 2.18 2.27 2.22     | 2.18 2.15 2.28 2.18     | 2.18 2.10 2.22 2.16    | 2.20 2.04 2.15 2.08 | 2.13 2.11 2.20 2.13 |
| F read p99   | 2.77 2.86 2.80 2.76     | 2.62 2.72 2.67 2.62     | 2.47 2.58 2.49 2.57    | 2.34 2.52 2.53 2.41 | 2.35 2.50 2.49 2.42 |
| F rmw p99    | 1.54 1.54 1.61 1.40     | 1.55 1.54 1.61 1.44     | 1.53 1.54 1.56 1.49    | 1.53 1.57 1.60 1.42 | 1.52 1.58 1.60 1.43 |
| A update p99 | 1.30 1.24 1.26 1.21     | 1.28 1.29 1.28 1.22     | 1.30 1.27 1.28 1.26    | 1.36 1.28 1.26 1.22 | 1.25 1.32 1.29 1.22 |
| B update p99 | 0.81 0.78 0.74 0.82     | 0.84 0.82 0.78 0.88     | 0.97 0.94 0.93 1.01    | 1.04 1.01 0.98 1.07 | 1.10 1.06 1.05 1.08 |
| D insert p99 | 0.86 0.85 0.88 0.88     | 0.88 0.92 0.90 0.90     | 1.01 1.05 1.02 1.02    | 1.03 1.06 1.03 1.08 | 1.06 1.09 1.09 1.07 |
| E scan p99   | 0.34 0.33 0.33 0.33     | 0.33 0.33 0.34 0.34     | 0.42 0.42 0.42 0.42    | 0.49 0.48 0.49 0.49 | 0.54 0.54 0.53 0.54 |
| E insert p99 | 0.06 0.06 0.06 0.05     | 0.06 0.06 0.06 0.05     | 0.11 0.11 0.10 0.10    | 0.16 0.16 0.15 0.15 | 0.20 0.19 0.18 0.18 |

B1 fails for every arm on C, A, B, D and F's read p99s. It also fails on
F's read-modify-write p99 for every arm on tries 4 to 6, and for main,
`s32` and `s48` on try 8. Every throughput passes B1.
B2 fails nowhere.

## Predictions

| #   | prediction                                                                              | held on the 4 scored dispatches |
| --- | --------------------------------------------------------------------------------------- | ------------------------------- |
| 1-4 | rule A for `s32` and `s48`                                                              | no, 0 of 4                      |
| 5a  | `s16` C read p99 0.8x to 1.25x main's                                                   | yes, 4 of 4 (1.05x to 1.07x)    |
| 5b  | `s16` E scan, E insert, B update, D insert p99 0.9x to 1.10x, each order                | yes, 4 of 4                     |
| 6   | E scan rises `s16` < `s32` < `s48`; C cut more in `s32` and `s48` than `s16`            | yes, 4 of 4                     |
| 7   | C pass block waits of 32 us or more: `s16` 0.8x to 1.6x main's; `s48` < `s32` < `s16`   | yes, 4 of 4                     |
| 8a  | E write-path wakes waiting 32 us or more: `s48` 1.5x main's or more; `s16` 0.7x to 1.4x | yes, 4 of 4                     |
| 8b  | E preemptions of 512 us or more: `s48` 1.5x main's or more; `s16` 0.7x to 1.4x          | yes, 4 of 4                     |
| 9   | RocksDB's E scan, E insert, B update, D insert p99 above main's                         | yes, 4 of 4                     |
| 10  | `s64` passes rule B                                                                     | no, 0 of 4                      |
| 10  | `s16` fails rule B, C read p99 more than 1.5x RocksDB's                                 | yes, 4 of 4                     |
| 11  | `s64` C read p99 0.3x or less and E scan p99 above 1.25x                                | yes, 4 of 4                     |

What I expected and what came out:

- **Rule A failing for every candidate on E's scan p99: held.** The
  interpolated E scan ratios (1.29x at 32 shards, 1.49x at 48) came out
  at 1.25x to 1.26x and 1.45x to 1.47x.
- **`s48` and `s64` passing rule B: wrong.** I expected their C read p99
  to land near RocksDB's and every other cell to sit between main and
  RocksDB. Instead:
  - their C read p99 stayed 2.4x to 4.7x RocksDB's;
  - A's and F's read p99s, which I had not looked at against RocksDB,
    sit at 2x or more for every arm, main included.

## The mechanism

The E pass's ratios against main's, per dispatch:

- Write-path wake-ups that waited 32 us or more for a CPU, per thousand
  calls into the write path:
  - `s48` 1.79x to 2.30x;
  - `s64` 1.74x to 2.60x;
  - `s16` 0.98x to 1.20x.
- Preemptions of 512 us or more:
  - `s48` 1.89x to 3.18x;
  - `s64` 2.25x to 3.51x;
  - `s16` 0.89x to 1.37x.
- C's long block-cache waits fall with the shard count (`s64` 0.28x to
  0.50x).

This repeats the reading from the shard run on a second CPU model. Once
the readers stop waiting on the block cache's lock, the time moves to
waiting for a CPU. It falls on woken writers and on long scans.

## The settle asymmetry: which way it cut

After the settle, both engines hold two non-empty levels, L1 and L2, in
every row of every dispatch.

- This engine: L1 4 files and 232 MB; L2 12 files and 815 MB, in 957 of
  its 960 rows. The other 3 have L1 3 files and 204 MB, and L2 13 files
  and 842 MB.
- RocksDB: L1 4 or 5 files, 206 to 248 MB; L2 8 to 10 files, 740 to
  781 MB.

The point reads search the same number of levels in both engines, so
the level count did not favour RocksDB. RocksDB's L2 has fewer, larger
files (8 to 10 against 12). With bloom filters on both sides, that is
unlikely to account for a 2x read tail, but this run does not measure
it.

## Limits

- All four scored dispatches ran on one CPU model, the Xeon 6975P-C, so
  the run has no merge decision under its own rule. The 8573C side of
  the dose is unmeasured. That includes prediction 5 on the model the
  std question needed.
- Rule B rests on one RocksDB configuration: no compression, 256 MiB
  block cache, 64 MiB memtables, static level targets (base 256 MiB,
  multiplier 10), statistics off.
- Rule B was added after the shard run's data was seen. It did not
  change the outcome: nothing passed it.
- The profile is one pass per arm and workload, with probes on. Its
  counts are context, not timed results.

## Next

Block-cache shards are not the lever for the roadmap's point-read gap.
They cut C's and B's tails, but every arm stays 2x or more from RocksDB
on A's and F's reads, and the C cut costs E, B and D. The next question
is the read path itself: what a point read does between the cache and
the table that RocksDB does not, measured on one arm against the matched
RocksDB arm. Then whether E's scan cost comes from the CPU handoff
measured here or from how scans hold blocks.
