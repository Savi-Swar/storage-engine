# The Dec 8 build against main on one runner (outcome, Dec 10)

> **Dec 16 note: RocksDB's build.** This run built RocksDB for rustc's default x86 target, so RocksDB computed its write-ahead log's CRC32C in software. The figures here are byte counts, which do not depend on how fast a checksum runs, though a faster RocksDB could be at a different point in its compactions when space is read. Any RocksDB run time here is from the slower build. Not rerun; see the [audit](../../../docs/rocksdb-build-audit.md).

## The run

- Offload run 48661006649. It was created at 22:18:48Z; the prediction
  (828bc43) was committed at 22:18:03Z.
- One GitHub runner: AMD EPYC 9V74, 4 vCPUs, Linux 7.0.
- **base:** 787ea63, the Dec 8 paired-3 head. **head:** 828bc43, which is main
  (792e0c4) plus the prediction. The two binaries differ (their sha256 sums
  are in the log).
- `scripts/amp_study.sh` with `BASE_BIN`, 10,000,000 operations, workloads
  A and F, 4 rounds, RocksDB with its statistics off once a round.
- Files under `runner/`:

| file                  | contents                                                                     |
| --------------------- | ---------------------------------------------------------------------------- |
| `run-48661006649.txt` | script and log                                                               |
| `head.jsonl`          | 40 rows: 32 of this engine and 8 of RocksDB                                  |
| `base.jsonl`          | 40 rows: 32 of this engine and the same 8 RocksDB rows, copied by the script |
| `order.txt`           | which build ran first in each pair                                           |
| `analyse.py`          | the split by order                                                           |
| `summary.json`        | its output                                                                   |

The engine's code is the same in the head as in the Dec 10 run (b6c0f44).
Since then only `src/bin/ycsb.rs` has changed: it gained
`--settle-after-run`, which is off by default.

## Head over base, by order

Ratios are medians of head over base for each order. "base first" means the
rounds in which the base ran first.

| configuration             | order (rounds)          | write amp | space amp | compaction writes | stalls, base / head                     |
| ------------------------- | ----------------------- | --------- | --------- | ----------------- | --------------------------------------- |
| A, 1 thread, min-overlap  | base first (3, 4)       | 0.994     | 0.961     | 0.986             | 359, 352 / 402, 418                     |
| A, 1 thread, min-overlap  | head first (1, 2)       | 0.987     | 1.043     | 0.966             | 619, 385 / 617, 478                     |
| A, 1 thread, round-robin  | base first (1)          | 0.954     | 1.140     | 0.890             | 1107 / 697                              |
| A, 1 thread, round-robin  | head first (2, 3, 4)    | 0.998     | 0.896     | 1.026             | 355, 431, 340 / 417, 369, 356           |
| A, 4 threads, min-overlap | head first (1, 2, 3, 4) | 0.989     | 0.940     | 0.991             | 530, 467, 481, 500 / 890, 409, 448, 471 |
| A, 4 threads, round-robin | base first (1, 2, 3)    | 0.988     | 0.981     | 0.976             | 721, 552, 519 / 679, 702, 567           |
| A, 4 threads, round-robin | head first (4)          | 1.044     | 1.046     | 1.091             | 547 / 508                               |
| F, 1 thread, min-overlap  | base first (3, 4)       | 1.024     | 0.892     | 1.055             | 233, 309 / 362, 352                     |
| F, 1 thread, min-overlap  | head first (1, 2)       | 1.002     | 0.979     | 1.005             | 426, 300 / 347, 339                     |
| F, 1 thread, round-robin  | base first (1)          | 0.996     | 1.060     | 0.990             | 353 / 405                               |
| F, 1 thread, round-robin  | head first (2, 3, 4)    | 1.014     | 0.929     | 1.049             | 354, 283, 334 / 441, 416, 387           |
| F, 4 threads, min-overlap | head first (1, 2, 3, 4) | 1.000     | 0.989     | 1.000             | 491, 408, 412, 445 / 382, 385, 424, 371 |
| F, 4 threads, round-robin | base first (1, 2, 3)    | 1.009     | 1.052     | 1.018             | 456, 421, 453 / 513, 350, 1023          |
| F, 4 threads, round-robin | head first (4)          | 0.955     | 1.054     | 0.913             | 504 / 415                               |

`amp_study.sh` alternates the order by the round and the configuration's
place in that round's rotation. Over 4 rounds this did not balance:

- Both min-overlap configurations with 4 threads ran the head first in every
  round.
- Four configurations have one order with a single round.

The prediction asked for both orders, so those cells are weaker than the
table makes them look.

## Against the prediction

| measure                                  | predicted               | measured                                  | verdict                                                               |
| ---------------------------------------- | ----------------------- | ----------------------------------------- | --------------------------------------------------------------------- |
| write amp, head over base                | 0.95x to 1.05x          | 0.954 to 1.044, all 14 cells              | held, but the 4-thread min-overlap configurations have one order only |
| space amp                                | 0.90x to 1.10x          | 0.892 to 1.140, 3 of 14 cells outside     | missed in 3 cells                                                     |
| compaction writes                        | 0.90x to 1.10x          | 0.890 to 1.091, 1 of 14 cells outside     | missed in 1 cell                                                      |
| write stalls                             | same order of magnitude | base 233 to 1,107, head 339 to 1,023      | held                                                                  |
| the runner resembles one of the two days | yes                     | Dec 8's: both builds stalled in every run | held                                                                  |

The 3 space cells outside the band:

| configuration            | order (rounds)        | space amp ratio | the other order                        |
| ------------------------ | --------------------- | --------------- | -------------------------------------- |
| A, 1 thread, round-robin | base first (1 round)  | 1.140           | 0.896, the opposite side, also outside |
| A, 1 thread, round-robin | head first (3 rounds) | 0.896           | 1.140, above                           |
| F, 1 thread, min-overlap | base first (2 rounds) | 0.892           | 0.979, inside                          |

**By the rule fixed before the run, the result is "not separated".** No
configuration is outside a band on the same side in both orders, which is
what would mean the code changed it. But not every cell is inside both
bands, so the rule's first row does not apply either. A code effect of up to
about 14% on space amplification at the end of the run phase is not ruled
out. This engine's space amplification is read without a settle, and it
varies that much between runs of one build: A with 1 thread and min-overlap
spans 1.63 to 2.29 in the head's own four runs.

## The same code on two runners

The rule above compares two builds on one runner. A second comparison was not
part of that rule, so it is reported as an observation. It is not paired,
and the runners differ in model: this one is an AMD EPYC 9V74, Dec 10's an
EPYC 7763, and Dec 8's model was not recorded. The head's engine code is the
code that ran on Dec 10. Here are its medians on the two runners, with write
amplification from the operating system's count in both:

| configuration             | write amp, this runner | write amp, Dec 10 runner | space amp, this runner | space amp, Dec 10 runner |
| ------------------------- | ---------------------- | ------------------------ | ---------------------- | ------------------------ |
| A, 1 thread, min-overlap  | 2.76                   | 3.13                     | 1.67                   | 1.32                     |
| A, 1 thread, round-robin  | 2.80                   | 3.39                     | 1.82                   | 1.37                     |
| A, 4 threads, min-overlap | 2.94                   | 3.16                     | 1.68                   | 1.32                     |
| A, 4 threads, round-robin | 3.10                   | 3.31                     | 1.65                   | 1.26                     |
| F, 1 thread, min-overlap  | 2.84                   | 3.15                     | 1.53                   | 1.33                     |
| F, 1 thread, round-robin  | 2.84                   | 3.39                     | 1.84                   | 1.37                     |
| F, 4 threads, min-overlap | 3.02                   | 3.15                     | 1.50                   | 1.31                     |
| F, 4 threads, round-robin | 3.05                   | 3.38                     | 1.66                   | 1.32                     |

- **Write amplification.** On this runner every configuration is lower,
  2.76 to 3.10 against 3.13 to 3.39.
- **Space amplification.** Every configuration is higher, 1.50 to 1.84
  against 1.26 to 1.37.
- **Stalls.** Every run here stalled writers, 339 to 1,023 times. On the
  Dec 10 runner none did, in 24 runs.

These are Dec 8's figures (paired-3 head: write 2.72 to 3.12, space 1.53 to
1.77, 117 to 1,649 stalls), produced by Dec 10's code. The Dec 8 build sits
within 5% of it on write amplification on the same runner. So a runner
change alone can produce a move of the size seen between Dec 8 and Dec 10:
on a runner where compaction falls behind the writers, compaction writes
less during the run phase and leaves more on disk at its end. Whether the
code also contributes on a stall-free runner like Dec 10's was not
measured, since the Dec 8 build has not run on one (see "Not measured").

RocksDB's write amplification was steady across all three runners:

| runner                                         | RocksDB write amp, A | RocksDB write amp, F |
| ---------------------------------------------- | -------------------- | -------------------- |
| this runner (4 runs, operating system's count) | 2.84 to 2.88         | 2.89                 |
| Dec 10                                         | 2.89                 | 2.89                 |
| Dec 8 (statistics on, its own count)           | 2.84                 | 2.85                 |

Its space amplification was not steady on A. Here it was 1.36, 1.58, 1.64
and 1.65 (median 1.61), against 1.33 to 1.34 (median 1.33, 6 runs) on Dec
10's runner, about 21% higher. On F it was steady, 1.32 to 1.34 here
against 1.33.

Against RocksDB on this runner (medians):

- **Write amplification** is inside the 20% target in every configuration:
  0.96x to 1.08x.
- **Space amplification** is inside on A (1.03x to 1.13x), against a
  RocksDB whose own A space amplification was higher here. On F it is
  outside in the two round-robin configurations: 1.39x with 1 thread and
  1.25x with 4. Min-overlap on F is 1.13x to 1.16x.

That is the run phase read without a settle on a stalling runner. On Dec
10's runner the same code was inside in all 8 configurations.

On the head, the operating system's write count was 1.002 to 1.039 times the
engine's own count.

## Not measured

- The Dec 8 build on a stall-free runner like Dec 10's. A code effect that
  shows only when compaction keeps up cannot appear on this runner.
- A settle after the run phase. Space amplification read after a settle
  does not depend on compactions in flight.

## Limits

- One runner and 4 rounds; the order split is unbalanced, as above.
- A and F at 1,000,000 records only.
- Throughput on a shared runner is not reported.
