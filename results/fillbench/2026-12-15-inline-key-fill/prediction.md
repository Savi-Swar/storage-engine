# Prediction: the key inside the memtable node, in the fill (Dec 15)

Written and pushed before the change is applied to this branch and
before any job runs.

## Why

The write-path split (`../2026-12-15-write-path-split/`) found the
memtable inserts the largest part of a random write in the fill, 2.1 to
3.0 µs of 4.2 to 5.8, and 0.83 to 0.90 of what random keys add per
write against fillseq (read with the timers' cost checked in
fillrandom; read over every cell its plan picks nothing).

The change for that part is the one built on Dec 14
(`../2026-12-14-inline-key/`, commit 0f68800): one 64-byte aligned
allocation per node, the key's bytes at offset 8 before the twelve next
pointers, the value after them, each record still charged 128 bytes of
node so flushes stay where they were. It is applied here unchanged
(`src/memtable.rs` will be byte-identical to 0f68800's).

## What I have seen already

- The Dec 14 A/B of this exact change, against the same engine code:
  fill C / B 1.07 to 1.18 in every cell, run order and job (fillrandom
  1.089 to 1.157), on an EPYC 9V74 and two Xeon 6975P-C runners; 16
  flushes in every run; in membench alone, random inserts 0.81 to 1.00
  and in-order inserts 1.10 to 1.13. Its rule did not merge it: its
  noise floor came from membench's single-round processes (15 to 32%),
  while the fill's own spread was 4.5 to 10.3%.
- One membench smoke run of the change on the Mac (Dec 14).
- No run of the change with the write-path timers, on any machine.

## What runs

`job.sh` on free GitHub runners through `~/Projects/bin/offload`, three
jobs dispatched together, each building B (38e5fde, the engine with the
timers and without the change) and C (the change on top) on one runner:

- C's memtable tests and the timing tests. Miri is not run: it passed
  the memtable tests of this same code on three runners on Dec 14.
- The fill for this engine (4M records, 100 B values, 8 threads, seed
  1), 4 rounds: R fillrandom, Rt fillrandom with `--time-write-path`, S
  fillseq. B runs first in odd rounds, C in even rounds; each run's row
  is written as it finishes.

Ratios are C / B paired within a round, the median over each order's
rounds. The fill noise floor is the widest (max - min) / median of one
binary's writes/s in R or S and one order (the timed cell does not set
it).

## Predictions

Each holds or misses for each job and each order on its own.

1. R, writes/s: C / B is 1.04 to 1.20. (65%)
2. Rt, the memtable inserts per write: C / B is 0.70 to 0.95. (60%)
3. Rt, the WAL write per write: C / B is 0.90 to 1.10. (70%)
4. S, writes/s: C / B is 1.00 to 1.20. (60%)
5. B and C flush the same number of times in every cell. (90%)
6. The fill noise floor is under 8%. (60%)
7. C's tests pass, every run exits 0 and every fill verifies its 4M
   rows. (90%)

## What the result decides

The change merges only if, on every job and in both orders:

- prediction 7 holds;
- R's C / B is above 1.0 and its gain is larger than that job's fill
  noise floor;
- S's C / B is not below 1.0 by more than the noise floor.

Otherwise it does not merge: the outcome is committed and the engine
stays as it is. Whether the gain is in the memtable inserts
(prediction 2) is reported either way and does not decide the merge.

## What it cannot show

- Intel, unless a job lands on it.
- Memory use: the charge per record is held fixed on purpose.
