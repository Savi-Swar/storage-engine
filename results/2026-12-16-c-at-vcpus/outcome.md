# YCSB C at threads = vCPUs against RocksDB (outcome, measurement only)

**At 4 client threads, the runners' vCPU count, C's read-tail gap against
RocksDB is gone.** On the Xeon 6975P-C this engine's C read p99 was 1.01x
and 1.05x RocksDB's, no difference beyond the noise. At 8 threads on the
same runner it was 17.06x and 16.19x. The Xeon Platinum 8573C gave the
same picture: 1.02x and 1.02x at 4 threads, 15.59x and 16.40x at 8.

By the rule fixed in the prediction, **the gap mostly vanishes** on both
models, so control's first branch applies:

- the target is an oversubscription effect;
- the README says so, with both thread counts;
- no candidate is built.

Two runner jobs, 48 runs, all passed, at commit `2f222e3` (the
prediction's). Scored by `score.py` into `scored.json`.

## Results

Each pair is the median paired ratio, this engine / RocksDB, in each run
order (RocksDB first, then this engine first). Each verdict needs both
orders beyond the cell's floor.

| job         | CPU                 | cell | read p99     | read p99 verdict               | ops/s        | ops/s verdict                  |
| ----------- | ------------------- | ---- | ------------ | ------------------------------ | ------------ | ------------------------------ |
| 49840530263 | Xeon 6975P-C        | C4   | 1.01x, 1.05x | no difference beyond the noise | 0.93x, 0.89x | no difference beyond the noise |
| 49840530263 | Xeon 6975P-C        | C8   | 17.06x, 16.19x | this engine's higher         | 0.86x, 0.86x | RocksDB faster                 |
| 49840427726 | Xeon Platinum 8573C | C4   | 1.02x, 1.02x | no difference beyond the noise | 0.94x, 0.94x | RocksDB faster                 |
| 49840427726 | Xeon Platinum 8573C | C8   | 15.59x, 16.40x | this engine's higher         | 0.97x, 0.98x | no difference beyond the noise |

What moves is this engine's tail, not RocksDB's. Medians per engine,
both orders:

| CPU                 | this engine, C4 | this engine, C8 | RocksDB, C4 | RocksDB, C8 |
| ------------------- | --------------- | --------------- | ----------- | ----------- |
| Xeon 6975P-C        | 7.4 to 7.9 us   | 117.4 to 121.0 us | 7.3 to 7.4 us | 7.2 to 7.3 us |
| Xeon Platinum 8573C | 6.5 to 6.6 us   | 100.3 to 102.8 us | 6.2 to 6.4 us | 6.4 to 6.4 us |

RocksDB's read p99 is about the same at 4 and 8 threads. This engine's is
15 to 16 times higher at 8.

**Throughput.** Removing oversubscription does not close C's throughput
gap. At 4 threads this engine ran C at 0.89x to 0.94x RocksDB's ops/s:
RocksDB was faster beyond the noise on the 8573C, and within the noise on
the 6975P-C.

## Predictions

| #  | prediction | held |
| -- | ---------- | ---- |
| Q1 | C8 on the 6975P-C repeats the long run: read p99 higher, above 8x both orders; ops/s RocksDB faster | yes |
| Q2 | the gap mostly vanishes on the 6975P-C | yes: C4's gap 0.01 and 0.05, against C8's 16.06 and 15.19 |
| Q3 | C4 read p99 ratio under 3x on the 6975P-C | yes: 1.01x and 1.05x |
| Q4 | on another model, C8's ratio below the 6975P-C's, and C4's no higher than C8's | **no**: the 8573C's C8 ratio was 15.59x and 16.40x, against the 6975P-C's 17.06x and 16.19x, so not lower in the second order. Its C4 was lower than its C8 |
| Q5 | every run passes | yes, 48 of 48 |

What I expected and what came out:

- **Q4 was wrong.** I expected a smaller C tail on the 8573C, because B's
  read p99 there was only 1.32x to 1.40x RocksDB's in the long run. C at
  8 threads on the 8573C has the same 16x gap as the 6975P-C.
- **Run phases.** 3 of 48 run phases were just under 30 s (29.66 to
  29.97 s), one of them this engine's C8 run on the 8573C. The prediction
  expected some RocksDB C8 runs under 30 s; it did not expect one of this
  engine's.

## What this leaves

- **C's read tail at 8 threads on 4 vCPUs** is a property of more client
  threads than CPUs: it appears at 8 threads and is gone at 4, while
  RocksDB's tail is the same at both.
  - The Dec 11 profile put this engine's C readers' waiting on its cache
    shard locks.
  - The shard measurement found those lock waits 34x to 73x longer per
    operation at 8 threads than at 4 (on E).
  - That lock holders losing their CPU links the two is inference, not
    measured here.
  - This run does not show how RocksDB avoids it.
- **No candidate is built**, as control's rule says.
- **C's throughput at 4 threads** (0.89x to 0.94x) is a separate, smaller
  gap. It is not targeted here.

## Limits

- **C only.** B, D and E at 4 threads against RocksDB were not run.
- **Two runners, one per model:** the Xeon 6975P-C and the Xeon Platinum
  8573C. No AMD model ran.
- **Throughput floors are wide** (4.3% to 9.3%). The 6975P-C's C4
  throughput (0.89x and 0.93x) sits just inside its 7.6% floor in one
  order.
