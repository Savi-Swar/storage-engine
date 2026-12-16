# YCSB B and D at threads = vCPUs against RocksDB (outcome, measurement only)

**On the Xeon 6975P-C, the read-tail gap on B and D mostly goes at 4
client threads but does not close. RocksDB is faster there on both
workloads, where this engine was faster at 8 threads.** On two AMD EPYC
models neither workload had a read-tail gap at either thread count. This
engine was faster on D at both thread counts on the EPYC 9V74. B showed no
difference beyond the noise on the EPYC 9V45.

Four runner jobs, 96 runs, all passed, at commit `ebe3179` (the
prediction's). Scored by `score.py` into `scored.json`.

## Results

Each pair is the median paired ratio, this engine / RocksDB, in each run
order (RocksDB first, then this engine first). A verdict needs both orders
beyond the cell's floor.

| job         | CPU            | cell | read p99      | read p99 verdict               | ops/s        | ops/s verdict                  |
| ----------- | -------------- | ---- | ------------- | ------------------------------ | ------------ | ------------------------------ |
| 49898032217 | Xeon 6975P-C   | B4   | 1.34x, 1.34x  | this engine's higher           | 0.89x, 0.88x | RocksDB faster                 |
| 49898032217 | Xeon 6975P-C   | B8   | 8.11x, 7.40x  | this engine's higher           | 1.08x, 1.11x | this engine faster             |
| 49898126161 | Xeon 6975P-C   | D4   | 1.25x, 1.25x  | this engine's higher           | 0.93x, 0.90x | RocksDB faster                 |
| 49898126161 | Xeon 6975P-C   | D8   | 2.35x, 2.36x  | this engine's higher           | 1.12x, 1.14x | this engine faster             |
| 49904278745 | AMD EPYC 9V45  | B4   | 1.04x, 1.05x  | no difference beyond the noise | 1.10x, 1.01x | no difference beyond the noise |
| 49904278745 | AMD EPYC 9V45  | B8   | 1.18x, 1.12x  | no difference beyond the noise | 1.09x, 1.17x | no difference beyond the noise |
| 49904370061 | AMD EPYC 9V74  | D4   | 1.00x, 0.99x  | no difference beyond the noise | 1.13x, 1.13x | this engine faster             |
| 49904370061 | AMD EPYC 9V74  | D8   | 0.98x, 0.98x  | no difference beyond the noise | 1.28x, 1.35x | this engine faster             |

On the Xeon 6975P-C the rule fixed in the prediction finds that the gap
**mostly vanishes** on both workloads:

- B: the 4-thread gap is 0.34 and 0.34, against 7.11 and 6.40 at 8 threads.
- D: the 4-thread gap is 0.25 and 0.25, against 1.35 and 1.36.

The rule does not apply on the EPYCs, which had no 8-thread gap to lose.

What moves on the 6975P-C is mostly this engine's tail. Its read p99
medians:

| CPU          | workload | this engine, 4 threads | this engine, 8 threads | RocksDB, 4 threads | RocksDB, 8 threads |
| ------------ | -------- | ---------------------- | ---------------------- | ------------------ | ------------------ |
| Xeon 6975P-C | B        | 12.2 to 12.3 us        | 74.4 to 76.0 us        | 9.2 to 9.2 us      | 9.4 to 10.0 us     |
| Xeon 6975P-C | D        | 14.5 to 14.6 us        | 27.6 to 28.2 us        | 11.6 to 12.2 us    | 11.8 to 12.0 us    |

## Predictions

| #  | prediction | held |
| -- | ---------- | ---- |
| R1 | B8 on the 6975P-C: read p99 higher, above 4x in both orders | yes: 8.11x and 7.40x |
| R2 | B's gap mostly vanishes | yes on the 6975P-C; the rule does not apply on the EPYC 9V45 |
| R3 | B4's read p99 ratio under 1.5x in both orders | yes on both: 1.34x on the 6975P-C, 1.04x and 1.05x on the EPYC 9V45 |
| R4 | B4's ops/s verdict is not "RocksDB faster" | **no** on the 6975P-C (0.89x and 0.88x); yes on the EPYC 9V45 |
| R5 | D4's read p99 verdict is "no difference beyond the noise" | **no** on the 6975P-C (1.25x, beyond its 6.2% floor); yes on the EPYC 9V74 |
| R6 | D4's ops/s verdict is not "RocksDB faster" | **no** on the 6975P-C (0.93x and 0.90x); yes on the EPYC 9V74 (1.13x) |
| R7 | Every run passes | yes, 96 of 96 |

What I expected and what came out:

- **R4 and R6 were wrong on the Xeon 6975P-C.** At 8 threads this engine
  was faster than RocksDB on B and D there. For B the long run showed
  the same (1.13x); it ran no D job on this CPU. At 4 threads RocksDB was
  faster on both. So on this CPU the 8-thread
  throughput wins on B and D come with more client threads than vCPUs.
  The same is true of C's 8-thread tail.
- **R5 was wrong on the Xeon 6975P-C.** D's tail at 4 threads is 1.25x
  RocksDB's, smaller than at 8 threads but beyond the noise. B's (1.34x)
  is also beyond its floor. I predicted only that it would be under 1.5x,
  so R3 held.
- **On the EPYCs nothing changed between thread counts** beyond the
  noise, except that D's throughput lead was smaller at 4 threads (1.13x
  against 1.28x to 1.35x).
- **Run phases:** 3 of 96 were under 30 s (27.72 to 29.02 s), all B4 runs
  on the EPYC 9V45, two of them this engine's and one RocksDB's. The
  prediction did not mention any.

## What this leaves

- **Read tails at 4 threads.** C's gap was gone at 4 threads, no difference
  beyond the noise (`../2026-12-16-c-at-vcpus/`). B's and D's close mostly, not
  completely, on the Xeon 6975P-C. A smaller gap of 1.25x to 1.34x
  remains there on the workloads with writes. Its cause is not measured
  here.
- **Throughput at threads = vCPUs.** On the Xeon 6975P-C at 4 threads,
  RocksDB is faster beyond the noise on B (0.89x and 0.88x) and D (0.93x
  and 0.90x). C's job on the same CPU (`../2026-12-16-c-at-vcpus/`) gave
  0.93x and 0.89x, no difference beyond its 7.6% floor. On the EPYC 9V74 this engine is faster on D at both thread counts. This
  is the comparison control's step 2 would gate on, and it is a gap to
  RocksDB on the 6975P-C.
- **No candidate is built here.** This run is measurement only.

## Limits

- **One job per workload per model.** The models were GitHub's choice: B
  ran on the Xeon 6975P-C and the AMD EPYC 9V45, D on the Xeon 6975P-C
  and the AMD EPYC 9V74.
- **Wide floors on the EPYC 9V45** (14.4% to 23.7% on ops/s, 19.4% to
  36.8% on read p99). That job's verdicts of no difference cannot exclude
  a smaller real difference.
- **E is not run.**
