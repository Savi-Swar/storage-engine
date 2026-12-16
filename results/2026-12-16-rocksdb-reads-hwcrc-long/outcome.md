# Outcome: the read rerun with 30-second run phases (Dec 16)

## Provenance

- **Prediction first:** the addendum (`prediction.md`) and `job.sh` were
  pushed at 7242267; GitHub records the push at 12:40:50Z. The six jobs
  were created from 12:40:56Z to 12:41:59Z, one cell each.
- **Runs:** every row is at 7242267. Each job exited 0, and all 12 runs per
  job exited 0.
- **Hardware CRC32C:** RocksDB's LOG says
  `Fast CRC32 supported: Supported on x86` on every job.
- **Scores:** `scored.json`, from `score.py`. Each job's `summary.json`
  regenerates from its rows with `scripts/h2h_reads_table.py`.

This run replaces the short run (`../2026-12-16-rocksdb-reads-hwcrc/`,
1,000,000 operations per run phase, 0.78 to 1.24 s) in the README.

## In short

The jobs drew four CPU models. Throughput tells one story everywhere:
this engine is faster on B and D and slower on read-only C. The read tail
depends on the CPU. It is many times RocksDB's on the Xeon 6975P-C, 1.32x
to 1.40x RocksDB's on B on the Xeon Platinum 8573C (still higher beyond
the noise), and no different from RocksDB's beyond the noise on D on both
EPYCs.

| Cell | CPU                       | Ops/s, this engine / RocksDB | Verdict          | Read p99, this engine / RocksDB | p99 verdict                    |
| ---- | ------------------------- | ---------------------------- | ---------------- | ------------------------------- | ------------------------------ |
| B    | Intel Xeon 6975P-C        | 1.131, 1.135                 | this engine faster | 8.014, 8.123                  | this engine's higher           |
| B    | Intel Xeon Platinum 8573C | 1.152, 1.163                 | this engine faster | 1.403, 1.324                  | this engine's higher           |
| C    | Intel Xeon 6975P-C        | 0.872, 0.870                 | **RocksDB faster** | 16.652, 16.777                | this engine's higher           |
| C    | Intel Xeon 6975P-C        | 0.874, 0.875                 | **RocksDB faster** | 13.907, 16.165                | this engine's higher           |
| D    | AMD EPYC 9V74             | 1.274, 1.251                 | this engine faster | 1.009, 1.013                  | no difference beyond the noise |
| D    | AMD EPYC 9V45             | 1.128, 1.096                 | this engine faster | 1.037, 1.105                  | no difference beyond the noise |

Each pair is the median per order: this engine first, then RocksDB first.

Against the short run (all on the Xeon 6975P-C), the medians moved as
follows:

| Cell | Short run    | This run      | Moved by |
| ---- | ------------ | ------------- | -------- |
| B    | 1.216        | 1.131 to 1.163 | under 0.09 |
| C    | 0.872        | 0.870 to 0.875 | under 0.01 |
| D    | 1.223        | 1.096 to 1.274 | under 0.13 |

C's loss holds at 30-second phases.

**One verdict differs from the short run's: D's read p99.** The short run
had this engine's D read p99 higher, 2.42x to 2.74x RocksDB's, on all
three of its jobs, all on the Xeon 6975P-C. This run's two D jobs drew
AMD EPYCs and found no difference beyond the noise. The README gives this
run's verdict and says it differs. The two runs drew different CPU
models, so this does not show that longer phases changed D's tail.

## Runs and medians

Medians of each engine's 6 runs per job:

| Job         | Cell | CPU                       | Ops/s, this engine | Ops/s, RocksDB | Read p99, this engine (µs) | Read p99, RocksDB (µs) | Rate floor | Read p99 floor | Run phase (s)  |
| ----------- | ---- | ------------------------- | ------------------ | -------------- | -------------------------- | ---------------------- | ---------- | -------------- | -------------- |
| 49798925338 | B    | Xeon 6975P-C              | 987,571            | 870,523        | 78.81                      | 9.95                   | 6.7%       | 18.3%          | 39.7 to 47.2   |
| 49798962348 | B    | Xeon Platinum 8573C       | 842,926            | 725,815        | 16.95                      | 12.49                  | 3.8%       | 4.2%           | 47.0 to 57.3   |
| 49799001889 | C    | Xeon 6975P-C              | 1,195,460          | 1,376,851      | 111.78                     | 6.51                   | 4.8%       | 11.5%          | 28.9 to 34.9   |
| 49799040358 | C    | Xeon 6975P-C              | 1,131,370          | 1,302,081      | 115.33                     | 7.73                   | 8.9%       | 21.0%          | 29.9 to 36.1   |
| 49799077404 | D    | AMD EPYC 9V74             | 937,832            | 732,937        | 14.12                      | 14.08                  | 8.5%       | 14.1%          | 41.7 to 56.9   |
| 49799114564 | D    | AMD EPYC 9V45             | 1,141,855          | 1,021,772      | 11.60                      | 10.65                  | 7.3%       | 10.9%          | 34.6 to 40.3   |

## Against the addendum

| #   | Predicted                                             | Measured                                                                  | Held |
| --- | ----------------------------------------------------- | ------------------------------------------------------------------------- | ---- |
| L1  | B ops/s 0.95 to 1.35                                  | 1.131 to 1.163                                                            | yes  |
| L2  | C ops/s 0.75 to 1.00, RocksDB faster on both C jobs   | 0.870 to 0.875, RocksDB faster on both                                    | yes  |
| L3  | D ops/s 0.95 to 1.35                                  | 1.096 to 1.274                                                            | yes  |
| L4  | read p99 B 2 to 8, C 6 to 20, D 1.5 to 8, all higher  | C 13.907 to 16.777, as predicted. B 8.014 and 8.123 on the Xeon 6975P-C (above 8) and 1.324 to 1.403 on the Xeon Platinum 8573C (below 2). D 1.009 to 1.105, no difference beyond the noise on both EPYCs | **no**, for B and D |
| L5  | each cell within 0.15 of the short run's median       | within 0.13                                                               | yes  |
| L6  | run phase at least 30 s in every run                  | 28.9 to 57.3 s; 6 of 72 runs under 30 s, all RocksDB on C (its fastest C run was 1,385,388 ops/s here, against 1,287,557 in the short run) | **no** |
| L7  | rate floor under 15%                                  | 3.8% to 8.9%                                                              | yes  |
| L8  | hardware CRC32C on every job                          | 6 of 6                                                                    | yes  |

L4's miss is the CPU dependence that the short run, all on one CPU model,
could not show. The Dec 11 profile (`../2026-12-11-c-offcpu/outcome.md`)
found this engine's C tail on the Xeon 6975P-C and not on an AMD EPYC
9V74. D here shows no read p99 difference on that EPYC and on a 9V45.

## Limits

- **Each cell met at most two CPU models,** and no cell met the same
  model twice except C (both jobs on the Xeon 6975P-C). The table above
  is read per CPU. Nothing here says how C does on the other models.
- **Six of RocksDB's C runs had phases of 28.9 to 29.9 s,** under the
  addendum's 30 s.
- **3 rounds per order per job, and 1 job per cell and CPU,** except C.
- **One data size:** 1,000,000 records of 1000 B, with a 256 MiB block
  cache for both engines. B and D wrote about 2 GB during their run phases,
  so flushes and compactions ran inside the timed window.
- **Runners have 4 vCPUs** and the client uses 8 threads.
- **`rocksdb/compile.txt` has no compile line for `util/crc32c.cc`,** as
  in the short run (no `librocksdb-sys` build output was found). The LOG
  line is the check.
