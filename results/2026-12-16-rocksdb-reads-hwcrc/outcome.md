# Outcome: read-heavy YCSB against RocksDB with its hardware CRC32C (Dec 16)

`prediction.md` and `job.sh` were pushed at f26c94f; GitHub records the
branch's creation at 11:57:34Z. The three jobs were created at 11:57:39Z,
11:57:52Z and 11:58:04Z. Every row is at f26c94f.

- **Exit codes:** each job exited 0, and all 36 runs per job exited 0.
- **Hardware CRC32C:** RocksDB's LOG on each job says
  `Fast CRC32 supported: Supported on x86` (`runner/*/rocksdb/log-lines.txt`).
- **CPU:** all three jobs ran on an Intel Xeon 6975P-C, the CPU model of
  the Dec 11 run.
- **Scores:** `scored.json`, from `score.py`. Each job's `summary.json`
  regenerates from its rows with `scripts/h2h_reads_table.py`.

## In short

This engine is faster than RocksDB on YCSB B and D, and slower on
read-only YCSB C. Its read p99 is several times RocksDB's in every cell.

| Cell | Ops/s, this engine / RocksDB | Throughput verdict | Read p99, this engine / RocksDB |
| --- | --- | --- | --- |
| B (95% reads) | 1.18x to 1.25x | this engine faster, on all 3 jobs | 3.60x to 4.93x |
| C (read only) | 0.85x to 0.90x | **RocksDB faster, on all 3 jobs** | 13.04x to 14.90x |
| D (95% reads, latest) | 1.22x to 1.25x | this engine faster, on all 3 jobs | 2.42x to 2.74x |

Each range is of medians per order, over 3 jobs and both orders. The read
p99 verdict is "this engine's read p99 higher" in every cell on every job.

The verdicts are the same as Dec 11's with RocksDB's software CRC32C:

| Cell | Dec 11 | Now |
| --- | --- | --- |
| B | 1.22x | 1.18x to 1.25x |
| C | 0.91x over all rounds | 0.85x to 0.90x |
| D | 1.19x | 1.22x to 1.25x |

So on this CPU model, a RocksDB built with hardware CRC32C did not change
any verdict. This is not a measure of the build alone: the seed, the empty
L0 at each run phase and this engine's code also changed since Dec 11.

These run phases lasted 0.78 to 1.24 s, too short to trust a p99 or a 10 to
15% ratio. The rerun with 40,000,000 operations per run phase
(`../2026-12-16-rocksdb-reads-hwcrc-long/`) replaces these figures in the
README.

## Per job and order

The order column says which engine ran first in the round. Floors are the
cell's own, per the protocol note in
`../fillbench/2026-12-16-sync-skip/outcome.md`.

| Job         | Cell | Order         | Ops/s ratio | Read p99 ratio | Rate floor | Read p99 floor |
| ----------- | ---- | ------------- | ----------- | -------------- | ---------- | -------------- |
| 49791077835 | B    | RocksDB first | 1.222       | 4.355          | 5.3%       | 20.5%          |
| 49791077835 | B    | this first    | 1.183       | 4.179          |            |                |
| 49791077835 | C    | RocksDB first | 0.894       | 14.191         | 7.4%       | 12.9%          |
| 49791077835 | C    | this first    | 0.858       | 13.558         |            |                |
| 49791077835 | D    | RocksDB first | 1.216       | 2.595          | 4.0%       | 13.3%          |
| 49791077835 | D    | this first    | 1.252       | 2.577          |            |                |
| 49791112677 | B    | RocksDB first | 1.249       | 4.237          | 6.0%       | 30.5%          |
| 49791112677 | B    | this first    | 1.210       | 4.935          |            |                |
| 49791112677 | C    | RocksDB first | 0.884       | 13.524         | 8.9%       | 16.7%          |
| 49791112677 | C    | this first    | 0.861       | 13.036         |            |                |
| 49791112677 | D    | RocksDB first | 1.221       | 2.737          | 8.4%       | 22.4%          |
| 49791112677 | D    | this first    | 1.224       | 2.662          |            |                |
| 49791147300 | B    | RocksDB first | 1.232       | 3.599          | 12.9%      | 34.5%          |
| 49791147300 | B    | this first    | 1.202       | 3.869          |            |                |
| 49791147300 | C    | RocksDB first | 0.851       | 14.902         | 4.7%       | 9.1%           |
| 49791147300 | C    | this first    | 0.895       | 14.030         |            |                |
| 49791147300 | D    | RocksDB first | 1.222       | 2.436          | 4.9%       | 15.2%          |
| 49791147300 | D    | this first    | 1.233       | 2.423          |            |                |

Medians over all 18 runs of each engine in each cell:

| Cell | Ops/s, this engine | Ops/s, RocksDB | Read p99, this engine (µs) | Read p99, RocksDB (µs) |
| ---- | ------------------ | -------------- | -------------------------- | ---------------------- |
| B    | 1,051,787          | 870,527        | 36.1                       | 8.87                   |
| C    | 1,082,962          | 1,245,648      | 124.9                      | 8.76                   |
| D    | 1,151,847          | 931,500        | 23.3                       | 9.08                   |

## Against the prediction

| #   | Predicted                                          | Measured                                   | Held |
| --- | -------------------------------------------------- | ------------------------------------------ | ---- |
| P1  | B ops/s 1.05 to 1.40                               | 1.183 to 1.249                             | yes  |
| P2  | C ops/s 0.70 to 1.00, below 1 in both orders       | 0.851 to 0.895                             | yes  |
| P3  | D ops/s 1.00 to 1.35                               | 1.216 to 1.252                             | yes  |
| P4  | read p99 B 3 to 7, C 6 to 15, D 4 to 10            | B 3.60 to 4.93, C 13.04 to 14.90, D 2.42 to 2.74 | B and C yes; **D no**, below the range |
| P5  | read p99 higher in every cell on every job         | yes, 9 of 9                                | yes  |
| P6  | C: RocksDB faster on at least one job, this engine on none | RocksDB faster on all 3            | yes  |
| P7  | rate floor under 15% in each cell and job          | 4.0% to 12.9%                              | yes  |
| P8  | RocksDB reports hardware CRC32C on every job        | 3 of 3                                     | yes  |

D's read p99 ratio was predicted from Dec 11's 6.8x. This engine's D read
p99 is now 23.3 µs against Dec 11's 67.6 µs, while RocksDB's moved from
9.87 to 9.08 µs. Why is not measured here. Dec 11 differs from this run in
four ways (prediction.md): the seed, an empty L0 at the start of each run
phase, the engine's code, and RocksDB's build. Any of the first three
could move this engine's D tail.

## Against Dec 11, for context

These figures are not a measure of RocksDB's build alone, for the same
four reasons. Median ops/s now over Dec 11's:

| Cell | RocksDB | This engine |
| --- | --- | --- |
| B | 1.121 | 1.112 |
| C | 1.104 | 1.052 |
| D | 1.094 | 1.135 |

## Limits

- Run phases of 0.78 to 1.24 s (above). This is the largest limit.
- One CPU model: all three jobs drew a Xeon 6975P-C. The fill run found
  that 1000 B results depend on the CPU, so these may too. The Dec 11
  profile found this engine's read tail on this model and not on an AMD
  EPYC 9V74.
- Runners have 4 vCPUs and the client uses 8 threads.
- 3 rounds per order per job.
- `rocksdb/compile.txt` has no compile line for RocksDB's `util/crc32c.cc`:
  the job's grep found no `librocksdb-sys` build output on any job (the
  hardware-CRC write run's files show the same miss). The check that
  RocksDB uses hardware CRC32C is its own LOG line, present on all three.
- One data size: 1,000,000 records of 1000 B, with a 256 MiB block cache
  for both engines.
- Read p99 floors reach 34.5%. Every median p99 ratio is above 2.4, far
  outside them (two single rounds of D on job 49791077835 were 2.35).
