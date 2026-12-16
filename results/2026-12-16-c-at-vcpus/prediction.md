# YCSB C at threads = vCPUs against RocksDB (prediction, measurement only)

Written and pushed before any runner job of this run, on Dec 16, after
control's answer to the gate question in
`../2026-12-16-shard-e-measure/outcome.md`. Nothing here changes the
engine: main's code, 16 block-cache shards.

## The question

At 8 client threads on 4 vCPUs, on the Xeon 6975P-C, this engine's YCSB C
read p99 is 13.91x to 16.78x RocksDB's
(`../2026-12-16-rocksdb-reads-hwcrc-long/`). The shard measurement found
that E's cost from more shards appears only when client threads outnumber
vCPUs. It also found that shard-lock waits per operation are 34x to 73x
longer at 8 threads than at 4. Control's question: does C's tail gap
against RocksDB exist at threads = vCPUs at all?

## What runs

`job.sh`: both engines in every job, built and checked as in the long run
(hardware CRC32C for RocksDB, statistics off). YCSB C, 1,000,000 records of
1000 B, 40,000,000 operations per run phase, an empty L0 at the start of
each run phase. Two cells on the same runner:

- C4: 4 client threads (the runner's vCPUs; the job stops on any runner
  without exactly 4);
- C8: 8 client threads, as in the long run.

6 rounds. Odd rounds run RocksDB first and even rounds this engine.
Rounds 1, 2, 5 and 6 run C4 first; rounds 3 and 4 run C8 first.
`scripts/h2h_reads_table.py` gives, per cell and order:

- each engine's median ops/s and read p99;
- the median paired ratio, this engine / RocksDB;
- per-cell floors (the widest spread of one engine within one order).

A verdict needs both orders beyond the floor.

The CPU model is not chosen. First dispatch: 2 jobs. Then up to 3 more
until there is one Xeon 6975P-C job and one job on another model. Every
finished job is reported. A job with a failed run is reported, not scored.

## The rule for "the gap mostly vanishes" (fixed now)

On a runner, the read-p99 gap of a cell is its paired ratio minus 1, in
each order. **The gap mostly vanishes** on that runner if, in both orders,
C4's gap is under a quarter of C8's gap. It **remains** if C4's gap is a
quarter of C8's or more in either order. The rule is decided on runners
where C8's read-p99 verdict is "this engine's read p99 higher". A runner
without that verdict has no C8 gap to lose: it is reported, not used.

Control's next step follows from it, as control wrote it:

- **Vanishes on the Xeon 6975P-C:** the target is an oversubscription
  effect. The README says so plainly, with both thread counts. No
  candidate is built.
- **Remains:** step 2 is the lock-free hit path. Before anything is built,
  its own prediction moves the primary gate to threads = vCPUs: no
  regression beyond the per-cell floor on B, C, D and E on any model. It
  will give today's date and this run's measured reason. The 8-thread
  results are reported in full, any E cost included, as a stated
  trade-off.

## Predictions

| #  | prediction | on |
| -- | ---------- | -- |
| Q1 | C8 repeats the long run: read p99 "higher", above 8x in both orders; ops/s "RocksDB faster" | each Xeon 6975P-C job |
| Q2 | The gap mostly vanishes (the rule above) | each Xeon 6975P-C job |
| Q3 | C4's read p99 ratio is under 3x in both orders | each Xeon 6975P-C job |
| Q4 | On another model, C8's read p99 ratio is below the 6975P-C job's C8 ratio, and C4's is no higher than its own C8's | each other-model job |
| Q5 | Every run passes; RocksDB's C8 run phases may be under 30 s again (the long run had 6 of 72 at 28.9 to 29.9 s) | every job |

No prediction for C4's ops/s ratio. I have no measurement of either engine
at 4 threads on C, and it is reported as it comes.

Why I expect Q2 and Q3:

- On the Xeon 6975P-C, shard-lock waits were 1,286 ns per operation in
  E4, against 44,162 ns in E8 (16 shards).
- The 2026-12-11 off-CPU profile put C's readers' waiting at 8 threads on
  the caches' shard locks: on main mostly the table cache's, and with
  tables pinned the block cache's.
- At 4 threads a lock holder is rarely preempted, so I expect most of C's
  extra tail to go. RocksDB's own read p99 should change less.

## Limits known now

- **Two models at most, decided by GitHub.** A model may be missing and is
  reported as missing.
- **C only.** B, D and E at 4 threads against RocksDB are not run here.
  If step 2 happens, its prediction covers them.
