# Round-robin against min-overlap file picking, the default's one compaction thread (prediction, Dec 10, before the run)

The engine's default picks the file a level-n compaction pushes down
round-robin by key (`CompactionPick::RoundRobin`, `src/db.rs`). In the
Dec 10 runs, the configurations with min-overlap picking (RocksDB's
default, `kMinOverlappingRatio`) wrote less: with 1 compaction thread,
1.09x RocksDB's write amplification against the default's 1.17x at
10,000,000 operations (`results/compaction/2026-12-10-linux-statsoff/`),
and 1.11x to 1.12x against 1.28x at 1,000,000 operations measured after a
settle (`results/compaction/2026-12-10-offtree/`). Those runs covered A and
F only and did not report throughput as a result.

This run asks whether min-overlap should be the default. Same binary (main
at this commit), one runner, 1 compaction thread, `--compaction-pick rr`
against `--compaction-pick min`, every run from a fresh load:

- Pass 1: YCSB A to F, 1,000,000 records of 1,000 B, 1,000,000
  operations, 8 threads, `--settle-after-run`; 6 rounds, round-robin first
  in rounds 1, 3, 5 and min-overlap first in rounds 2, 4, 6.
- Pass 2: A and F with 10,000,000 operations, 4 rounds, the same
  alternation.

Every ratio below is min-overlap over round-robin, medians, and is reported
for the rounds where round-robin ran first and those where min-overlap ran
first; a result counts only if it holds in both.

| measure | predicted |
| --- | --- |
| write amp (OS count, after the settle), 1M, A and F | 0.84x to 0.92x |
| the same, B, C, D, E (5% writes or none; mostly the load's bytes) | 0.90x to 1.02x |
| write amp at the end of the run, 10M, A and F | 0.88x to 0.97x |
| space amp after the settle, 1M, every workload | 0.95x to 1.10x |
| ops/s, every workload, both passes | 0.90x to 1.10x |
| read p99 (B, C, D; A and F's reads), 1M | 0.80x to 1.25x |

Decision rule, fixed before the run: make min-overlap the default if
write amplification is below 0.95x on A and F in both passes and both
orders, and no workload's ops/s or read p99 is worse by more than 10% in
both orders. Otherwise the default stays, and the result is reported as
it is.
