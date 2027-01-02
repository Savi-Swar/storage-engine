# storage-engine

An LSM storage engine built from scratch in Rust, measured against RocksDB
on the same machine with the same harness, and grown into a replicated
(Raft), sharded, transactional key-value store.

This engine writes at least 2.2x as fast as RocksDB in key order
(`fillseq`) and at least 1.7x as fast in random order (`fillrandom`), on
100 B records with 8 client threads (Dec 30): the lowest single pair of
runs in 6 jobs on 5 CPU models and both run orders, rounded down. On YCSB
A to F at 4 client threads with 1000 B values, it runs at 0.83x to 1.46x
RocksDB's ops/s by job and run-order median, over 24 jobs on 5 CPU models
(Dec 30 to Jan 1), and 0.67x in the lowest single pair. Both ends of that
range are A: the lowest on an AMD EPYC 9V45, the highest on an EPYC 7763.
Beyond the noise, this engine was faster in 8 of the 24 (6 on Dec 30, 18 on
Dec 31 to Jan 1) and RocksDB in 2.

These runs are on Linux runners with 4 vCPUs,
the WAL on and no fsync for both engines, and data sets that fit in memory
(at most 4.2 GB of files in the database directory at the end of a run, on
runners with 16 GB of memory). That leaves out tables this engine had deleted
but still held open (see [Limits](#limits)).

With 5 times more data than memory (Jan 2), this engine loads 100 B records in
random order at 1.98x to 3.47x the rate of a RocksDB tuned by its own guides,
faster beyond the noise on all 5 CPU models drawn (floors 3.1% to 11.3%), but
with the wait for compaction counted too the lead is 1.03x to 2.33x, and
inside the noise on 2 of the 5 (floors 20.2% and 32.2%). This engine ran with
its stall limits lifted, which is not its default, and took 78 to 215 s to
settle after loads of 113 to 173 s. RocksDB ran as `t3`, universal compaction
with its default stall limits. Each was the fastest of its engine's four setups
in a dry run, picked by one rule ([every job](#a-random-fill-larger-than-memory-against-a-tuned-rocksdb)).
Until that compaction is done, its reads were slower than RocksDB's in one unscored
run each on an EPYC 9V45: half the ops/s, with p99 at 8.6 ms against 3.4 ms.

The losses: at 1000 B the fills are level with RocksDB or behind it on both
Intel Xeon models drawn (Dec 31), with no difference beyond the noise: 0.81x to
1.28x on the 6975P-C (floors 22.0% and 28.2%) and 0.94x to 1.06x on the
Platinum 8573C (floor 13.1%). On a Xeon 6975P-C, RocksDB was faster beyond the
noise on YCSB B and C at 4 threads (this engine at 0.86x to 0.95x its ops/s,
Dec 31 to Jan 1). This engine's write amplification on the 100 B
fills is 1.09x to 1.54x RocksDB's, and in the five 100 B jobs larger than
memory it wrote 1.12x to 1.92x RocksDB's bytes to the device. Its read p99 was 1.22x to 1.35x RocksDB's
at 4 threads on B, D and F and, at 8 threads, 1.22x to 16.03x on B, C, D and F
(all beyond the noise, Dec 30 to Jan 1). On the M4 laptop it was slower on
YCSB A to D (0.64x to 0.86x, Dec 10) and on the fills (0.58x to 0.69x,
Dec 7, with RocksDB's statistics on; the laptop has not been rerun); the
table below gives each run with its date.

## Headline results

| Result | Number | Source |
|---|---|---|
| Write throughput against RocksDB (`fillseq`, `fillrandom`) | on Linux runners (Dec 30), this engine writes 100 B records at 2.28x to 2.48x RocksDB's rate with fillseq and 1.74x to 1.84x with fillrandom on an Intel Xeon Platinum 8573C, the model with the smallest fillrandom ratio, faster beyond the noise in both cells on every CPU model drawn, with 1.09x to 1.54x RocksDB's write amplification (main c199890's code, both engines built for x86-64-v3 with PCLMULQDQ so that RocksDB uses its hardware CRC32C, WAL on and no fsync for both, no compression, RocksDB's statistics off, 6 jobs on 5 CPU models, both run orders, medians of 2 rounds per order). The two runs drew different CPU mixes, so the like-for-like comparison is the same model: on the Xeon 6975P-C, fillrandom rose from Dec 16's 1.30x to 1.93x to 1.97x and fillseq from 2.10x to 2.19x to 2.21x to 2.29x, with RocksDB's own rate within the noise of Dec 16's; on an AMD EPYC 7763 (2 jobs), where RocksDB wrote 100 B fillseq at no more than 31% of its Xeon 6975P-C rate, the ratios are 5.92x to 5.97x and 4.58x to 4.94x, against Dec 16's 5.18x to 5.31x and 3.37x to 3.46x ([outcome](results/fillbench/2026-12-30-rocksdb-h2h-main/outcome.md)). The rest of this row is Dec 16's, on main c7fab2f (6 jobs on 4 CPU models): that run's YCSB A and B run phases lasted a few seconds at most, too short to trust a read p99 or an ops ratio, so they are not used here. With reads mixed in, on 6 more runners (Dec 16 at commit 7242267, same build, 40M operations per run phase, 28 to 58 s, 6 rounds each, both orders, one workload per runner), this engine ran YCSB B at 1.13x to 1.16x RocksDB's ops/s (Xeon 6975P-C, Xeon Platinum 8573C) and D at 1.09x to 1.27x (AMD EPYC 9V74, 9V45), but lost read-only YCSB C at 0.87x on both its Xeon 6975P-C runners, RocksDB faster beyond the noise on both. Its read p99 depends on the CPU: on the Xeon 6975P-C 8.02x to 8.13x RocksDB's on B and 13.91x to 16.78x on C, on the Xeon Platinum 8573C 1.33x to 1.41x on B, and on both EPYCs no different from RocksDB's beyond the noise on D, a different verdict from the earlier Dec 16 run, whose run phases lasted 0.77 to 1.25 s, where D ran on the Xeon 6975P-C with this engine's read p99 2.43x to 2.74x RocksDB's ([reads](results/2026-12-16-rocksdb-reads-hwcrc-long/outcome.md)). At 4 client threads, the runners' vCPU count (Dec 16 at commit 2f222e3), the C read-tail gap is gone: on a Xeon 6975P-C and a Xeon Platinum 8573C, this engine's C read p99 was 1.02x to 1.06x RocksDB's, no difference beyond the noise, against 15.60x to 17.07x at 8 threads on the same runners, so on those two runners C's tail appeared at 8 threads and not at 4 (no other thread count was run); its C ops/s at 4 threads was 0.89x to 0.93x RocksDB's ([C at 4 threads](results/2026-12-16-c-at-vcpus/outcome.md)). On B and D at 4 threads (Dec 16 at commit ebe3179), the Xeon 6975P-C's read-tail gap mostly goes but does not close: this engine's read p99 was 1.34x RocksDB's on B against 7.41x to 8.12x at 8 threads, and 1.25x on D against 2.35x to 2.37x, both still higher beyond the noise; and there RocksDB was faster at 4 threads on both, B at 0.88x and D at 0.90x to 0.93x, where this engine was faster at 8 (1.08x to 1.11x and 1.12x to 1.13x). On an AMD EPYC 9V45, B showed no difference beyond the noise at either thread count, and on an AMD EPYC 9V74 this engine was faster on D at both, 1.12x to 1.13x at 4 threads and 1.27x to 1.35x at 8, with no read p99 difference ([B and D at 4 threads](results/2026-12-16-bd-at-vcpus/outcome.md)). On A, E and F at 4 threads (Dec 17 at commit e1b2f9a, 7 more runners, run phases of 41 to 82 s at 4 threads), RocksDB's ops/s was within 1.5x of this engine's in every job: this engine ran A at 0.95x to 0.99x RocksDB's on the Xeon 6975P-C and 1.23x on an AMD EPYC 7763, E at 1.10x to 1.12x on the Xeon 6975P-C and 1.25x to 1.27x on a Xeon Platinum 8370C, and F at 0.94x on the Xeon 6975P-C and 1.04x to 1.07x on an AMD EPYC 9V74. This engine's A read p99 was 1.19x to 1.21x RocksDB's on the Xeon 6975P-C, higher beyond the noise, and 1.38x to 1.96x on the EPYC 7763, no difference beyond that cell's 485% floor ([A, E and F at 4 threads](results/2026-12-17-aef-at-vcpus/outcome.md)). The Dec 30 rerun of these YCSB runs at threads = vCPUs, with a lower lowest ratio, is in the YCSB row below. At 1000 B the result depends on the CPU (Dec 31, on main 306ff06, 6 jobs on 4 CPU models): fillrandom at 0.81x to 0.94x and fillseq at 1.03x to 1.28x on the Xeon 6975P-C, no difference beyond the noise (floors 22.0% and 28.2%); fillrandom at 0.94x to 0.96x and fillseq at 1.05x to 1.06x on a Xeon Platinum 8573C, no difference beyond the noise (floor 13.1%); fillrandom at 1.13x to 1.23x and fillseq at 1.60x to 1.69x on the AMD EPYC 9V74, this engine faster beyond the noise (floors 10.5% and 9.4%); fillrandom at 2.82x to 2.93x and fillseq at 3.88x to 4.19x on an AMD EPYC 7763, this engine faster beyond the noise (floor 13.4%). Dec 16's figures, 1.40x to 1.86x on a Xeon Platinum 8370C, stand for that model, which was not drawn again ([outcome](results/fillbench/2026-12-30-rocksdb-h2h-1000b/outcome.md)). Runners have 4 vCPUs; the laptop has not been rerun. An earlier Dec 16 run built RocksDB with software CRC32C and is not used ([outcome](results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/outcome.md)). Before, Dec 7, on the laptop: a loss: this engine (before PR 57's trivial-move change) writes at 0.58x to 0.69x RocksDB's rate, with 1.06x to 1.66x its write amplification (3 runs per engine in each cell; the summary script calls RocksDB faster in all 4 cells, with no overlap between the engines' throughput ranges); PR 57 then cut fillseq write amplification to 2.50 and 2.29 in a partial slot (19 of 24 steps), but throughput did not improve (0.68x and 0.61x RocksDB's on fillseq). RocksDB ran with its statistics on, so the loss may be larger ([note](#rocksdb-ran-with-statistics-on)). After, Dec 15: an inline-key memtable node made this engine's own fillrandom 1.10x to 1.15x and fillseq 1.09x to 1.15x as fast as the build before it, on 3 Linux runners in both run orders; RocksDB was not part of those runs; the Dec 16 runner figures above include that change and the spin handoff | [`results/fillbench/2026-12-30-rocksdb-h2h-main/`](results/fillbench/2026-12-30-rocksdb-h2h-main/), [`results/fillbench/2026-12-30-rocksdb-h2h-1000b/`](results/fillbench/2026-12-30-rocksdb-h2h-1000b/), [`results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/`](results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/), [Write throughput](#write-throughput-against-rocksdb-dec-7-a-loss), [`results/fillbench/2026-12-07T1300Z/`](results/fillbench/2026-12-07T1300Z/) |
| Random fill larger than memory, against a tuned RocksDB | on Linux runners with 4 vCPUs (Jan 2, at commit 1c2d504), 72,000,000 records of 100 B in random order, 8 client threads, each process limited to 1.5 GiB with its page cache: this engine loads at 1.98x to 3.47x the rate of the fastest of four RocksDB setups tuned by its own guides, faster beyond the noise in all 5 jobs (floors 3.1% to 11.3%), each on another CPU model, but with the wait for compaction counted too it is 1.03x to 2.33x, inside the noise in 2 of the 5 (floors 20.2% and 32.2%). This engine ran with its stall limits lifted, not its default; RocksDB with universal compaction and its default stall limits. While compaction was still owed after the load, this engine served about half of RocksDB's reads (one unscored run each on an EPYC 9V45: p99 8.6 ms against 3.4 ms) | [every job](#a-random-fill-larger-than-memory-against-a-tuned-rocksdb), [outcome](results/2027-01-01-ltm-tuned-h2h/prediction.md#outcome) |
| YCSB A to F against RocksDB, same machine and harness | three jobs per workload on Linux runners at threads = vCPUs (Dec 31 to Jan 1, on main 306ff06, 18 jobs, both run orders), this engine's ops/s over RocksDB's: A 0.85x to 1.46x (AMD EPYC 9V45 twice, AMD EPYC 7763; the models differ beyond the noise, margin 26.1%); C 0.86x to 1.35x (Xeon 6975P-C, Xeon Platinum 8573C, AMD EPYC 7763; the jobs differ beyond the noise, margin 8.4%); F 0.87x to 1.08x (AMD EPYC 9V45, AMD EPYC 9V74, Xeon 6975P-C; no difference between models beyond the noise, margin 97.7%); D 0.94x to 1.17x (Xeon 6975P-C, AMD EPYC 9V45, AMD EPYC 9V74; the jobs differ beyond the noise, margin 19.4%); B 0.94x to 1.35x (AMD EPYC 9V74, Xeon 6975P-C, AMD EPYC 7763; the jobs differ beyond the noise, margin 8.2%); E 1.09x to 1.24x (AMD EPYC 9V45 twice, AMD EPYC 9V74; no difference between models beyond the noise, margin 12.6%). At 8 threads, twice the vCPUs, A is 1.63x to 3.40x, mostly because RocksDB slows down there, and E's scan p99 is 0.22x to 0.33x RocksDB's ([every job](#ycsb-a-and-e-at-4-and-at-8-client-threads)). RocksDB was faster beyond the noise in 2 of the 18, B and C on the Xeon 6975P-C, and this engine in 7; F's margin is one job in which RocksDB's own rate swung between 79k and 324k ops/s ([three jobs](results/2026-12-30-ycsb-h2h-3job/outcome.md)). Before that, one job per workload: on Linux runners at 4 client threads, the runners' vCPU count (Dec 30, RocksDB built with its hardware CRC32C, one workload per runner, both run orders): this engine ran A to F at 0.83x to 1.34x RocksDB's ops/s by workload and run-order median, and only C's differs from RocksDB's beyond the noise; the Dec 16 and 17 runs this repeats are in the write-throughput row above. Rerun on Dec 30 on main e833031's code (6 more runners, one workload each, the same job scripts, RocksDB build and options, run phases of 25 to 63 s at 4 threads), RocksDB was again within 1.5x of this engine's ops/s on every workload at threads = vCPUs, but the lowest ratio is now 0.83x (A on an AMD EPYC 9V45, a model no earlier A job drew, RocksDB at 1.20 times this engine's rate), lower than the lowest of the Dec 16 and 17 runs. On the four workloads that drew a model they had run on before, this engine's ratio stayed within the noise of the earlier job's median there: B 1.02x to 1.04x (Dec 16: 1.06x) on the EPYC 9V45, D 0.92x to 0.93x (Dec 16: 0.92x), E 1.04x to 1.08x (Dec 17: 1.12x) and F 1.00x to 1.01x (Dec 17: 0.95x) on the Xeon 6975P-C; on the B pair RocksDB's own rate was 20.0% above Dec 16's, beyond that job's 14.9% floor, so the same model did not run at the same speed. C ran at 1.33x to 1.34x on an AMD EPYC 7763, this engine faster beyond the noise, also a model no earlier C job drew ([Dec 30 rerun](results/2026-12-30-ycsb-h2h-main/outcome.md)). Before that, on the M4 laptop, a loss: with RocksDB's statistics off, rerun on the same laptop (Dec 10, 6 rounds, each pair of engines in both orders): this engine's throughput is 0.64x (C) to 0.86x (D) RocksDB's on A to D; on E there is no difference beyond the noise (1.07x), and on F the two orders disagree, so no difference is claimed. Runs of one setup (engine and statistics level) on one workload varied by up to 1.90x, so gaps under about 10% are within the noise ([details](results/2026-12-10-laptop-statsoff/outcome.md), [note](#rocksdb-ran-with-statistics-on)). On a Linux runner (Dec 11, 6 rounds, both orders) C was 0.77x to 0.87x RocksDB's (0.87x and 0.77x by run order), inside 1.5x, and B and D 1.21x and 1.19x; there this engine's read p99 was 3.8x to 13.5x RocksDB's by workload and run order (32 to 139 us against 9 to 11 us), and nearly all of its readers' switch-outs were yields, by the code most likely a lock's spin-wait; frame-pointer stacks on that runner model put nearly all of them on the two caches' shard locks (85% the table cache's, 14% the block cache's), and the tail showed there (110 to 161 us) but not on an AMD EPYC 9V74 runner (21 to 28 us) ([profile](results/2026-12-11-c-offcpu/outcome.md)); on that runner model, `std::sync::Mutex` in the caches' shards instead of `parking_lot`'s cut C's read p99 to 0.13x main's, 0.16x and 0.14x by run order (18 against 139 us; RocksDB 9.5 us), but on YCSB E it raised scan p99 2.6x and 2.8x on two runner models, so it was not merged ([A/B](results/2026-12-11-cache-lock-arms/outcome.md)); a CLOCK block cache whose hits take no lock left the tail in place and was slower than main on almost every workload on both runner models it ran on, so it was not merged either ([CLOCK A/B](results/2026-12-11-clock-cache/outcome.md)); swapping std's Mutex onto that cache's insert-path lock, the table cache's lock, or both could not say which lock carries the CLOCK cache's tail, because on the runner model it was scored on the CLOCK cache had little tail, but it found that std's Mutex on the table cache costs nothing on YCSB E while on the insert path it does ([lock split](results/2026-12-12-clock-lock-split/outcome.md)); std's Mutex on the table cache alone, run against main as a merge candidate, did not cut main's C tail, because the block cache's lock then had more long waits, so it was not merged ([table cache on std](results/2026-12-12-table-cache-std/outcome.md)) ([runner](results/2026-12-11-read-path-runner/outcome.md)). Dec 16 note: on these Linux runners RocksDB was built for rustc's default x86 target, so its CRC32C ran in software, and the other runner ratios to RocksDB above were not rerun with a hardware-CRC build; on Dec 16 that rebuild changed RocksDB's fill and YCSB A and B rates by +1.5% to +19.1%, each inside its job's noise, so those ratios may flatter this engine. The Dec 11 B, C and D comparison was rerun with it and main's code, with 40M-operation run phases, and gave the same throughput verdicts: on the same CPU model C was 0.87x RocksDB's (RocksDB faster) and B 1.13x, and D was 1.09x to 1.27x on two AMD EPYC models ([rerun](results/2026-12-16-rocksdb-reads-hwcrc-long/outcome.md)) ([audit](docs/rocksdb-build-audit.md)) | [`results/2026-12-30-ycsb-h2h-3job/`](results/2026-12-30-ycsb-h2h-3job/), [`results/2026-12-30-ycsb-h2h-main/`](results/2026-12-30-ycsb-h2h-main/), [Results](#results), [`results/2026-12-03/ycsb.jsonl`](results/2026-12-03/ycsb.jsonl), [`results/2026-12-10-laptop-statsoff/`](results/2026-12-10-laptop-statsoff/) |
| Point-read p99 | this engine's reads' own p99 15 to 23 us, RocksDB's 11 to 22 us (Dec 3, median of 3 runs on A, B, C, D and F); worst single run here 113 us, on A; RocksDB's side ran with its statistics on; rerun with them off (Dec 10, median of 6 runs on A to D and F), RocksDB's was 9 to 19 us and this engine's 11 to 20 us ([note](#rocksdb-ran-with-statistics-on)); all on the M4 laptop: on Linux runners this engine's read p99 was several times RocksDB's (the YCSB row above) | [Status and limits](#status-and-limits), same file |
| Snapshot isolation under fault injection (`jepsen --txn`: `kill -9`, pauses, partitions, disk stalls) | 0 SI violations in 50 h of load, summed over 304 short chunks run in parallel on GitHub's runners, all at one commit (`c468b48`, run 47528535976); not 50 continuous hours. A separate stale read in a crash-recovery test has one possible cause fixed, not shown to be its cause ([below](#cross-shard-transactions)) | [Cross-shard transactions](#cross-shard-transactions), [`results/evidence/campaigns/txn-50h/`](results/evidence/campaigns/txn-50h/) |
| Linearizability under clock skew (`jepsen`: `kill -9`, pauses, partitions, disk stalls, wall-clock steps of up to ±600 s; a reader pinned to every node) | every chunk linearizable: 10 h of load summed over 60 chunks (run 48375940538, commit `bddd6ef`), with 2,223 clock steps among 10,978 faults; its negative-control chunk, a build whose nodes serve reads without the ReadIndex round, was caught | [Replicated key-value store](#replicated-key-value-store), [`results/evidence/campaigns/linear-skew-10h/`](results/evidence/campaigns/linear-skew-10h/) |
| Snapshot isolation under clock skew (`jepsen --txn`, the same faults and clock steps) | 0 SI violations in 10 h of load over 60 chunks (run 48428114133, commit `bddd6ef`), with 2,163 clock steps among 10,950 faults; a 10 h run without skew at the same commit, its comparison, was clean too; its negative-control chunk, a timestamp oracle that trusts the leader's clock, was caught | [Cross-shard transactions](#cross-shard-transactions), [`results/evidence/campaigns/txn-skew-10h/`](results/evidence/campaigns/txn-skew-10h/) |
| Raft learner campaign (leader isolated together with a learner) | every chunk linearizable, with check-quorum off: 10 h of load summed over 64 chunks (run 47623620255); its negative-control chunk, on a deliberately broken build, was caught | [Replicated key-value store](#replicated-key-value-store), [`results/evidence/campaigns/learner-10h/`](results/evidence/campaigns/learner-10h/) |
| Linearizability with online splits and merges (`jepsen`: a shard split and merged back all through the run, under `kill -9`, pauses, partitions and disk stalls; clients with stale shard maps, a reader pinned to every node) | every chunk linearizable and none undecided: 6 h of load summed over 36 chunks (run 49233649272, commit `4cd407b`), with 785 splits and 764 merges beside 6,203 other faults; its negative-control chunk, a build that serves a read without checking its keys against the shard's bounds again, was caught. A first run (49190855190) was as clean in its checks but counts 4 of its 6 h | [Range sharding](#range-sharding), [`results/evidence/campaigns/split/`](results/evidence/campaigns/split/) |
| Deterministic simulator (`sim`) | 200 of 200 cluster seeds linearizable; reproduces the engine's lost wakeup of Dec 6 from a seed (caught in 10 of 200 seeds). CI found that bug first: the simulator reproduces it, it did not find it | [Deterministic simulation](#deterministic-simulation), [`results/sim/2026-12-06/`](results/sim/2026-12-06/) |

Not every roadmap target is met: single-node write throughput and TPC-C throughput on the laptop miss theirs, one tick query misses the DuckDB bar with its statistics off (the row is met as the query is asked), write amplification misses its target (on Dec 23 at the smaller
of its two run sizes, in the Dec 24 retry at the larger with round-robin
file picking; space amplification meets it at both), and backup at the target size and some other targets are not measured yet. The full table, misses included, is in
[Status and limits](#status-and-limits).

## Quickstart

```bash
cargo build --release
cargo test                                                   # unit, integration, crash-recovery, simulation, cluster
cargo run --release --bin ycsb -- --engine lsm --workload a  # one YCSB workload on this engine
#   (full size by default, 1M records x 1000 B; add --records 100000 --ops 100000 for a quick look)
cargo run --release --bin sim -- --seed 18                   # one deterministic-simulation seed
cargo run --bin jepsen -- --duration 60                      # real rkv processes under faults, checked for linearizability
```

More in [How to run](#how-to-run).

## Problem

A time-series and key-value storage engine built from scratch in Rust on a
log-structured merge tree, now replicated with Raft: write-ahead log,
skiplist memtable, SSTables with block index and Bloom filters, leveled
compaction, point reads and range scans, crash recovery; a Raft core with a
durable log, a deterministic fault-injection simulator with a
linearizability checker, and a three-node replicated key-value server over
TCP.

The other systems in this portfolio (an exchange engine's tick stream and a
search engine's postings) need a store. Instead of adopting RocksDB, this
project builds the engine and measures it against RocksDB on the same
machine with the same harness, then grows it over four quarters into a
replicated, sharded, transactional database. Full design in
[DESIGN.md](DESIGN.md); replication in [docs/raft.md](docs/raft.md).

## Status and limits

Roadmap status (first written Dec 3, 2026; each row as last measured, through Dec 29), every row including the targets not met.
Further limits are listed under [Limits](#limits) and in each section below.

| Roadmap item (Dec to Feb) | Target | Measured | Status |
|---|---|---|---|
| Single-node LSM with WAL, memtable, SSTables, Bloom, leveled compaction | works, crash-safe | 6 kill-mid-write rounds, 0 acknowledged keys lost | done |
| YCSB A to F within 2x of RocksDB | every workload | as measured on Dec 3, RocksDB with statistics on: every workload within 1.28x on medians; only C's gap is outside run-to-run noise (RocksDB 1.28x faster, ranges do not overlap). Rerun with RocksDB's statistics off (Dec 10, same laptop): within 1.55x on every workload on medians, C the widest | met: within 2x on every workload with RocksDB's statistics on and off ([note](#rocksdb-ran-with-statistics-on)) |
| 500k writes/s single node | 500k | On Linux runners (Dec 22), fillrandom with 8,000,000 records of 100 B values, WAL on, no fsync, 8 client threads, 4 vCPUs: main ran at 277k to 390k writes/s and a concurrent-insert change at 340k to 444k, the median of 6 runs in each of 6 jobs on 4 CPU models, under 500k in every job; the change did not merge ([outcome](results/fillbench/2026-12-22-fill-500k/outcome.md)). Exploration after it (Dec 22, 6 jobs on that change, none scored): unchanged, it reached 475k to 547k writes/s on Xeon 6975P-C runners and 322k to 341k on EPYC 7763s, and parking waiters and a pause-instruction spin were slower and shorter follower spins no faster, so no variant was scored ([note](results/fillbench/2026-12-22-fill-500k-2/closure.md)). Retried on Dec 24 with batched and hinted memtable inserts, same harness, 6 new jobs ([PR 194](https://github.com/Savi-Swar/storage-engine/pull/194), [outcome](results/fillbench/2026-12-24-fill-500k-retry/outcome.md)): main ran at 292k to 430k writes/s and the change at 416k to 617k (both with round-robin file picking, the default until PR 193), at 500k or more in 2 of the 6 jobs (617k on a Xeon 6975P-C, 514k on an EPYC 9V45) and under it in the other 4 (416k to 483k, on a Xeon 8573C, an EPYC 7763 and two EPYC 9V74), so the row is still not met; the change was faster than main on fillrandom in every job and order (1.18x to 1.48x) with fillseq level (0.98x to 1.10x), and it is on main. On Dec 29 the group-commit leader's wait for the writer lock was changed to spin without yielding, scored as a throughput change and not as an attempt at the row ([PR 201](https://github.com/Savi-Swar/storage-engine/pull/201), [outcome](results/fillbench/2026-12-29-leader-spin/outcome.md)): an unscored exploration first measured 0.98x to 1.15x over main in 15 paired rounds, and 6 scored jobs then put it at a paired median of 1.08x (faster than main in 33 of 36 rounds), with main at 434k to 508k writes/s and the change at 469k to 532k, at 500k or more in 2 of the 6 jobs (both on EPYC 9V45s), so the row is still not met. Earlier, on the laptop (Dec 3): 228k at 1000 B values, 326k at 100 B (RocksDB: 285k and 477k), one run each; the 1000 B load phases before the YCSB runs ranged 128k to 246k (RocksDB 185k to 356k); RocksDB ran with its statistics on ([note](#rocksdb-ran-with-statistics-on)) | missed for Dec to Feb: one scored attempt (PR 170), then exploration (6 unscored jobs) found no change reaching 500k on the EPYC 7763; second scored attempt on Dec 24 (PR 194) missed again, 2 of 6 jobs at 500k, and its narrower claim is met on the one Intel Xeon 6975P-C runner (1 of 6 jobs); see gaps; a throughput change scored on Dec 29 (PR 201) was at 500k in 2 of 6 jobs, and no further attempt is planned without a new idea; an unscored exploration on Dec 29, the WAL write outside the writer lock (no prediction, not counted as an attempt), was slower in 9 of 9 rounds, so dead ([notes](docs/wal-out-of-lock.md)) |
| Point-read p99 under 1 ms | 1 ms | this engine's reads' own p99 15 to 23 us, RocksDB's 11 to 22 us (Dec 3, median of 3 runs on A, B, C, D and F); worst single run here 113 us, on A | met; RocksDB's side ran with its statistics on; rerun with them off (Dec 10, median of 6 runs on A to D and F), RocksDB's was 9 to 19 us and this engine's 11 to 20 us ([note](#rocksdb-ran-with-statistics-on)) |
| 1M-row range scan under 500 ms | 500 ms | 439 ms best of 3 on Dec 3 (RocksDB 470 ms) | met; the RocksDB figure ran with its statistics on ([note](#rocksdb-ran-with-statistics-on)) |
| Raft replication (Mar to May item, pulled forward) | 3 and 5 nodes | 3-node TCP cluster (Dec 3, before PR 191), first write after a leader stop: median 120 ms over 10 runs; 2,500-seed fault-injection sweep with 0 safety or linearizability violations across 10,555 partitions and 8,983 crashes | implemented |
| Tick-stream ingest (Dec to Feb item) | 1B tick rows, bytes per row and compression reported | 1B rows at 868k rows/s, 25.5 B/row on disk, 1.61x with LZ4 (one run; 100M rows: 2.73M rows/s median of 3) | done |
| MVCC snapshots + SI transactions (Jun to Aug item, pulled forward) | zero anomalies at SI | snapshots, atomic batches (corrected 2026-12-24: atomic for readers; against a torn log write, which power loss, a full disk or a kill inside the write can leave, only since [PR 197](https://github.com/Savi-Swar/storage-engine/pull/197), see Snapshots and transactions), optimistic SI and serializable modes, 10 tests incl. write skew and phantoms | single shard implemented |
| Cross-shard transactions (Jun to Aug item) | zero anomalies at SI | two-phase commit over Raft groups (Percolator-style, timestamp oracle in the leftmost shard); concurrent transfers across two shards keep every snapshot total exact; readers finish transactions whose client died; Jepsen transaction mode on real processes: 0 anomalies in the first 8 minutes of fault injection, then the 50-hour campaign found one (run 47379305915, seed 591500001: a stale read; the final total was 814 against 800, 14 too high, consistent with a lost update; 592 audits flagged) | 50 h clean at one commit, one issue open: 50 h of transactional fault campaigns (304 chunks, run 47528535976) at `c468b48` found 0 SI violations and 0 chunks with an unplanned node outage; one possible cause of a crash-test stale read is fixed, not shown to be its cause (below). The first campaign's anomaly is attributed to a snapshot install cut short by a kill (the suspected source; PR 19 repairs an install that a crash interrupted, and PR 20 fixes a separate bug in peer-address learning). Replays of its seed are weak evidence either way: 24 of 24 clean on the code it failed on, 1 failure in 23 after PR 14's fixes, and 24 of 24 clean after PR 19 and PR 20 |
| SQL subset (Sep to Nov item, pulled forward) | DDL, DML, SELECT with WHERE/GROUP BY/ORDER BY/LIMIT/JOIN, indexes | all of it on the row path, every statement one MVCC transaction; 1,500-step randomized differential test vs an in-memory model | row path done; columnar path and performance not measured |
| Secondary indexes (Jun to Aug item) | index entries consistent with rows across shards | client-side `IndexedTable` over the cross-shard transactions: row and entries in one transaction, lookups at one snapshot, unique indexes; cluster tests for entries on another shard, moved entries, concurrent writers, racing unique inserts, a coordinator killed mid-commit, and a split inside an index ([Secondary indexes](#secondary-indexes-on-the-sharded-store)) | implemented client-side; no backfill of existing rows; not measured |
| Range sharding (Mar to May item) | split and merge under load | online split through the shard's Raft log, no data copied; stale clients redirected (corrected 2026-12-13: see Range sharding); cross-shard scans; membership change over the wire; node join, replica moves and rebalance; split by size; merge under concurrent writes with 0 acknowledged writes lost | split, merge, rebalance done (3 to 4 nodes, functional); 10-node throughput target not measured |
| 10-node cluster at 5M writes/s aggregate (Mar to May item) | 5M writes/s | not measured: this project has no 10 machines. At replication factor 3, 5M client writes/s is about 1.5M replica writes/s per node; one unreplicated node wrote 416k to 617k per second on 4 vCPUs (Dec 24, fillrandom, the median of each of 6 runners; main's code on Dec 29: 434k to 508k), so even free networking on these runners would fall 2.43x to 3.60x short per node. Exploration (Dec 22, 6 jobs, unscored): 3 replicated nodes and their load client on one 4-vCPU runner reached at most 82,960 writes/s, at 12 shards | not measured; open ([notes](docs/cluster-throughput.md)) |
| Tick aggregates within 1.5x of DuckDB (Jun to Aug item) | 1.5x on the 1B-row set | all 5 queries faster than DuckDB with chunk statistics (q4 2.1 ms against 445 ms); with statistics off q4 is 7.15x slower. On Dec 24, with each chunk's sizes stored a second time under their own key (1.58 more bytes a row), q4 with statistics off takes 182.6 and 141.6 ms against DuckDB's 413 and 367 ms on a quiet laptop, at most 0.50x; q1 with statistics off has no such copy and is unchanged, 196.6 and 200.1 ms against DuckDB's 13 and 12 ms | met as the query is asked; the scan under q4 was not on Dec 8 (slot not quiet); on Dec 24 q4 is met via a covering count/volume column (+1.58 B/row): at most 0.50x of DuckDB against a 1.5x bar, statistics off. No other benchmark query gains; q1 with statistics off is unchanged at about 200 ms against DuckDB's 13 ms. |
| Write and space amplification within 20% of RocksDB (Mar to May item) | 20% | scored on Dec 23 against a prediction frozen before any run: 12 jobs on GitHub's `ubuntu-24.04` runners, YCSB A and F, each of this engine's 4 compaction configurations paired with RocksDB (statistics off) on the same runner and read after a settle, every ratio counted. At 10,000,000 operations all 48 ratios are inside on each figure: write 0.95x to 1.19x, space 0.82x to 1.04x. At 1,000,000 operations space is inside in all 48 (0.93x to 1.07x); write is not: 8 of 48 ratios are above 1.20x (up to 1.36x), in 5 of 8 cells. The extra bytes are rewrites of data already in the second level, by compactions into it that read far more of it than RocksDB's did; the configuration matched to RocksDB (one thread, min-overlap) passes all 4 of its cells on both figures. Earlier laptop and runner studies: [Compaction study](#compaction-study). **Retry, Dec 24**, on a changed engine (round-robin takes free moves first, a level is scored less its in-flight input, min-overlap is the default pick) against a second prediction frozen before any run: 12 jobs of the same shape, every ratio counted. The row is still not met: 3 of 16 cells fail on write, all with round-robin at 10,000,000 operations (4 of 48 ratios above 1.20x, up to 1.257x, all in the 5 jobs whose runs at that size stalled writers under 100 times); those 3 cells passed on Dec 23 with at most 1.187x, a regression there. The prediction's two secondary claims are met: met for the default configuration (one thread, min-overlap: write 0.964x to 1.063x, space 0.904x to 1.049x in its 4 cells) and met for write at 1,000,000 operations (0 of 48 ratios above 1.20x, up to 1.181x, where Dec 23 had 8 above). Space is inside in all 96 ratios (0.873x to 1.049x) | not met: write at 1,000,000 operations (5 of 8 cells outside); met on write at 10,000,000 and on space at both sizes ([outcome](results/amp-20/2026-12-23-scored/outcome.md)); Dec 24 retry: not met, write at 10,000,000 operations with round-robin (3 of 8 cells outside); secondary claims met for the default configuration and met for write at 1,000,000 operations ([outcome](results/amp-20/2026-12-24-retry/outcome.md)) |
| Backup and restore of 1TB under 30 minutes (Sep to Nov item) | 30 min | not measured: no machine here holds 1 TiB. Projected from 8 GiB copies on hosted runners (12 rounds on 4 runners): backup 89 min, restore 89 min per TiB, at 0.92 or more of each round's plain-copy rate (results/backup-runner/2026-12-23-scored/outcome.md) | not measured; the projection is about 3 times the target |
| TPC-C-style 10k tpmC-equivalent on 5 nodes (Jun to Aug item) | 10k | 24,035 tpmC-equivalent with the Raft log fsynced, with all 5 nodes and the 32 terminals on one 4-vCPU GitHub runner (median of 3, 23,679 to 24,039; 10 warehouses; there a 4 KiB append and fsync takes 0.26 ms at the median, so the provider's cache acknowledges it, and whether that is stable media is not measured); 0 consistency violations, 0 unknown outcomes. On the laptop, where every sync is a full cache flush: 377 on Dec 4, 626 to 669 after the compaction fix (Dec 8); on Dec 24, with one cache flush shared by all 18 logs and no power-loss test, 3,618 (median of 3 seeds: 3,604, 3,618 and 6,424, the third unexplained; beside main's 554 in the same pass) | met on a runner; not on the laptop |

## Results

Results page, generated from the committed JSON by `scripts/build_site.py`:
**https://saviturswarup.com/storage-engine/**

### RocksDB ran with statistics on

RocksDB ran with its statistics on in every RocksDB run in this README except the Dec 10 amplification rerun and the Dec 10 laptop YCSB rerun, which ran it both ways. `src/bin/ycsb.rs` calls `enable_statistics()` to read RocksDB's byte counters for write amplification; this engine's own counters are plain atomic adds. On one Linux runner, statistics made RocksDB 2.9x slower on fillseq and 3.7x slower on YCSB A, with a read p99 of 116 us against 17 us without them (Dec 10, run 48518439895, `results/fillbench/2026-12-10-rocksdb-runner/`). Up to Dec 10, the throughput and latency figures here were measured on the M4 laptop (macOS) and the runner amplification ratios on Linux, where the cost was 2.9x to 3.7x; most later figures are from Linux runners. On the laptop a statistics-off rerun of YCSB A to F (Dec 10, 6 rounds, each pair of arms in both orders) measured a smaller cost: without statistics RocksDB ran 1.10x to 1.22x faster on A to D (D at the noise line) and 1.09x on E, within the noise, with a read p99 0.84x to 0.89x as high on A to D. On F it ran slower without them (0.75x, in both orders), which is not explained; a Linux runner with the same parameters did not show it (2.14x faster without them on F, in both orders, Dec 11), so it is the laptop's ([F check](results/2026-12-11-f-statsoff-runner/outcome.md)). Against RocksDB with statistics off, this engine's throughput is 0.64x to 0.86x on A to D, with no difference beyond the noise on E (1.07x) and no measured difference on F; the YCSB table below is still the Dec 3 pass with statistics on ([details](results/2026-12-10-laptop-statsoff/outcome.md)). The write-throughput benchmark was not rerun, so its loss may be larger than shown, and RocksDB's latency and scan figures elsewhere in this README may make RocksDB look slower than it is. Its write and space amplification do not depend on them: on a Linux runner they were the same to two decimals with its statistics on and off ([Compaction study](#compaction-study)). Dec 16 note: later runner runs in this README ran RocksDB with its statistics off (Dec 11, Dec 16, Dec 17 and the Dec 23 and Dec 24 amplification jobs), so the first sentence no longer covers every run. On the runners before Dec 16, RocksDB's CRC32C ran in software; the statistics comparisons above set RocksDB against itself in one build, so they stand, but its absolute rates and latencies there come from that build ([audit](docs/rocksdb-build-audit.md)).

### The post-load tree was not controlled before the settle fix

Every YCSB and read-latency figure in this README measured before the settle fix, on both engines, started its run phase from whatever tree the load left. The harness's settle step flushes and waits until no compaction is pending, which leaves this engine with anywhere from no L0 files to one short of its L0 trigger, by timing (RocksDB's settle waits on its own triggers the same way). On workload C on a four-vCPU runner, main's read p99 and throughput differed by that shape, and the arms of an A/B drew the shapes in different proportions ([cache-lock A/B](results/2026-12-11-cache-lock-arms/outcome.md)), so the read-latency spreads and some ratios in this README are probably wider than the engines' own. Affected: the YCSB table below, the headline rows on YCSB and point-read p99, the status rows on YCSB and point-read p99, and every A/B under `results/` before the fix. Since the fix, every row records the tree after the settle (`load.engine_stats_after_settle`), and `--settle-l0-empty` compacts L0 into L1 before the run phase (this engine only; RocksDB's row records its levels but is not compacted further).

### A random fill larger than memory, against a tuned RocksDB

72,000,000 records of 100 B, written in random order by 8 client threads (Jan 2).
Each process was limited to 1.5 GiB, page cache included, on Linux runners with
4 vCPUs, with the WAL on, no fsync and no compression. The table is this engine's
rate over RocksDB's. "Settled" also counts the wait for compaction after the last
write. A range is the job's two run orders, rounded down, and the brackets hold
its noise floor; "level" is a difference inside it.

| CPU | load | settled | job |
|---|---|---|---|
| Xeon 6975P-C | 2.01x to 2.04x (3.1%) | 1.06x to 1.07x (2.7%) | [rows](results/2027-01-01-ltm-tuned-h2h/runner/53249182320/) |
| Xeon Platinum 8573C | 2.32x to 2.34x (3.6%) | 1.10x to 1.22x (20.2%, level) | [rows](results/2027-01-01-ltm-tuned-h2h/runner/53254706790/) |
| AMD EPYC 7763 | 3.43x to 3.47x (3.8%) | 2.32x to 2.33x (2.4%) | [rows](results/2027-01-01-ltm-tuned-h2h/runner/53263233880/) |
| AMD EPYC 9V45 | 1.98x to 2.03x (11.3%) | 1.03x to 1.04x (32.2%, level) | [rows](results/2027-01-01-ltm-tuned-h2h/runner/53271837265/) |
| AMD EPYC 9V74 | 2.78x to 2.90x (6.5%) | 1.51x to 1.66x (16.8%) | [rows](results/2027-01-01-ltm-tuned-h2h/runner/53278047576/) |

Each engine had four candidates, and a dry run picked both setups by one rule
written before it: the fastest that stays within the limit.

- **This engine:** 1 compaction thread, with its L0 slowdown and stop limits
  lifted. This is not its default.
- **RocksDB (`t3`):** universal compaction, 6 background jobs, up to 6 memtables,
  pipelined writes, a 512 MiB block cache and its default stall limits. "Tuned"
  means the advice in RocksDB's own pages
  ([each setting and its source](results/2027-01-01-ltm-tuned-h2h/plan.md)), not
  the best it can do.

**Part of the lead on the load is compaction left for later.** After the load this
engine compacted for 78 to 215 s, and RocksDB for at most 6 s: 27% to 52% of all
the bytes this engine wrote, its WAL included, came after the load. How many
files were still unmerged at that point, and the disk they took, was not
recorded; once settled, this engine's files took 1.11x the size of the data and
RocksDB's 1.03x. In these five jobs this engine also wrote 1.12x to 1.92x RocksDB's
bytes to the device. Reads were not measured in these jobs.
One job with 1000 B records gave 1.99x to 2.00x on the load (floor 14.3%) and
1.09x to 1.22x settled (floor 14.1%, level). RocksDB's default stall limits held its
writers up for 47 to 76 s of loads of 163 to 186 s there, and `t3` with them lifted
was not tried
([outcome](results/2027-01-01-ltm-tuned-h2h/prediction.md#outcome)).

**Reads before that compaction is done were slower than RocksDB's.** This was measured
later the same day, unscored, with one run each on one EPYC 9V45 and so with no noise
floor: YCSB C from 8 threads for 60 s, started as soon as the same load ended, with the
load's setups, so RocksDB had twice the block cache (512 MiB against 256 MiB). This
engine served 19,625 reads per second against RocksDB's 39,108, about half, with p50 at
148 us against 15.9 us and p99 at 8.6 ms against 3.4 ms. It had 171 sorted runs to look
in when the reads began, 169 of them files in level 0, against RocksDB's 7. After
another load and a settle of 109 s it served 43,255 per second with p99 at 0.26 ms;
RocksDB was not read after a settle
([rows and limits](results/2027-01-02-reads-while-owed/outcome.md)).

**Write latency during the load** was not predicted or scored: it was read from the
same rows after the result was known (Jan 2). Each cell is this engine's latency over
RocksDB's, so lower is better, with the range of the two run orders and the
noise floor, then the medians of four runs. Ratios and this engine's times round up.

| CPU | write p99 | write p99.9 |
|---|---|---|
| Xeon 6975P-C | 0.60x to 0.62x (9.6%), 85 us against 139 us | 1.98x to 2.22x (25.8%), 1252 us against 565 us |
| Xeon Platinum 8573C | 0.43x to 0.45x (5.8%), 103 us against 240 us | 1.29x to 1.31x (9.6%), 1220 us against 962 us |
| AMD EPYC 7763 | 0.55x to 0.56x (11.4%), 124 us against 228 us | 0.49x to 0.51x (12.3%), 1193 us against 2458 us |
| AMD EPYC 9V45 | 0.28x (7.0%), 69 us against 248 us | 0.25x to 0.27x (16.7%), 426 us against 1578 us |
| AMD EPYC 9V74 | 0.33x to 0.34x (6.9%), 88 us against 266 us | 0.34x (14.2%), 612 us against 1775 us |
| Xeon Platinum 8573C, 1000 B records | 0.15x (9.3%), 181 us against 1258 us | 0.75x to 0.89x (55.2%, level), 2540 us against 2985 us |

At p99 this engine was lower in every job. At p99.9 it was lower on the three EPYCs and
higher on both Xeons in the 100 B jobs, where it was up to 2.22x RocksDB's. In those
jobs its median write was faster on both Xeons and the EPYC 7763, level on the EPYC 9V74
(0.89x to 0.95x, floor 10.0%) and slower on the EPYC 9V45, at 1.33x. The work left after
the load is not in these figures.

**Why the tuning matters.** Over the setup RocksDB had in the earlier comparisons
here, the same load is 3.75x to 7.24x as fast, from one run a job and so with no
noise floor. That is context for the table, not a result to quote.

### YCSB A and E at 4 and at 8 client threads

This engine over RocksDB in every A and E job of Dec 30 to Jan 1, on Linux
runners with 4 vCPUs. A range is the job's two run orders, and the brackets hold
its noise floor; "level" is a difference inside it. For ops/s more than 1 is
better, for p99 less than 1. Ratios round against this engine: ops/s down, p99
up. The p99 is of reads on A and of scans on E.

| workload | CPU | ops/s, 4 threads | ops/s, 8 threads | p99, 4 threads | p99, 8 threads | job |
|---|---|---|---|---|---|---|
| A | AMD EPYC 9V45 | 0.83x to 0.84x (17.7%, level) | 1.71x to 1.76x (19.9%) | 1.11x to 1.18x (25.9%, level) | 0.82x to 0.83x (15.7%) | [rows](results/2026-12-30-ycsb-h2h-main/runner/52690836365/) |
| A | AMD EPYC 9V45 | 0.85x to 0.91x (26.1%, level) | 1.63x to 1.76x (22.3%) | 1.05x to 1.06x (22.6%, level) | 0.83x to 0.87x (17.5%, level) | [rows](results/2026-12-30-ycsb-h2h-3job/runner/52988858930/) |
| A | AMD EPYC 9V45 | 0.86x to 0.88x (19.0%, level) | 1.66x to 1.71x (22.9%) | 1.11x to 1.13x (21.4%, level) | 0.87x (7.9%) | [rows](results/2026-12-30-ycsb-h2h-3job/runner/53019105219/) |
| A | AMD EPYC 7763 | 1.40x to 1.46x (6.4%) | 3.37x to 3.40x (4.6%) | 1.15x to 1.47x (44.7%, level) | 0.66x to 0.71x (226.5%, level) | [rows](results/2026-12-30-ycsb-h2h-3job/runner/53057823487/) |
| E | Xeon 6975P-C | 1.04x to 1.08x (18.0%, level) | 1.10x to 1.16x (15.7%, level) | 0.99x to 1.03x (15.5%, level) | 0.33x (5.3%) | [rows](results/2026-12-30-ycsb-h2h-main/runner/52694479021/) |
| E | AMD EPYC 9V45 | 1.13x to 1.18x (6.9%) | 1.19x to 1.20x (10.6%) | 0.96x to 0.98x (8.4%, level) | 0.26x to 0.27x (11.4%) | [rows](results/2026-12-30-ycsb-h2h-3job/runner/53008310242/) |
| E | AMD EPYC 9V45 | 1.09x to 1.17x (12.6%, level) | 1.19x to 1.22x (15.5%) | 0.96x to 1.03x (12.5%, level) | 0.26x to 0.28x (15.1%) | [rows](results/2026-12-30-ycsb-h2h-3job/runner/53074002009/) |
| E | AMD EPYC 9V74 | 1.21x to 1.24x (7.2%) | 1.23x to 1.26x (4.4%) | 0.87x to 0.88x (4.2%) | 0.22x (2.5%) | [rows](results/2026-12-30-ycsb-h2h-3job/runner/53045995905/) |

**Much of the lead on A at 8 threads is RocksDB slowing down.** On A, RocksDB's own ops/s at 8 threads was 0.54x to 0.58x its rate at 4 on the EPYC 9V45 and 0.45x on the EPYC 7763; this engine's was 1.05x to 1.14x and 1.05x to 1.08x.
At 4 threads this engine was behind in both orders of all three jobs on the EPYC 9V45 (0.83x to 0.91x), each inside the noise.

RocksDB ran in this engine's setup, not the one its own guides advise: 2
background jobs, no subcompactions, no pipelined writes, 4 KiB blocks, and index
and filter blocks outside the block cache. A RocksDB tuned by its guides has been
measured here on [one fill](#a-random-fill-larger-than-memory-against-a-tuned-rocksdb),
not on YCSB.

The other four workloads at 8 threads: on ops/s this engine was faster beyond the noise in 13 of 16 jobs and level in the other 3 (0.83x to 1.86x). But its read p99 was higher beyond the noise in 10 of 16 jobs, up to 16.03x, and lower in 2
([all workloads](results/2026-12-30-ycsb-h2h-3job/outcome.md)).

### YCSB A to F on the laptop, Dec 3

YCSB core workloads A to F, this engine versus RocksDB, same binary, same
key generator, same threads. Produced by `scripts/bench.sh` from
`results/<date>/ycsb.jsonl`; the table between the markers is generated,
not typed. Methodology in `DESIGN.md` section 9. Every JSONL record carries
the machine's load average at the start of the run.

<!-- ycsb-table:start -->
Machine: Apple M4, 10 cores, 16 GiB RAM, macOS 27.2.1, rustc 1.100.1 (20ddd0171 2026-11-25).
1,000,000 records x 1000 B values, 1,000,000 operations per workload, 8 client threads, `sync=false`, compression off, 64 MiB memtable, 256 MiB block cache, both engines. Median of 3 runs from a fresh load each; ± is the run-to-run spread (max - min) / median. "Within noise" means the two engines' throughput ranges overlap.

| Workload | Engine | Throughput (ops/s) | p50 (us) | p99 (us) | p99.9 (us) | Space amp | Write amp | vs RocksDB |
|---|---|---|---|---|---|---|---|---|
| A 50/50 read/update | lsm | 253k (±62%) | 9 | 93 | 440 | 1.25 | 4.11 | within noise (1.23x) |
|  | rocksdb | 311k (±15%) | 14 | 105 | 196 | 1.20 | 3.37 | reference |
| B 95/5 read/update | lsm | 1752k (±19%) | 2 | 51 | 103 | 1.08 | 4.02 | within noise (1.00x) |
|  | rocksdb | 1743k (±19%) | 2 | 29 | 111 | 1.07 | 3.80 | reference |
| C read-only | lsm | 1700k (±23%) | 4 | 15 | 53 | 1.03 | 4.17 | RocksDB 1.28x faster |
|  | rocksdb | 2175k (±1%) | 3 | 11 | 29 | 1.02 | 3.94 | reference |
| D 95/5 read/insert (latest) | lsm | 2029k (±5%) | 1 | 51 | 98 | 1.03 | 4.02 | within noise (0.89x) |
|  | rocksdb | 1810k (±26%) | 2 | 47 | 108 | 1.02 | 3.80 | reference |
| E 95/5 scan/insert | lsm | 154k (±20%) | 39 | 195 | 545 | 1.03 | 4.02 | within noise (1.01x) |
|  | rocksdb | 155k (±10%) | 39 | 194 | 238 | 1.02 | 3.80 | reference |
| F 50/50 read/RMW | lsm | 342k (±18%) | 9 | 108 | 407 | 1.25 | 4.16 | within noise (1.00x) |
|  | rocksdb | 344k (±55%) | 14 | 108 | 184 | 1.20 | 3.37 | reference |

Roadmap target checks (same machine, same build):

| Check | Engine | Result | | |
|---|---|---|---|---|
| Load 1,000,000 x 1000 B, 8 threads (one run) | lsm | 228k writes/s | p99 88 us | write amp 3.40 |
| Load 1,000,000 x 100 B, 8 threads (one run) | lsm | 326k writes/s | p99 84 us | write amp 2.08 |
| Full scan of 1,000,000 rows | lsm | 438 ms best of 3 | 442 ms median | |
| Load 1,000,000 x 1000 B, 8 threads (one run) | rocksdb | 285k writes/s | p99 91 us | write amp 3.27 |
| Load 1,000,000 x 100 B, 8 threads (one run) | rocksdb | 476k writes/s | p99 33 us | write amp 2.00 |
| Full scan of 1,000,000 rows | rocksdb | 470 ms best of 3 | 479 ms median | |
<!-- ycsb-table:end -->

### Reading the table (the Dec 3 pass)

- Throughput is client-observed operations per second across all threads;
  the ± figure is the run-to-run spread `(max - min) / median`.
- Latencies are per operation from an HDR histogram (3 significant digits).
  Every YCSB and TPC-C latency percentile in this README is the upper edge
  of its histogram bucket, for this engine, RocksDB and every A/B arm alike;
  a bucket is one unit wide below 2,048 units (nanoseconds for YCSB,
  microseconds for TPC-C) and at most 1/1024 of its value above, so a ratio
  of two percentiles can read up to 0.1% low or high (test
  `percentiles_are_the_upper_edge_of_a_bucket_at_most_a_1024th_wide` in
  `src/bin/ycsb.rs` and `src/bin/tpcc.rs`).
- Space amplification is the size of the files in the database directory after
  the run divided by the logical size of the live records (20-byte key +
  value). Deleted files that a process still holds open are not counted.
- Write amplification is bytes the engine wrote (WAL + flushes +
  compaction outputs, from engine counters and RocksDB statistics) divided
  by the logical bytes the client submitted during load and run.
- "Within noise" means the two engines' throughput ranges (min to max
  over their three runs) overlap on that workload. A gap is reported only
  when they do not.

### Run-to-run noise

The pass above ran on Dec 3 in a benchmark slot, with the other
sessions on this laptop holding off builds and benchmarks (1-minute load
average 2.6 just before it started, `results/2026-12-03/box-before.txt`).
The same file shows 3,622 MB of 5,120 MB swap in use and a browser process
holding about 1 GB, so the slot was quiet on CPU but not on memory.
The load average recorded at the start of each run was 5.3 to 7.5, most
of it the benchmark's own client and compaction threads. The records
carry the machine and compiler but not the commit, so the build is not
pinned to a hash.

Spreads were wide: RocksDB's F varied by 55% across its three runs and
this engine's A by 62%. A gap counts only when the two engines' ranges do
not overlap. By that rule C is a real gap (this engine 1313k to 1700k, RocksDB 2158k to 2186k), and A, B, D, E and F are within noise: the table cannot rank the engines on those five. An earlier version of this README
compared every gap with one floor, RocksDB's largest spread on any
workload, and so called C within noise too.

The previous pass (`results/2026-12-02/`) ran while four other sessions
were building and benchmarking: the 1-minute load average at each run was
between 4.9 and 18.9 on 10 cores, RocksDB's read-only workload C varied by
309% across its three runs, and both engines were slower on every
workload than in the pass above. An earlier pass is kept in
`results/2026-12-02-loaded-machine/`. Its records show a 1-minute load
of 6.7 to 17.5, the same band as the Dec 2 pass, but a 15-minute load of
19 to 40 against 13 to 18: the machine had been far busier in the minutes
before each run. Both are kept as samples of a noisy machine.

### Where the gaps are in the Dec 3 pass, on the medians

- **Write amplification 4.1 to 4.2 versus RocksDB's 3.3 to 3.9.** L0 to L1
  compaction here rewrites the whole of L1 for every L0 pick because L0
  files span the full key range and the picker takes every overlapping
  L1 file; RocksDB subdivides. A single compaction thread also lets L0
  back up under write-heavy A and F, which is where the p99.9 gap sits:
  2.24x RocksDB's on A and 2.21x on F (medians of 3). E (scan/insert) shows
  2.29x too, so the scan path below may share the cause; not yet profiled.
  Fix: sub-range L0 picks and a second compaction thread.
- **Scans allocate per step.** The merging iterator clones the current
  key and value out of the block at every advance; RocksDB returns slices
  into pinned blocks. E is within noise and the full 1M-row scan took 439 ms best of 3 against RocksDB's 470 ms, so this is headroom rather
  than a measured gap. Fix:
  pinned block handles and an allocation-free heap.
- **Point reads: C behind, D within noise.** Read-only C is 1.28x
  behind on the median and the ranges do not overlap; its run-to-run
  spread is 23% here against RocksDB's 1%. D (reads skewed to recent
  inserts) is 0.90x on the median, but the ranges overlap, so it is not
  a win. Both engines keep a Bloom filter per table and
  the 1 GB data set fits in the page cache, so the C gap is CPU per lookup; it was not profiled on the laptop (a Linux runner's profile, Dec 11, is in the YCSB row at the top).
- **Load is bounded by the WAL syscall.** Profiling showed `write(2)` as
  the largest share of single-writer time; group commit (one write per batch of
  concurrent writers; 3.9 and 4.0 writes per syscall in the 8-thread load
  records at 1000 B and 100 B values, `records / group_commits`) is in,
  client write batches are not.

### Write throughput against RocksDB (Dec 7): a loss

Superseded on Linux runners: on Dec 16, with main's code, RocksDB's statistics off and both engines built so that RocksDB uses its hardware CRC32C, this engine wrote 100 B records faster than RocksDB beyond the noise on both CPU models tried, and 1000 B records faster on one of three ([outcome](results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/outcome.md), figures in the table at the top). This section is the Dec 7 laptop measurement, kept as it was; the laptop has not been rerun.

RocksDB ran with its statistics on in these runs ([note](#rocksdb-ran-with-statistics-on)).

`fillseq` and `fillrandom` against RocksDB (8 client threads; 100 B and 1000 B values; `scripts/fillbench.sh`, method and per-cell table in [docs/fillbench.md](docs/fillbench.md)): this engine, as it was before PR 57's trivial-move change, writes at 0.58x to 0.69x RocksDB's rate, with 1.06x to 1.66x its write amplification. Each engine has 3 runs per cell, and the summary script calls RocksDB faster in all 4 cells (the throughput ranges do not overlap). 13 of 24 runs started with the memory compressor above the harness's 4 GB gate and are flagged; in every cell each unflagged RocksDB run (4 of 12) is still faster than every run of this engine. On fillseq most of the extra writes were L0 to L1 compactions that merged files a trivial move could pass down unchanged. PR 57 adds that move. In a later, partial slot (`results/fillbench/2026-12-07T1425Z/`: 19 of 24 steps, stopped at its 45-minute cap; the 5 steps not run are fillseq 1000 B RocksDB rep 3 and rep 3 of both engines on both fillrandom cells), fillseq write amplification fell from 3.33 to 2.50 at 100 B and from 3.00 to 2.29 at 1000 B, 3 runs each, ranges not overlapping. The prediction of about 2.3 and 2.05 missed by about 0.2, likely because with 8 writer threads some L0 files still overlap and are merged (inferred from the counters; there is no overlap counter). Throughput did not improve, a negative result: this engine still writes at 0.68x (100 B) and 0.61x (1000 B, 2 RocksDB runs) RocksDB's rate on fillseq. At 100 B it measured 358k to 353k writes/s (2% lower; the ranges miss overlapping by only 80 writes/s); 17 of 19 steps ran with the memory compressor over the 4 GB gate, so this slot can neither call that a regression nor rule one out, and it leaves too few unflagged runs to compare flagged against unflagged. The full slot's runs are in `results/fillbench/2026-12-07T1300Z/`. An earlier slot that day, cut short at 2 runs when the Mac lost AC power, agrees (0.63x to 0.71x, `results/fillbench/2026-12-07T0027Z/`).

After (Dec 15): an inline-key memtable node, A/B tested against the build before it on 3 Linux runners (both run orders, 4 rounds each), made this engine's fillrandom 1.10x to 1.15x and fillseq 1.09x to 1.15x as fast, with the gain in the memtable inserts
([outcome](results/fillbench/2026-12-15-inline-key-fill/outcome.md)).
Those runs did not include RocksDB, so the ratios to RocksDB above stay
the Dec 7 figures, from before that change. The Dec 7 laptop benchmark
has not been rerun. The later fill comparisons with RocksDB, on runners
(Dec 10 and Dec 14, [docs/fillbench.md](docs/fillbench.md)), are also
from before that change, and on fillrandom they disagree by CPU type. Dec 16 note: those runner comparisons built RocksDB with software CRC32C; the runner figures in the table at the top come from a later run on main, with this change and the spin handoff, and RocksDB built with hardware CRC32C ([audit](docs/rocksdb-build-audit.md)).

After (Dec 16): the group-commit handoff now spins for up to 50 µs before it parks. A/B tested against the build before it on 3 Linux runners (both run orders; each range is of medians per order, of 2 rounds each for the fills and 3 for the reads runs), it made this engine's fillrandom 1.44x to 1.67x and fillseq 1.47x to 1.93x as fast. On 3 more runners with reads mixed in, YCSB A ran 1.11x to 1.28x and YCSB B 1.01x to 1.11x as fast, with read p99 at 0.72x to 0.77x and 0.54x to 0.95x of before. The cost is CPU. With synced writes (an fsync per write group), CPU per write rose to 3.04x to 3.27x, because nearly every follower spins its whole 50 µs while the fsync runs and then parks; synced writes/s were 0.98x to 1.25x. Unsynced, spinning keeps more of the cores busy. RocksDB was not part of these runs ([fill
outcome](results/fillbench/2026-12-16-spin-handoff/outcome.md), [reads
and synced
writes](results/fillbench/2026-12-16-spin-handoff/outcome-reads.md)). Since then (Dec 16), a synced follower parks at once instead of spinning, while the next leader still spins for the writer lock. On 3 more runners (6 rounds, every order of this build, the spinning one and the one before it), CPU per synced write fell to 0.46x to 0.61x of the spinning build's, still 1.27x to 1.44x the build before the spin, and unsynced fills of 1000 B values did not change (the published 100 B fill was not rerun). The cost: on the Xeon 6975P-C, synced writes/s fell to 0.80x to 0.94x of the spinning build's in all 6 rounds, giving back most of the spin's synced gain there. The merge rule, fixed before the run, did not catch it, because that job's noise floor was 38.8%, set by outliers in the unsynced fillseq cell ([sync-skip outcome](results/fillbench/2026-12-16-sync-skip/outcome.md)). Since Dec 29 that leader spins without yielding between its checks of the writer lock (followers still yield), which made unsynced fillrandom faster at the cost of smaller write groups (see the 500k row, PR 201); synced writes were not rerun with it.

## Benchmark slot of Dec 4: columnar, backup, compaction, TPC-C

These steps ran in a benchmark slot with the other sessions on this laptop
holding off timed work. Each step has a record of the machine before and
after it in `results/slot/`. Four records list a foreign process:
another agent session's process (1.4 GB, 5.2% CPU) before the columnar
load and again after the TPC-C attempt, a system indexing process at 59% CPU right after
the statistics query step, and a command of this session's own at 99.6% CPU
after the RocksDB compaction run (stopped then). Nor was the machine
fully quiet: 15 of the 19 steps started with the one-minute load above
2.5, the quiet gate; the worst were backup run 1 (8.73) and the DuckDB
queries (7.76). Each record now carries `quiet_gate_met`. Records from an
earlier columnar attempt that overlapped another session's test are kept
in `results/slot/contended/` and not used.

### Columnar ticks against DuckDB

The same 1B synthetic tick rows over 64 symbols were loaded into the
engine's columnar chunks and into DuckDB, and five aggregate queries were
timed five times each after a warm-up (medians, `results/columnar/`). Both
systems returned the same answer to every query. Four of the five are faster here, at 0.09x to 0.76x of DuckDB's time; q1 is answered from
per-chunk statistics without decoding a row. DuckDB's shell timer reports
whole milliseconds, so its small times are coarse.

In that slot q4 (count and sum of size per symbol over every row) took 3007 ms against DuckDB's 364 ms, 8.26x, and missed the 1.5x target. Every
chunk was answered from its statistics there too, but the statistics sat in
the header of each chunk's value and the scan returned whole values, so the
query still read all 10.5 GB of chunks.

The statistics now have their own key (`docs/columnar.md`), and the queries
were timed again on Dec 8 over the same rows (`results/columnar/2026-12-08/`,
five runs each, medians). q4 takes 2.1 ms, and 3.0 ms in a second pass, against DuckDB's 445 ms: all 61,056 chunks are answered from their statistics and no row is decoded. This is a query the store already holds
the answer to, not a faster scan: the sums were written with the chunks.
With statistics off, so that every row is decoded, q4 takes 3178 ms, 7.15x DuckDB's time. So on Dec 8 q4 met the 1.5x target as the query is asked, and the scan under it missed it (on Dec 24, with statistics off, q4 met it through a covering column, below). The other four queries are at 0.01x to 0.68x of DuckDB's time over the two passes.

The Dec 8 steps were not quiet. The first statistics pass started at a
one-minute load of 5.45, right after the 41 s load step, and the second at
7.34, right after DuckDB's run. A process of a desktop app (category other: the
log cuts its path short) was using 38% of a core before the
first pass and 70% before the second.

**The scan under q4, again (Dec 24).** One more attempt, the prediction pushed before the run (`results/columnar/2026-12-24-size-scan/`). Each chunk's sizes are now also written under a key of their own, and q4 with statistics off reads those: no statistics key is read, every size is decoded (1,000,000,000 rows, from 61,056 size columns), and no chunk value is read. On a quiet laptop under a HARD lock, every quiet gate met, the engine's two passes took 182.6 and 141.6 ms and DuckDB's two 413 and 367 ms, so the scan is at 0.50x of DuckDB's time in the pairing least kind to it, inside the 1.5x target, and 17x faster than Dec 8's 3178 ms. All five queries returned Dec 8's answers in every step. What it costs and where it stops: the sizes are stored twice, 1.58 more bytes a row (12.08 on disk against 10.49; DuckDB's file is 7.56); only the size column has a copy, and it serves one projection, count and volume, which is q4's: no other benchmark query gains, and q1 with statistics off still decodes whole chunks, 196.6 and 200.1 ms against DuckDB's 13 and 12 ms; a window query for count and volume uses the copies too (tested, not timed); and when this was measured a torn log write could leave a size column without its chunk, which the scan reported as an error, because a batch was not all-or-nothing against a cut log (a limit of main, found here; fixed in [PR 197](https://github.com/Savi-Swar/storage-engine/pull/197), after which the test that pinned the limit requires whole writes at every cut). Five of six predictions held; DuckDB's second pass was faster than predicted (`outcome.md` in that directory). The DuckDB steps were started from an agent session's shell, so its q4 was timed again afterwards with that session's variables removed and with them set: 393.5 ms and 394 ms, no difference.

The engine's chunks take 10.49 bytes per row (no compression), DuckDB's file 7.56. DuckDB's load time is not reported: that step grew swap by
1,918 MB, over the slot's 1 GB limit. DuckDB's queries ran right after
its load, starting at a one-minute load of 7.76, three times the quiet
gate; this engine's query steps started at 4.09 and 3.39. Both ran in a
noisy window, so the ratios stand with that caveat and the absolute times
are likely high for both.

### Backup and restore

Three runs on a 3B-row engine directory of 29.3 GiB in 470 files, about
twice RAM, on the laptop's SSD. The first started at a one-minute load of
8.73 with 5.4 GiB of swap in use, far from quiet, so it is not used; its
record is kept in `results/backup/excluded/`. The other two: backup at 334 and 297 MiB/s, restore at 323 and 337 MiB/s, writers paused for 118 and 115 ms. Projected to 1 TiB, a backup would take 53 and 59 minutes, over the 30-minute target; these are projections, not a 1 TiB run, so the roadmap row stays not measured. Of these two only the last started inside
the quiet gate (2.44); the other started at 3.06. Dropping run 1 also drops the only run whose projection was under the target (594 MiB/s, 29.5 minutes projected). The
rule used: a timed run that started above three times the quiet gate is
dropped when quieter repeats exist; a comparison whose two sides ran in
the same noisy window, as with DuckDB below, is kept with that caveat. Backup throughput fell run by run (594, 334, 297 MiB/s) while each run wrote about 63 GB to the same SSD; restore's did not (503, 323, 337 MiB/s), so it rose between the two runs used. Sustained writes slowing the SSD may explain backup's fall; that
was not measured on its own. A 1 TB run was not
done: the laptop cannot hold the data and two copies.

### Compaction study

RocksDB ran with its statistics on in these runs except the last one below, which ran it both ways ([note](#rocksdb-ran-with-statistics-on)).

Write and space amplification with 1 or 4 compaction threads and
round-robin or min-overlap file picking, three runs each, against RocksDB
(`results/compaction/ycsb.jsonl`). On workload A, 4 compaction threads give write amplification 4.02 against RocksDB's 3.37 (1.19x, medians of three) with either file picker, and space amplification 1.27 against 1.20: inside the 20% target, narrowly. Min-overlap picking makes the result steadier, not lower: one of the three round-robin runs reached 4.33 (1.29x) with space amplification 2.10. One thread with min-overlap is at 4.04 (1.20x), on the edge; the default, 1 thread with round-robin, is at 4.16 (1.24x), outside it. On the load phase 4 threads with min-overlap write 3.00
against RocksDB's 3.26. Workload F was not part of the study. Both engines loaded about half as fast as on Dec 3 (RocksDB's load 160k writes/s against 285k), and in A's run phase RocksDB ran at 0.77x and this engine's default at 0.68x of their Dec 3 rates, consistent with the SSD slowdown above, so the study's
throughput is not compared with the Dec 3 pass. RocksDB ran with its statistics on in both
([note](#rocksdb-ran-with-statistics-on)).

Since Dec 24 the default file pick is min-overlap
([why](docs/amplification.md#the-default-becomes-min-overlap-dec-24)); every
figure in this README from before that date that says "the default" ran
round-robin. The switch was made for the amplification target: one thread
with min-overlap is the configuration inside 1.20x of RocksDB in every Dec 23
run. It was not made by the rule fixed on Dec 10 (min-overlap's write
amplification below 0.95x round-robin's on A and F, in both passes and both
orders). The Dec 23 pairs do not meet it either: at 1,000,000 operations 11 of 12 pairs are below 0.95x (median 0.878x, the twelfth at 0.977x), at 10,000,000 5 of 12 (median 0.974x), and min-overlap ran first in only 2 of the 12, so both orders were not tested. Nothing here claims that min-overlap writes less or runs
faster than round-robin at 10,000,000 operations.

On Dec 24 the amplification target was scored again on this code as it stood before PR 194's batched memtable inserts, all four configurations against RocksDB in 12 jobs. One thread with min-overlap is inside 1.20x in all 24 of its write ratios (0.964x to 1.063x) and all 24 of its space ratios. Round-robin is not: at 10,000,000 operations 4 of its 24 write ratios are above 1.20x (up to 1.257x), all in runs that stalled writers under 100 times, so the target stays not met. At 1,000,000 operations no configuration has a write ratio above 1.20x (largest 1.181x)
([outcome](results/amp-20/2026-12-24-retry/outcome.md)).

On Dec 8 the study was repeated on a GitHub Linux runner with workload F
added, before and after a change to the flush: it now leaves out a version
that a newer version in the same memtable hides, as compaction does. Every
configuration ran on both builds back to back on one runner
([docs/amplification.md](docs/amplification.md)). With a run phase of 10,000,000 operations the flush writes 0.52 of the client's bytes where it wrote 1.01, write amplification fell in all 8 configurations with the two builds' ranges apart, and it is 0.96x to 1.10x RocksDB's. Space amplification is inside the 20% target in 7 of 8 configurations (1.05x to 1.18x) and at 1.22x with the defaults on F, on a reading where RocksDB's own runs span 1.35 to 1.66. With the harness's 1,000,000-operation run phase the flush writes 0.82 of the client's bytes and write amplification is 1.12x to 1.17x RocksDB's by medians, and space amplification is outside the target with 4 threads and round-robin on A (1.28x) and F (1.55x). These are byte counts from two runner jobs, one per run size; their throughput is not a result. Dec 16 note: RocksDB on these runners was built with software CRC32C; these are byte counts, and on Dec 10 a far larger change in RocksDB's speed, its statistics on against off, left them the same to two decimals ([audit](docs/rocksdb-build-audit.md)).

On Dec 10 the study ran again on another runner with main's code, RocksDB with its statistics on and off, and both engines' bytes from the operating system's count. RocksDB's write amplification (2.88 at 10,000,000 operations, 3.37 at 1,000,000) and space amplification (1.33, 1.20) were the same to two decimals with its statistics on and off, so these ratios do not depend on them. This engine's were not the Dec 8 ones: at 10,000,000 operations its write amplification is 1.09x to 1.18x RocksDB's and its space amplification 0.95x to 1.04x, all 8 configurations inside the target. Its compaction wrote more and left less on disk than on Dec 8, and no run stalled a writer. A paired run on one more runner did not separate them by its pre-set rule: the Dec 8 build was within 5% of main on write amplification in every cell, and a code effect of up to 15% on space amplification is not ruled out. Outside that rule, main's code there gave Dec 8's figures (write amplification 2.76 to 3.10, space 1.50 to 1.84, every run stalling), so a runner change alone can produce a move of that size; whether the code also contributes on a stall-free runner like Dec 10's was not measured ([details](docs/amplification.md#the-dec-8-build-against-main-on-one-runner-dec-10)). In 4 of its 72 runs, all with 4 threads and round-robin at 1,000,000 operations, the directory held 831 to 929 MB that the tree's levels do not include, which is not explained yet; it put F with 4 threads and round-robin outside the target at 1,000,000 operations (1.28x write, 1.67x space). The run phase is measured right after its last operation, without a settle, as on Dec 8. A further run measured each run again after a settle (50 runs at 1,000,000 operations, on a third runner): at the end of the run phase 37 of 40 runs of this engine had compactions still running, their outputs on disk but not yet in the tree, and after the settle none had bytes outside the tree. Settled, its space amplification is 0.96x to 1.03x RocksDB's, all 8 configurations inside the target, and its write amplification 1.12x to 1.29x, outside it in 5 of 8, the defaults at 1.29x. Details: [docs/amplification.md](docs/amplification.md#with-rocksdbs-statistics-off-dec-10).

### TPC-C-style workload

Measured in a second HARD slot on Dec 4, at commit eade949: 5 rkv
processes on this laptop, 10 warehouses in 6 shards of 3 replicas each,
32 terminals with no think time, a 10 s warmup and 60 s measured, the
Raft log fsynced. All 3 seeds started at a one-minute load at or under
the 2.5 quiet gate (2.46, 2.50 and 2.05) with no other session's work
running, and recorded the top 10 processes before and after
(`results/slot/tpcc-seed*-2026-12-04T21*`).

New-Order commits per minute: 356, 377 and 418, median 377, about 27x
below the 10k target. Every run passed the consistency check with 0
violations and 0 unknown outcomes, and cluster setup finished every
time. That fits the lost-snapshot resend (`912491c`) as the fix for
the earlier setup failure, but does not prove it: one failed setup
before the fix and three clean ones after is consistent with it, not a
demonstration (that failure's node logs are in
`results/tpcc/failed-2026-12-04/`).

The latencies point at contention, not yet profiled: New-Order's median
is 2.8 to 3.0 s (p99 14 to 16 s) with 185 to 208 conflict retries per
run, and Payment's median is 0.7 s with 123 to 148 retries. Both
update rows every terminal of a warehouse shares (a district's next
order id, a warehouse's year-to-date). This is the baseline the
throughput work starts from.

**fsync on, on a runner (Dec 10).** The same workload on one 4-vCPU
GitHub runner at main `eecc3d2`, fsync on and off alternating
(`results/tpcc/2026-12-09-runner-fsync/`, Actions run 48469969385, the
prediction pushed before the run): with the Raft log fsynced, 24,039,
23,679 and 24,035 tpmC-equivalent, median 24,035, 2.4x the target; with
it off, 34,094 to 35,974. One terminal: 5,150 fsynced and 14,698 not.
Every run passed the consistency check with 0 violations, 0 unknown
outcomes and no transaction given up. That runner's disk completes a
4 KiB append and fsync in 0.26 ms at the median; the laptop's full
cache flush allows 228 to 274 a second for the whole disk, which is why the laptop commits 626 to 669 on this workload with fsync on (Dec 8, at `834deca`, an earlier commit than the runner's). The prediction put the median
at 2,000 to 20,000 and was too low (`outcome.md` in that directory).

**A shared cache flush, on the laptop (Dec 24).** One more attempt at
the laptop figure, the prediction pushed before the run
(`results/tpcc/2026-12-24-laptop-shared-flush/`). With `--shared-flush`
each Raft log calls plain `fsync` on its own file and then waits for one
full flush shared by all 5 processes, so one flush covers every log
that was waiting; the commit index is also written without a sync of
its own. One pass on a quiet laptop under a HARD lock, every quiet gate
met, alternating with main `a70ddcd`: main 533, 554 and 696
tpmC-equivalent, the change 3,604, 3,618 and 6,424. Median against
median that is 6.5 times main (3,618 against 554). The median, 3,618, is
2.8x short of the 10k target, so the row stays missed on the laptop, as predicted. All six
runs passed the consistency check with 0 violations and 0 unknown
outcomes. The third seed is flagged as unexplained: its drive completed
441 full flushes a second against 261 in the other two, and main's third
seed was also its highest. The raw host records show display and desktop
UI processes busy from just before both third-seed runs and in no earlier
record, which fits the display waking; a probe minutes after the run did
not show the faster drive, so that is not shown to be the cause. **No power was cut**: the option relies on
a full flush on one file making durable what `fsync` already handed the
same drive from the other files, which Apple documents and this does not
test, and it is off by default. Two of the five predictions missed,
both upward (`outcome.md` in that directory).

## Tick-stream ingest

`cargo run --release --bin tickload -- --source <LOBSTER message csv> --rows 100000000 --symbols 64 --compression lz4`
replays the exchange engine's real order-book day (269,748 NASDAQ messages
for one symbol) for as many synthetic symbols and days as the row count
needs, under an order-preserving time-series key (`ts/` + symbol + sign-
flipped timestamp + sequence, 19 bytes) with a 22-byte packed value. It
reports rows/s, bytes per row on disk after compaction, compression ratio
against the 41-byte logical row, write amplification, one symbol's full
range-scan time, and the load average before and after, as JSON in
`results/tickload/`.

Measured on Dec 3 US Eastern, Dec 4 UTC (Apple M4, 64 symbols, LZ4, four threads; the 1-minute
load average recorded with each run was 2.4 to 3.9, so not a quiet
machine):

| Rows | Runs | Rows/s | B/row on disk | Compression | Write amp | One symbol's full scan |
|---|---|---|---|---|---|---|
| 100M | 3 | 2.73M median (2.60M to 2.82M) | 25.5 | 1.61x | 3.47 to 3.48 | 1,562,500 rows in 0.162 to 0.166 s |
| 1B | 1 | 868k | 25.5 | 1.61x | 5.72 | 15,625,000 rows in 1.64 s |

Every symbol replays the same day, so the data is one pattern repeated
many times; real multi-symbol data would likely compress less than 1.61x.
Bytes per row do not change with size. The ingest rate does: at 1B rows it is a third of the 100M rate, because write amplification rises from 3.5 to 5.8 as the tree grows deeper levels, and compaction, not the WAL,
is the bound. The 1B figure is a single run with no noise floor; the
100M spread is 8.3%.

A 200k-row smoke on the real day (`results/evidence/tickload/`) gave
25.2 B/row with LZ4 (1.62x) and write amplification 2.3. Those
numbers only show the tool works.

## SQL subset

`src/sql/` puts a small SQL dialect on the engine. Rows live under
`t/<table id>/<primary key>` and index entries under
`i/<index id>/<columns>/<primary key>`, in an order-preserving encoding,
so a range predicate on a key is a range scan on the engine. A
hand-written parser feeds a planner that picks a point lookup, a key or
index range, or a full scan. Pull-based operators then filter, join
through index probes, group, sort and limit. Every statement runs in one
MVCC transaction, and `BEGIN`/`COMMIT` spans several.

```bash
cargo run --release --bin sql -- --dir /tmp/sqldb -e "CREATE TABLE trades (sym TEXT, ts TIMESTAMP, px FLOAT, qty INT, PRIMARY KEY (sym, ts))"
cargo run --release --bin sql -- --dir /tmp/sqldb -e "INSERT INTO trades VALUES ('AMZN', 1, 220.0, 5), ('AMZN', 2, 220.5, 10), ('AAPL', 1, 190.0, 7)"
cargo run --release --bin sql -- --dir /tmp/sqldb -e "SELECT sym, COUNT(*), AVG(px) FROM trades WHERE sym >= 'AM' GROUP BY sym"
```

`tests/sql.rs` checks every clause, NULL logic, joins, index maintenance,
transaction isolation and conflicts, reopen, and runs 1,500 random
statements against the engine and an in-memory model of the same table,
comparing every query. Planner unit tests pin the access path chosen for
each predicate shape and the join operator chosen for each shape of `ON`. There are no performance numbers for this layer
yet. The columnar time-series path in `docs/sql.md` is not built. Scope
and deviations are listed there.

## Snapshots and transactions

Every version of a key is already stored as `key || sequence`, so MVCC is
a watermark and a rule: writers publish `visible_seq` only after a whole
batch is in the memtable (readers never see half a batch), `Db::snapshot()`
pins a sequence that compaction respects until the handle is dropped, and
`Db::begin()` gives an optimistic transaction that reads at its snapshot,
buffers writes, and validates at commit under one lock (write set under
snapshot isolation; read set and scanned ranges too with
`TxnOptions { serializable: true }`). The loser of a conflict gets
`Error::Conflict` and retries. Details and the test list in
[docs/mvcc.md](docs/mvcc.md).

**Correction (2026-12-24): batches and a torn log write.** This README
listed "atomic batches", and `Db::write_batch` says it applies its puts
and deletes atomically. What was true until
[PR 197](https://github.com/Savi-Swar/storage-engine/pull/197): a batch
was atomic for readers. It was not atomic against a torn log write. The
log holds one checksummed record a key and recovery replayed every whole
record, so a log cut between two records of a batch brought back the
first part of the batch and not the rest. Power loss can cut a log
there, and so can a disk that fills part-way. So can a kill: on Linux a
killed process can leave one `write(2)` partly written (seen with a
large write in that PR's review; not seen on macOS), so "a kill cannot
tear a write", which this correction first said, is wrong too. No test
cut a log there; it was found on
Dec 24 by a test of the tick store's size column, then shown on the plain
API with a two-put batch. Since that PR every record of a batch except
its last carries a "more follows" flag, and recovery drops a batch whose
last record the log does not hold: `tests/wal_batch_atomic.rs` cuts a
live database's log at every byte of a batch and finds all of it or none.
Single puts are written as before and older logs replay unchanged. No
power was cut and no process was killed inside a write in any test here;
the tests cut a copy of the log.

## Replicated key-value store

`src/raft/` is a Raft core in the etcd shape: a pure state machine with no
I/O that the owner drives through `Ready`/`advance`. It has pre-vote,
check-quorum, pipelined replication with term-based conflict hints,
ReadIndex reads (served by the leader or forwarded by followers), leader
transfer, snapshots, and single-server membership changes. The durable
log (`FileStorage`) is one checksummed append-only file rewritten from
the latest snapshot.

`src/replicated/` puts the LSM engine behind that core as a server over
TCP, with a blocking client and the `rkv` CLI:

```bash
cargo run --release --bin rkv -- server --id 1 --dir /tmp/rkv1 --peer 1=127.0.0.1:7001 --peer 2=127.0.0.1:7002 --peer 3=127.0.0.1:7003
# ... same for ids 2 and 3, then:
cargo run --release --bin rkv -- put --addr 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 k v
cargo run --release --bin rkv -- get --addr 127.0.0.1:7002 k
```

What is checked:

- `tests/raft_sim.rs`: a seeded virtual-time simulator with message drop,
  duplication, delay, partitions, crash and restart from storage, pauses
  and clock skew. Every step checks election safety, state-machine safety
  and log matching; every run ends with a linearizability check of the
  full client history (`src/linearizability.rs`, Wing-Gong with
  memoisation). 40 three-node and 21 five-node seeds of 1,500 steps run in
  `cargo test`. The ignored 2,500-seed sweep (run Dec 3, before PR 191 changed the election seed on Dec 24; 2,000 steps each; 2,000 three-node and
  500 five-node seeds) ran clean: 0 violations over
  10,555 partitions, 8,983 crashes, 10,530 elections and 706,940
  completed operations, in 100.5 s; 78,997 more operations timed out
  under faults (timed-out writes stay in the checked history as possibly
  applied, timed-out reads are dropped). The record
  (`results/evidence/raft-sweep.jsonl`) has the load average before and
  after but no commit hash or timestamp. Half of the simulated reads go through followers, which
  is how two forwarding bugs were found.
- `tests/cluster.rs`: three real servers on localhost TCP. Writes and
  linearizable reads through the client, reads through a follower, leader
  stopped mid-stream with every acknowledged write still readable (first write after the stop, measured Dec 3, before PR 191: median 120 ms, 65 to 592 ms over 10 runs, asserted under
  2 s, in `results/evidence/summary.json`), all nodes restarted from
  disk, and a node that fell behind the compacted log caught up by
  snapshot install. Writes are exactly-once: a write retried after its
  acknowledgement was lost is skipped on every replica, including one
  restored from a snapshot and after a full restart (client sessions,
  `docs/raft.md`); `tests/rebalance.rs` checks the same across a split
  and a merge.

- `jepsen` binary (`cargo run --bin jepsen -- --duration 60`): real `rkv`
  processes, real clients, `kill -9` and restart, `SIGSTOP`/`SIGCONT`,
  symmetric partitions and disk stalls injected through a chaos endpoint
  (no root needed), final-state agreement across nodes, and the same
  linearizability check over the whole history. Writes a JSON report with
  the load average before and after. The committed 12 s run
  (`results/evidence/jepsen/`, the same one CI runs on every push) had
  703 writes and 704 reads acknowledged, 0 unresponded and 10 nemesis
  events, and was linearizable with all nodes agreeing on the final state.
  A run with fewer completed operations than `--min-ops` (default 10 per
  second) or with no nemesis event exits non-zero instead of passing.
  A 10-hour campaign of it on GitHub's runners (run 47437751803, on code
  from before the snapshot-install fix) ran 60 chunks with 11,369 injected
  faults (22,738 nemesis events, recoveries included): every chunk was
  linearizable, none failed or was undecided, and no job died
  (`results/evidence/campaigns/linear/`). Read that as weaker evidence
  against stale reads than it sounds: its clients follow the leader, so
  almost every read went to the current leader. A deliberately planted
  stale-read bug (a node serving reads from its own state, skipping the
  ReadIndex round) was caught only now and then by runs with clients like
  these, and reliably once a reader was pinned to every node
  (`results/evidence/campaigns/skew/`). Linear campaigns from the
  clock-skew work on run with those pinned readers.
  A 10-hour learner campaign (run 47623620255, on main after PR 42), every
  chunk under `--nemesis learner --no-check-quorum`, ran 64 chunks with
  9,188 isolations of the leader together with a learner (36,752 nemesis
  events, counting the learner's adds, removes and the heals): every chunk
  was linearizable, none failed or was undecided, and the node check found
  no node down in any chunk. Its negative-control chunk, the same chunk on
  the `RKV_BREAK=learner-read-quorum` build, came out not linearizable, as
  the campaign requires (`results/evidence/campaigns/learner-10h/`).
  Its per-action counts come from the run's artifacts, which predate the
  per-chunk nemesis log lines, and were not rechecked from the public job
  logs; only the totals were.
- **A 10-hour campaign under clock skew** (run 48375940538, on main at
  `bddd6ef`) ran 60 chunks with readers pinned to every node and
  `--nemesis kill,pause,partition,stall,skew`. It injected 10,978
  faults (19,733 nemesis events): 2,249 kills, 2,140 pauses, 2,196
  partitions, 2,170 disk stalls and 2,223 wall-clock steps. Each step
  set one node's clock to a new offset from -600 to +600 s (530 of them
  back to 0, true time), inside the process, with no drift. Every chunk was linearizable, none failed or
  was undecided, and no job died. Its negative-control chunk ran the
  same flags on the `RKV_BREAK=local-reads` build, whose nodes serve
  reads with no ReadIndex round. That bug fired at least 2,097,152 times
  on followers, and the chunk came out not linearizable, as the campaign
  requires (`results/evidence/campaigns/linear-skew-10h/`). The skew
  touches only the wall clock: request ids, the timestamp oracle and
  lock expiry read it, among others (the addendum lists every reader,
  the Raft election seed's jitter included), while Raft's timers use the
  monotonic clock. So
  in linear mode, this campaign tests that reads stay linearizable while
  the wall clocks disagree. It makes no claim about the replica
  incarnation, which also reads the wall clock: no chunk re-created a
  replica (`results/evidence/campaigns/skew/prediction-addendum.md`).

### Range sharding

A node hosts one server per shard; shard `s` of a node with base address
`host:port` listens on `port + s` and lives in `<dir>/shard-<s>`. A split
is a log entry on the shard being split: every replica flushes, hard-links
its SSTables into the new shard's directory, writes two MANIFESTs with the
two key ranges, and starts a server for the new shard, so no data moves
and the shared blocks are rewritten apart by bounded compaction. The shard
map is a JSON file the admin owns; clients route by key and learn new
shards from `WrongShard` replies, so a client with a stale map still gets
to the right place.

**Correction, 2026-12-13 (PR 125).** Until PR 125 the sentence above did
not hold for every stale map, and a split under load could lose an
acknowledged write and return wrong reads. Three cases:
- **A write logged behind a split.** The leader checked a put's key
  against its bounds when it admitted the put. If a split was already in
  the log but not applied yet, the put was applied after the split, the
  engine refused the key as outside the shard, and the client was still
  told the write succeeded. The write was lost. Merges had a check for
  this at apply time (the "0 acknowledged writes lost" above is the merge
  test's result); splits did not.
- **A client two splits behind.** Learning one split could leave a hole in
  its map, a range no shard covered. A get or put for a key in the hole
  was refused ("key not covered by the shard map"). A scan stopped at the
  hole and returned the rows before it as if they were all.
- **A read admitted before a split and served after it.** A replica
  checked a read's keys against its bounds only when it admitted the read.
  A split that applied before the read was served made a get answer
  "absent" for a key the new shard held.
Until the split campaign below, no linearizability campaign in the
results table split a shard during a run, so none covered any of these. PR 125 fixes all three
and adds tests that fail without each fix. It also adds a `split` nemesis
to `jepsen`.

The first campaign under that nemesis (run 49190855190, on main after PR
126) ran 36 chunks of 600 s with 760 splits and 742 merges under kills,
pauses, partitions and disk stalls. Every chunk was linearizable by the
search, the zone test and the oracle, none was undecided, and the negative
control was caught. The campaign still failed: its node check left 12 chunks
out, so 4 of the 6 planned hours count. No node died: the run's own samples
show the check had the start of each chunk's load several seconds early
(`results/evidence/campaigns/split/outcome.md`). The chunks stay left out.

The second run (49233649272, on main after PR 127) is the same campaign with
each chunk's start recorded: 36 chunks and 6 h of load, 785 splits and 764
merges, every chunk linearizable by the three checks, none undecided, none
left out, and the negative control caught. It also measures the first run's
error: the old estimate of the start was 3.3 to 9.2 s early, and the check
as it was would have flagged 17 of these chunks, none of which has a node missing outside a kill window once the reported start is used and each window edge is allowed 0.6 s; with no allowance, 7 samples have a node missing outside a window.

```bash
cargo run --release --bin rkv -- server --id 1 --dir /tmp/rkv1 --peer 1=127.0.0.1:7100 --peer 2=127.0.0.1:7200 --peer 3=127.0.0.1:7300
# ... ids 2 and 3 likewise, then:
cargo run --release --bin rkv -- init-map --node 1=127.0.0.1:7100 --node 2=127.0.0.1:7200 --node 3=127.0.0.1:7300 --out shards.json
cargo run --release --bin rkv -- split --map shards.json m        # [,m) stays shard 0, [m,) becomes shard 1 on ports 7101/7201/7301
cargo run --release --bin rkv -- scan --map shards.json --limit 10   # ordered across shards
```

`tests/sharded.rs` runs three nodes through two splits under writes, a
client that keeps a stale map, scans that cross shard boundaries, a full
restart with all shards reopened, and a replica that was down for the
split and rebuilds the child shard from the leaders' snapshots.

Membership and placement run from outside the cluster, through `Admin`
and the matching `rkv` commands:

```bash
cargo run --release --bin rkv -- server --id 4 --dir /tmp/rkv4 --join --peer 1=127.0.0.1:7100 --peer 2=127.0.0.1:7200 --peer 3=127.0.0.1:7300 --peer 4=127.0.0.1:7400
cargo run --release --bin rkv -- add-node --map shards.json 4=127.0.0.1:7400
cargo run --release --bin rkv -- rebalance --map shards.json      # learner -> catch up -> voter -> leader off source -> remove -> retire
cargo run --release --bin rkv -- split-large --map shards.json --max-bytes 67108864
cargo run --release --bin rkv -- merge --map shards.json 0        # fold shard 0's right neighbour into it
cargo run --release --bin rkv -- status --map shards.json
cargo run --release --bin rkv -- rebalance --map shards.json --watch 10   # automatic: split, merge, rebalance every 10 s
```

The same commands take `--meta HOST:PORT,...` instead of `--map`, to keep
the map in the meta group (a three-replica Raft group, `rkv meta-server`).
Every map change is then a compare-and-set from the epoch just read. A
split, merge or move is claimed in the map before it touches the cluster,
so two admins at once make one change at a time; the one that loses
re-reads and redoes its step or refuses it (`docs/sharding.md`):

```bash
M=127.0.0.1:7900,127.0.0.1:7910,127.0.0.1:7920   # rkv meta-server --id 1..3 --peer 1=127.0.0.1:7900 ...
cargo run --release --bin rkv -- init-map --meta $M --node 1=127.0.0.1:7100 --node 2=127.0.0.1:7200 --node 3=127.0.0.1:7300
cargo run --release --bin rkv -- split --meta $M m
cargo run --release --bin rkv -- rebalance --meta $M
cargo run --release --bin rkv -- resume --meta $M      # finish a change an admin left pending
cargo run --release --bin rkv -- get --meta $M key     # put, del and scan likewise
```

A client can take its map from the meta group as well
(`ShardedClient::connect`, and the CLI's `get`, `put`, `del` and `scan
--meta`). It fetches the map when it starts and again when a shard's
reply says the map is stale, never takes a map with a lower epoch, and
keeps serving from the map it holds while the meta group is down
(`tests/meta_client.rs`; the rule is in `docs/sharding.md`).

`tests/rebalance.rs` covers three scenarios:
- **Join and rebalance.** Four nodes; split by size and by key into three
  shards; node 4 joins empty and `rebalance` moves two replicas onto it.
  Then node 4 serves scans, a client still holding the original one-shard
  map reads everything, a full restart reopens exactly the right replicas,
  and one automatic round merges two shards whose replica sets differ.
- **Merge under writes.** Two shards merge while a writer keeps writing
  across both halves. Every acknowledged write is read back afterwards.
  The test writes 300 keys and checks correctness, not speed.
- **Merge edge cases.**
  - Rows deleted in the right shard after the split stay deleted. The
    left shard purges the stale hard-linked copy of the range before
    absorbing it; with background compaction off, the test fails without
    the purge.
  - A frozen shard refuses reads as well as writes.
  - A merge interrupted after the freeze resumes.
  - An admin holding the pre-merge map recognises the merge as done.
  - `Retire` refuses a live leader.
  - Shard ids are never reused.

`scripts/rkv-smoke.sh` runs the same flow as real processes through the
CLI in CI, and checks that every replica of a shard agrees on its voters.
That check found a membership bug the in-process tests missed.

Deviations from the design are listed in `docs/sharding.md`:
- the admin assigns shard ids, from a map file or the meta group;
  `ShardedClient` can fetch its map from the meta group, but data
  requests still carry no epoch;
- the address convention;
- merge copies rows through the left shard's log instead of hard-linking
  files, because after a rebalance the two groups no longer share a
  replica set.

Known limits of this layer:
- Snapshots are a full key-value dump. An engine checkpoint with
  hard-linked SSTables is still to do.
- The placement driver is a client-side tool, not a task inside a meta
  group.
- A move or merge interrupted halfway is finished by running it again,
  not automatically.
- Nothing here has been measured at the 10-node, 5M writes/s target.
- Backpressure is two fixed bounds, not tuned to the hardware. A replica
  queues at most 4,096 client requests, and a leader holds at most 4,096
  client writes waiting to commit; past either, a request is answered
  `Overloaded` with nothing logged, and the client retries. Under
  200,000 pipelined puts at production settings, in 16 rounds of the
  final build on 8 runners, the leader kept its leadership in 15 (main:
  1 of 16) and answered every status probe, the slowest in 561 ms; in
  the round it lost its leadership, 2,225 puts were answered `Timeout`.
  The cost is throughput, and it varies by runner: in 4 of 12 pairs of
  adjacent rounds it accepted under 0.7x of main's writes a second
  (0.16x at worst), and in 4 more than main. Most of it is the bound on
  how much a pass applies, which keeps the leader's ticks running:
  without it the branch accepted more writes in 9 of 10 pairs, but kept
  its leader in 9 of 12 rounds
  ([outcome](results/writeflood/2026-12-21-admission/outcome.md)). Gets
  share their read-index rounds, one round per server pass
  ([outcome](results/readflood/2026-12-20-read-batching/outcome.md)).
- A node that missed a split gets the child's replica on the child
  leader's request (`docs/sharding.md`). The first version took one
  leader's `Status` as proof, and a leader deposed while cut off could
  confirm a replica the node had retired, then regain a quorum of its
  stale configuration through that empty, amnesiac replica: two leaders
  and a stale read. Now the node founds only when a majority of the
  leader's voters confirm that leader and term and none reports a later
  term, starts at the highest term reported, and never founds a shard it
  retired (a synced tombstone). The check is still point-in-time, not a
  read index: a node whose disk was wiped after voting has lost its
  tombstone too, and a long-delayed election could slip past its
  confirmation round.

### Cross-shard transactions

`ShardedClient::begin`, `txn_get` and `commit` give snapshot-isolation
transactions over keys on any shards, following Percolator: a timestamp
oracle in the leftmost shard's log, locks and versioned data rows stored next to each
key (so they split and merge with it), and a commit point at the primary
key's commit entry. A reader that meets the lock of a client that died
rolls the transaction forward or back from the primary's state. Design,
row layout and test plan: `docs/txn-2pc.md`.

`tests/txn.rs` runs it on three real nodes and two shards: concurrent
transfers between accounts on both shards while another client reads
snapshot totals, every one of which must equal the starting sum; and a
client killed after prewrite or after committing only the primary.
Making reads ignore locks fails both tests.

`jepsen --txn` runs the same transfers plus read-only audits on real
processes under `kill -9`, `SIGSTOP`, partitions and disk stalls, then
checks the whole history for snapshot isolation (`src/si_check.rs`,
described in `docs/jepsen.md`). Two recorded runs, in
`results/evidence/jepsen-txn/`: 300 s with 94 faults (each followed by its recovery), 1,741 transfers
committed, 895 audits and 12,620 reads checked; and 60 s with a 300 ms
client timeout, so that commits lose their answers (9 did; settled
afterwards at their primary keys, 2 had committed and 7 were rolled
back). Both found 0 anomalies, and every audit saw the starting total. A
third run, 120 s with 68 nemesis events, after prewrites and commits
were batched per shard, committed 673 transfers over 371 audits, also
with 0 anomalies.
The checker's unit tests (`src/si_check.rs`) feed it a lost update, a
read of an aborted write, a fractured read and a read from the future,
and it flags each. Two negative controls (`scripts/negative-controls.sh`, output in
`results/evidence/jepsen-txn/negative-*.json`) run 30 s each against a
server built with one deliberate bug, and the check must fail: with reads
that ignore locks it reported a stale read, and with first-committer-wins
turned off a lost update; the final totals were 792 and 859 instead of
800. Those 0-anomaly results cover only these three runs.

The roadmap metric is 50 hours of this. The first campaign toward it
(GitHub Actions run 47379305915, on main's code at `8dfca14`) ran 29 chunks,
4.83 h of load with 10,916 nemesis events (a fault and its recovery count as two; the faults alone were not counted for this campaign), and one chunk found an anomaly. With
seed 591500001 a transaction read a stale version of a balance whose newer
write was inside its snapshot, and the final total was 814 against 800, 14
too high, which is consistent with a lost update; 592 audits flagged it. The chunk's record is
`results/evidence/jepsen-txn/1796404492.json` and the campaign's summary,
chunk list and log are in `results/evidence/campaigns/txn/`. Two server
defects that can hand a client an old timestamp were found and fixed (PR
14), each with a test that fails without its fix; which one caused this
chunk is not proven (it kept no node logs). Run 47390563045 replayed seed
591500001 on the same code 24 times with node logs kept, and all 24 were
clean: the seed fixes the order of the faults, not their timing, and event
times drifted from the original by a median of 0.23 to 4.89 s per replay
(`results/evidence/repro/txn-591500001.json`). Campaign chunks now keep a
trace ring per replica and upload it with any chunk the checker flags.
The two fixes did not remove it. Run 47432045612 replayed seed 591500001
on main after them 23 times, and 1 replay reproduced it: a stale read of
the same kind, with a final total of 881 against 800 (the summary is in
`results/evidence/repro/`, the report in `results/evidence/jepsen-txn/`).
Its trace rings show a replica that restarted saying it had applied through
entry 21503 although the last entry it had applied was 21480, and that then
refused writes the other replicas applied (excerpt in
`results/evidence/repro/`); a snapshot install cut short by the kill is the
suspected source. The trace fits it, and tests that kill a follower at each step of the install reproduce the mechanism: a follower records an installed snapshot in its Raft log before it rebuilds its engine from it, and a kill between the two left the engine behind while the log said the snapshot was applied, so the entries in between were never applied. A replica now rebuilds its engine from the logged snapshot when it starts and finds it behind (PR 19), and tests kill a follower at each step of the install and during that rebuild. A second fix lets a node that joins later reach a leader it was not told about (PR 20). Run 47520384704 replayed seed 591500001 on main after both 24 times, and all 24 were clean. Against 1 reproduction in 23 replays before the fixes, that is weak evidence on its own; the 50-hour campaign restarts from zero on this code. The replay summary is in
`results/evidence/repro/`.
Not yet done: version garbage collection and batched
timestamps (each one is a log entry today).

The restarted campaign (GitHub Actions run 47528535976, on main's code at
`c468b48`) ran 304 chunks, 50 h of load with 56,408 injected faults (112,816
nemesis events, recoveries included). The checker
found 0 SI violations and no anomalous, failed or undecided chunk, and 0
chunks had a node down outside the nemesis's kill windows (the node check
reads every chunk's resource log). That is 50 hours of this fault mix at
one commit, not a proof of snapshot isolation. The summary, chunk list and
nemesis counts are in `results/evidence/campaigns/txn-50h/`.

Under clock skew, two 10-hour campaigns ran at one commit (`bddd6ef`):
one with the skew nemesis, and one without it as the comparison. The
skewed campaign (run 48428114133) injected 10,950 faults: 2,192 kills,
2,194 pauses, 2,221 partitions, 2,180 disk stalls and 2,163 wall-clock
steps of up to 600 s either way (569 of them back to 0, true time). The plain one (run 48428118208)
injected 11,345. Each ran 60 chunks, with 0 SI violations and no
anomalous, failed or undecided chunk. The skewed campaign's
negative-control chunk ran a timestamp oracle that takes the leader's
clock even when it is behind the last timestamp
(`RKV_BREAK=tso-trusts-clock`). That bug fired at least 16 times, and
the chunk was caught: a transaction committed at a timestamp below its
own start. The prediction was that skew would cost aborts, because a
forward step makes live locks look expired and readers roll them back.
That did not show. The median over chunks of conflicts per committed
transaction was 0.481 with skew and 0.485 without. The harness does not
count lock resolutions, so that part of the prediction is unmeasured.
The two fault mixes differ: about a fifth of the skewed campaign's
faults are clock steps, which stop no process, so it had 8,787 kills,
pauses, partitions and disk stalls against the plain one's 11,345. So
its higher commit count (6,344,104 against 5,386,893) cannot be
credited to skew, and skew may still have moved it either way
(`results/evidence/campaigns/txn-skew-10h/`, `txn-10h/`).

Stale read in the crash tests (CI run 47555405024): one possible cause is
fixed; it is not shown to be this run's cause. In `crash_after_the_log_records_the_snapshot`, a
follower killed mid-install was restarted, reported that it had applied
through the leader's commit index, and then served a key's value from
before the crash. It has not reproduced in 1,200 reruns
(`results/evidence/repro/snapshot-crash-stale-read.json`), and that run's
logs were lost. One way to produce this kind of stale read is now reproduced
and fixed: a replica whose engine failed a write during apply printed the error
and went on, so it missed a write its log had and could serve the value
from before it. With that apply path put back
(`RKV_BREAK=apply-ignores-errors`) and engine write failures injected, 50
of 200 simulator seeds fail, all 50 with a read the linearizability check
rejects; [PR 56](https://github.com/Savi-Swar/storage-engine/pull/56) stops
the replica instead, and the same 200 seeds pass
(`results/sim/2026-12-07-apply-errors/`). The crash test injects no write
failures, so this is not shown to have happened in that run. Other writes of
the same kind: a failed Raft log append, hard-state write or sync also stops
the replica, instead of counting as done, since 2026-12-10
([PR 94](https://github.com/Savi-Swar/storage-engine/pull/94)); a failed
write of the member list still logs an error and goes on; and a WAL write
that fails halfway
leaves a torn record that a restart stops at, dropping the writes after it
(the simulator's injected WAL failure writes nothing, so it cannot show
this; fixed on 2026-12-24 in
[PR 197](https://github.com/Savi-Swar/storage-engine/pull/197): the
writer cuts a failed write back off the file before anything else is
appended, and stops writing if it cannot). Startup and
apply invariants also fail-stop if it recurs: a replica whose engine is
behind the snapshot its log records rebuilds it at start, and refuses to
start only if it can't; reads and status refuse while the engine is behind
the applied index; and a batch that would skip entries stops the process with a message naming both indexes
([PR 35](https://github.com/Savi-Swar/storage-engine/pull/35)).

### Secondary indexes on the sharded store

`IndexedTable` (`src/replicated/index.rs`) adds secondary indexes over the
cross-shard transactions, on the client, with no server change. An index
entry routes by its own key (`x/<table>/<index>/`, then the value and
the primary key, escaped so they sort in value order), so it
usually lives on another shard than its row; the row and every entry it
changes are written in one transaction, so an update that moves a row to
a new value deletes the old entry and writes the new one atomically. A
lookup reads the entries and their rows at one snapshot: a plain scan of
the entries' raw rows finds candidates, and the transactional read decides
which are live, resolving any lock a dead client left. Unique indexes key
the entry by value alone, so first-committer-wins lets only one of two
concurrent inserts of a value commit. `tests/index.rs` runs on three real
nodes with rows and entries on different shards: readers never see a moved
row under both values or neither, concurrent writers of one row lose no
update and leave exactly one entry, racing unique inserts commit once, a
coordinator killed mid-commit is rolled back or forward by readers, and
lookups cross a split inside an index. Index creation on existing data
(backfill) and garbage collection of old entry versions are not built;
lookups are not measured. Design: `docs/secondary-indexes.md`.

### Deterministic simulation

`sim` runs three nodes (each a server, its Raft core and its engine with
the engine's flush and compaction threads) and three real clients as
threads under one seeded scheduler, on a virtual clock and network. It
injects crashes (also at the snapshot-install failpoints), restarts,
pauses, partitions, clock skew, message loss and duplication
(`docs/simulation.md`). The sweep below ran at commit `7f3753a` and is in
`results/sim/2026-12-06/`.

200 seeds were all linearizable, through 396 crashes, 155 of them at
install failpoints, and a seed replays with an identical digest. Two bugs
this project had come back as negative controls, and CI requires each to
be caught: PR 19's snapshot install cut short, caught in 15 of 200 seeds,
and the engine's lost wakeup of Dec 6, caught in 10 of 200 seeds of a
one-engine scenario, the first at seed 8, while with the fix the same 200
pass.

CI found that lost wakeup first, as a 45-minute macOS hang
(`docs/flakes.md`). The simulator was then extended until it could
reproduce it: it reproduces a bug CI found, it did not find it. It
explores interleavings only at its seams, so any other race between two
seams is still invisible to it.

The simulator also injects engine write failures now, and CI requires a third
control to be caught: a replica that ignored a failed engine write during
apply (the crash-test stale read, above).

## How to run

```bash
cargo build --release
cargo test                              # unit, integration, crash-recovery, simulation, cluster
cargo test --release -- --ignored       # 2,500-seed Raft sweep and the long randomized test
cargo run --release --bin ycsb -- --help
```

Every number in this README outside the generated table is either code or
listed in `scripts/readme_numbers.json` with the committed file it comes
from; CI runs `scripts/check_readme_numbers.py` and fails on an unmapped or
mismatched number.

The RocksDB baseline is behind a feature flag so CI does not compile
RocksDB from source:

```bash
cargo run --release --features rocksdb-bench --bin ycsb -- --engine rocksdb --workload a
scripts/bench.sh 3 1000000 1000000 8    # full A-F x {lsm, rocksdb} x 3 runs -> results/<date>/ + this README
```

## Limits

Single process per node; no compression tuning; the YCSB pass above is
noisy (only C's gap is outside run-to-run noise) and its records do not
name the commit they ran.
Until Jan 1, 2027 this engine kept a table open after compaction had deleted
it, up to `max_open_files` tables in each database (1,000 by default), until
the database was closed or newer tables pushed it out. Each one held memory
for its index and filter, a file descriptor and its disk space. PR 214 fixed
it, but every result here from a build of this engine before that fix, each
comparison with RocksDB but the one of Jan 2 included, was measured with it. The disk and space
figures count the files in the database directory and leave these out.
The first comparison with RocksDB on data larger than memory was stopped before any
scored run, because this engine, on a build from before that fix, needed more
memory. With the process limited to 1.5 GiB, a random fill of 72,000,000
records of 100 B took this engine past the limit and the kernel killed it;
RocksDB finished the same fill, peaking at 559 MiB. An earlier try at 1 GiB was
stopped when a fill of 1000 B records reached 870 MiB, against 378 MiB for
RocksDB
([outcome](results/2027-01-01-ltm-fsync-h2h-1536m/prediction.md#outcome)). With
the fix, a fill of the same size under the same limit finished, with its
highest 1 s sample at most 806 MiB
([outcome](results/memory/2027-01-01-table-handle-fix/plan.md#outcome)). That
was another program with other keys, so it is not a comparison with RocksDB's
figure. Each figure is from one run. That comparison stays closed.
[A later one](#a-random-fill-larger-than-memory-against-a-tuned-rocksdb), with the
fix, supersedes it for the random fills. Its questions about fsync, and about YCSB on
data larger than memory, are still open. This engine keeps the index and filter of every open table in memory, so
what it holds still grows with the number of tables.
Row holds are advice kept in the shard leader's memory: a leader change
drops them without telling their owners, who must ask the new leader
again if they want their turn back. Prewrite still decides, so a lost
hold costs conflicts and retries, not correctness ("Row holds" in
`docs/txn-2pc.md`).
Raft elects on log, not on apply, so a replica slow to apply can become a
shard's leader; until it has applied its own term's first entry it answers
writes `Timeout`, a merge's or split's cluster steps included. If that
outlasts the admin's wait, the change fails and stays `pending` in the
shard map; nothing resumes it on its own (`tick` does not), and
`rkv resume --meta` finishes it once the leader has caught up.
The read flood in `tests/slow_disk.rs` asserts the leader runs 0.6 of its
due ticks. Under heavy CPU contention that fails on main as on this code:
with 24 busy loops on one runner, both missed it in 5 of 5 rounds
([outcome](results/writeflood/2026-12-21-admission/outcome.md)). On a
different runner under the same 24 busy loops, the burst test's lowest tick
share was 0.142, a 1.4x margin over its 0.1 floor.
See DESIGN.md sections 10 and 11 and the design notes in `docs/`.

## License

MIT.
