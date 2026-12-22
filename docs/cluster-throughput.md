# Cluster write throughput: the 10-node, 5M writes/s row

The Mar to May roadmap row asks for a 10-node cluster at 5M writes/s
aggregate. This note covers three things: why the row can't be measured as
stated on the infrastructure this project uses, what is measured instead,
and the route to a later multi-machine measurement.

## The arithmetic

At replication factor 3, 5M client writes/s means 15M replica writes/s.
Over 10 nodes, that is about 1.5M per node.

Single-node figures (`results/fillbench/2026-12-22-fill-500k/outcome.md`
and `results/fillbench/2026-12-22-fill-500k-2/closure.md`):

- One node of this engine, with no replication, wrote 322k to 547k 100 B
  records per second.
- That was on a 4-vCPU GitHub runner, with WAL on, no fsync and 8 client
  threads, using the best build tried.

Even with free networking and free consensus, these runners fall about 3x
short of 1.5M per node.

## The infrastructure

Ten nodes need ten machines. The project spends no money and opens no new
accounts. That leaves GitHub-hosted runners, which can't accept inbound
connections. Ten `rkv` processes on one 4-vCPU runner would measure the
runner, not ten nodes.

**The route to a later 3 to 5 node measurement.** search-engine's
shard-hosts harness (search-engine PR 130, `shard_hosts.py`) built a
UDP-punched tunnel across 5 runners in one region, at about 1 ms round
trip, with no extra account. Its cost:

- It needed 5 usable runners in the same region, which took 5 attempts.
- 11 runners in one region (10 nodes and a client) would be far harder,
  since the account runs about 20 concurrent jobs.

It is the route for a 3 to 5 node scaling measurement, not for 10 nodes,
and nothing here builds on it yet.

## What is measured instead (exploratory, unscored)

`clusterload` (`src/bin/clusterload.rs`) does the following on one runner:

- starts 3 `rkv` processes;
- splits the key space into 1, 3, 6 or 12 shards, each replicated on all
  3;
- pipelines puts of 100 B values to every shard's leader, with a bounded
  number in flight per connection;
- counts the `Ok` answers in a fixed window.

The mode matches the single-node rows. With `--no-sync`, the Raft log is
written but not fsynced, and the engine's WAL is written but not fsynced,
as always under `rkv`. Batching is pipelining: the protocol has no batched
put, so many puts in flight on one connection is the batching available.
The server groups them into Raft entries.

Each run records which node led each shard, every answer kind, and each
process's CPU over the window. That answers how replicated throughput on
one 4-vCPU machine changes as shards are added. It does not answer the
row, which stays open as not measured.

## Exploratory results (Dec 22, unscored)

Six jobs, all rc 0, every one counted. They are in
`results/cluster/2026-12-22-explore/`, with `summary.json` written by
`summarize.py` from each job's `runs.jsonl`.

Each job ran the same 32-run grid:

- 1, 3, 6 and 12 shards;
- 1 or 4 connections per shard, with 64 or 512 puts in flight;
- two rounds, the second in reverse order;
- election timeout 50 ticks (500 ms) beside rkv's 15 (150 ms) at 1, 3 and
  12 shards;
- one run each with the Raft log fsynced at 1 and 3 shards.

Every run counts `Ok` answers over a 10 s window after a 2 s warmup.

| Job | Harness | CPU | Runs |
|---|---|---|---|
| 51135050036 | v1 | EPYC 9V45 | 26 |
| 51135094886 | v1 | EPYC 9V45 | 26 |
| 51139921401 | v2 | EPYC 9V45 | 32 |
| 51139969071 | v2 | Xeon 6975P-C | 32 |
| 51142629512 | v3 | EPYC 9V74 | 32 |
| 51142675550 | v3 | EPYC 9V74 | 32 |

**v1's throughput figures are not usable.** Under a saturated CPU, Raft
groups changed leader during runs. The v1 client kept writing to the
deposed leader, which answered `NotLeader` 21.4M and 21.0M times in the two
jobs. v2 sends each worker back to the current leader.

**Ok writes per second, default election timeout:**

| Shards | EPYC 9V45 (v2) | Xeon 6975P-C (v2) | EPYC 9V74 (v3, 2 jobs) |
|---|---|---|---|
| 1 | 15,012 to 19,592 | 19,949 to 24,243 | 13,948 to 18,492 |
| 3 | 31,640 to 38,643 | 40,184 to 45,596 | 28,444 to 35,279 |
| 6 | 44,725 to 51,900 | 53,404 to 64,228 | 36,629 to 47,515 |
| 12 | 52,231 to 66,916 | 66,651 to 82,676 | 40,313 to 59,775 |

All 3 nodes host every shard, so each node applies every write. The highest
single run is 82,960 writes/s, on the Xeon at 12 shards with the 500 ms
election timeout. That is about 83k replica writes per second per node,
against the 1.5M per node the row needs.

**Leader churn.** With the default 150 ms election timeout, shard terms rose
277 to 409 per job, summed over its runs. With 500 ms they rose 0 to 4 per
job. 4 connections at 12 shards went from 70,720 and 74,594 writes/s to
82,086 and 82,960 on the Xeon. On the EPYC 9V45 and 9V74 the ranges
overlap.

**fsync.** Fsyncing the Raft log at 1 shard (one run per job) gave 16,017,
21,576, 10,376 and 14,062 writes/s. Without it, the same configuration gave
15,012 to 16,214 on the 9V45, 20,655 to 22,445 on the Xeon, and 15,182 to
17,021 on the 9V74s.

## Finding: a deposed leader is not silent

The first runs suggested that a deposed leader never answers some puts.
v1's readers waited out a 30 s read timeout ("Resource temporarily
unavailable"), and the branch's CI test failed the same way at `b7f1804`.

**That was the client.** In all 30 v1 rows with such an error, every put
sent was answered (`sent` equals `answered`). The reader took the last
answer, then blocked on the socket before the leg was marked done, and
waited out its timeout.

**The server answers every pending write.** It gives each one a deadline
of 500 ticks (5 s), and `expire()` runs on every tick in every role,
answering a write past its deadline with `Timeout`. A write whose entry
applies is answered `Ok`.

What the runs show:

- v2 and v3 left 0 puts unanswered in all 128 runs.
- v3 drains a cut-short leg for 10 s and would read back any put still
  unanswered.
- The latest answer after a leg was cut short came 481 ms after it stopped
  sending. Late answers were `NotLeader` or `Ok`.

No server change is needed. v3 still logged the same client race, as
374 "broke with N of N answered" messages. The current tool reports a
broken leg only when puts are missing from it.
