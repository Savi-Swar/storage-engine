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
