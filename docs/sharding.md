# Range sharding

Status: implemented through online split, December 2026. Engine
primitive (`Bounds` in the MANIFEST, `Db::split`, bounds-aware reads,
writes and compaction; `tests/sharding.rs`), and the replicated layer:
`ShardMap`/`ShardDesc` (`src/replicated/shard.rs`), a multi-shard `Node`
that hosts one server per shard (`src/replicated/node.rs`), `Split`
through the shard's Raft log, `WrongShard` redirects, and a `ShardedClient`
that routes by key and fans scans across shards (`tests/sharded.rs`: split
under load, stale-client redirect chain, cross-shard scans, full restart,
and a replica that was down for the split bootstrapping the child from a
snapshot). Merge and rebalancing are designed below and not built.

## What is built, and where it deviates from the design below

- **No meta group yet.** The shard map is a JSON file the admin owns
  (`rkv init-map`, `rkv split --map`, `rkv get --map`); the admin's map
  is also the shard-id authority (`ShardMap::next_shard_id`). Servers do
  not carry the map: each knows its own bounds (from its MANIFEST) and the
  shards that split off from it (`\x00\x00rkv/children`, an engine key
  exempt from bounds). A request for a key outside the bounds gets
  `WrongShard{shard, start, end, addrs}`: the child that owns it if one
  does, else this shard's own descriptor so the client can trim its map.
  A client with a map several splits stale follows the chain; the test
  does this with a two-shard map against a three-shard cluster.
- **Addresses are a convention, not a lookup.** Node `n` has a base
  `host:port`; its replica of shard `s` listens on `port + s`. That is how
  every replica can name the new shard's addresses when it applies a split
  without asking anyone. Leave a port gap above each base, and put bases
  below the OS's ephemeral port range (macOS 49152 and up, Linux 32768
  and up). Otherwise an outgoing peer connection can take a port reserved
  for a future shard, and that shard's server fails to bind. The tests
  first hit this when two clusters ran in one process.
- **Split protocol as designed, steps 1 and 2.** On apply, each replica
  flushes, hard-links into `shard-<id>.tmp/db`, writes both MANIFESTs,
  resets the child's applied marker to 1, gives the child's Raft log a
  snapshot at index 1 and renames the directory; the hosting node then
  starts a server for it. Idempotent and crash-safe: the parent's bounds
  say whether the engine split ran, a half-built `.tmp` is discarded, and
  a child directory that exists is only announced again.
- **The child's index-1 snapshot is a placeholder.** The initial state of
  the new group is identical on every replica by construction (the same
  hard-linked files), so there is nothing to ship. A replica that joins
  the child group empty (it was down for the split and later took the
  parent's snapshot, which carries the children list and creates the child
  directory empty) asks for index 1, the leader finds it compacted, and the
  server replaces the placeholder with a real dump of its engine at that
  moment before sending. Snapshots carry the shard's bounds, so the
  rebuilt engine is bounded correctly.
- **Raft frames carry the shard id** and a server drops frames for another
  shard, so a misconfigured address cannot feed one group's log into
  another's (found the hard way when two test nodes got adjacent base
  ports).
- Not built: split trigger by size (splits are admin-initiated), epochs on
  data requests, merge, rebalancing, cross-shard transactions.

What exists: `Db::split(at, new_dir)` blocks writers, flushes, hard-links
every live SSTable into `new_dir`, writes a MANIFEST there with bounds
`[at, end)` and updates its own to `[start, at)`. Reads and scans clip to
the bounds, writes outside them are refused with `InvalidArgument`, and the
compactor drops the other side's keys. Files that still straddle the bounds
are scheduled for rewrite even when no level is over size (lowest level
first; a bottom-level file is rewritten in place), so the shared blocks are
released without waiting for organic compaction: in the test, 47 KB of
linked tables became 23 KB + 24 KB after one `compact_all` per side.

A **shard** is a half-open user-key range `[start, end)` served by one Raft
group of three (or five) replicas. Every replica of a shard runs one engine
instance in its own directory. The whole key space is covered by a sorted,
non-overlapping list of shards: the **shard map**.

## Shard map

```
ShardMap { epoch: u64, shards: Vec<ShardDesc> }
ShardDesc { id: u64, start: Vec<u8>, end: Vec<u8>, replicas: Vec<(NodeId, Addr)>, leader_hint: Option<NodeId>, epoch: u64 }
```

Stored in a dedicated Raft group (the **meta group**) whose state machine
is a tiny engine with keys `shard/<id>` and `nodes/<id>`. Clients cache the
map; a request to a node that no longer owns the key gets `WrongShard{epoch,
new_desc}` and refreshes. Every data request carries the shard id and the
client's epoch; a stale epoch is rejected before it touches the engine.

## Split

Trigger: a shard exceeds `split_size` (default 256 MiB on disk) or
`split_ops` per second; the split key is the engine's approximate median
(the smallest key of the middle file of the largest level, no scan needed).

Protocol, all through the shard's own Raft log so every replica does the
same thing at the same log position:

1. Leader proposes `Split{at: K, new_id}`.
2. On apply, each replica (a) flushes the memtable, (b) hard-links every
   live SSTable into the new shard's directory, (c) writes two MANIFESTs,
   each with the same files but `bounds = [start, K)` and `bounds = [K,
   end)`, (d) opens the new engine, (e) starts a new Raft group for the new
   shard with the same replica set, initial log empty, term 1.
3. Leader writes both descriptors to the meta group with `epoch + 1`.

No data moves. Reads and compactions in each engine respect `bounds`:
`Version::overlapping` and point lookups clip to the bounds, and the
compactor drops keys outside them, so the shared files are rewritten apart
over time. The engine needs one addition for this: a `bounds` field in the
MANIFEST and a bounds check in compaction output. Hard links mean each
directory unlinks its own name; the shared blocks go away when the last
directory stops referencing them.

## Merge

Adjacent shards with the same replica set and combined size under
`merge_size` (default 64 MiB). Leader of the left shard proposes
`PrepareMerge` on the right shard (which stops accepting writes and reports
its final applied index), then `CommitMerge{right_id, right_files}` on the
left shard. On apply: hard-link the right engine's files into the left
directory, write a MANIFEST with the union of files and `bounds = [left.start,
right.end)`, tear down the right Raft group, update the meta group. A
crash between prepare and commit leaves the right shard frozen; the left
leader retries on recovery.

## Rebalancing

A placement driver (one goroutine-like task on the meta leader) scores
nodes by shard count and bytes, and moves one shard at a time: add the
destination as a learner, wait for catch-up, promote to voter, remove the
source, transfer leadership if the source led. Rate-limited to one move per
node at a time so that the 10-node aggregate write target is not eaten by
rebalancing traffic.

## Client library

`Cluster::connect(meta_addrs)` fetches the map and exposes `put`, `get`,
`delete`, `scan(start, end)`. A scan fans out to every shard in the range in
order and stitches results. Batched writes that span shards are not atomic
until MVCC's two-phase commit (Q3); until then a multi-shard batch is
rejected with `CrossShardWrite`.

## Targets (Mar to May)

Ten nodes, 5M writes/s aggregate (about 500k per node, which is the single-
node Q1 target), split and merge under load with no failed requests beyond
the `WrongShard` retry.
