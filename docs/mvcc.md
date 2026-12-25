# MVCC and snapshot isolation

Status: single-shard part implemented, December 2026 (`src/txn.rs`,
snapshot plumbing in `src/db.rs`, snapshot-aware compaction in
`src/compaction.rs`, tests in `tests/mvcc.rs`). Cross-shard transactions
are Q3. Deviations from the design below: commit validation runs under a
dedicated `txn_lock`, not the writer lock, so plain puts never wait on a
validating transaction; the compaction rule keeps, per key, the newest
version and every version newer than the oldest live snapshot (the LevelDB
rule), which is a superset of what the snapshots can see and simpler than
the per-boundary RocksDB rule; serializable mode is an option
(`TxnOptions { serializable: true }`) that validates point reads and
re-checks scanned ranges for phantoms at commit.

What the tests cover: a snapshot does not see later writes or deletes and
survives flush and full compaction (and the old versions are reclaimed
once it is dropped); a two-key batch is never seen torn by concurrent
snapshot readers, and (since Dec 24, `tests/wal_batch_atomic.rs`) a batch
whose log write was cut at any byte comes back whole or not at all after
a restart; write-write conflicts abort the second committer; six
threads doing 150 read-increment-write transactions each with retry on
`Conflict` end at exactly 900; write skew commits under SI and is rejected
in serializable mode; a serializable scan aborts on a phantom insert in
its range and commits when the insert is outside it.

## What already exists

Every version of a key is stored as `user_key || seq`, newest first, and a
read already means "newest version with `seq <= snapshot`". Today every
read uses `snapshot = MAX_SEQ` and compaction keeps only the newest version
of each key. MVCC is three changes to that:

1. **Published sequence.** The write path publishes `visible_seq` (an
   atomic) only after a whole write group is in the memtable, and reads use
   `visible_seq` instead of `MAX_SEQ`. A multi-key batch therefore becomes
   visible atomically; readers never see half of it.
2. **Snapshots.** `Db::snapshot()` returns a handle pinning `visible_seq`
   and registers it in a sorted list; `Drop` unregisters. Compaction gets
   the sorted snapshot sequence numbers and keeps, per user key, the newest
   version and additionally the newest version at or below each snapshot
   boundary (the RocksDB rule). A tombstone is dropped only when it is the
   newest version, no snapshot can see an older version, and no deeper
   level may contain the key.
3. **Sequence-aware get.** `get_with_seq(key, snapshot) -> (value, seq)`,
   which the commit check needs.

## Transactions (optimistic, snapshot isolation)

```
let txn = db.begin();            // pins snapshot S
txn.get(k)                       // reads at S, then from its own write set
txn.put(k, v); txn.delete(k)     // buffered in a BTreeMap
txn.commit()                     // see below
```

Commit, under the writer lock (so it is atomic with respect to other
commits):

1. For every key in the write set, read its newest sequence number; if any
   is greater than `S`, another transaction wrote it after our snapshot:
   abort with `Conflict`. This is first-committer-wins and gives snapshot
   isolation (no lost updates, no dirty or non-repeatable reads). Write
   skew is permitted, as SI allows; serializable mode (also check the read
   set) is a flag for later.
2. Append the write set as one WAL group, insert into the memtable with
   consecutive sequence numbers, publish `visible_seq`.

The conflict check is a point lookup per written key; for YCSB-F-style
read-modify-write that is one extra get per commit.

## Garbage collection

Snapshots older than `max_snapshot_age` (default 10 minutes) are released
by the engine and their holders get `SnapshotExpired` on the next read, so
a forgotten snapshot cannot stop compaction from ever dropping versions.
Time-travel reads are out of scope.

## Distributed transactions (Q3)

Percolator-style two-phase commit over shards: the client picks a primary
key, prewrites locks on every shard at start timestamp `ts`, then commits
the primary with commit timestamp `cts` from a timestamp oracle on the
meta group; secondaries are committed asynchronously and lazily resolved
by readers that hit a lock. Timestamps replace per-shard sequence numbers
as the visibility order, so the internal key trailer stays 8 bytes but its
meaning changes to `commit_ts`; the engine does not care. This is why the
trailer is 56 bits of sequence, not 32.

## Targets (Jun to Aug)

Fifty hours of Jepsen-style transactional workload with zero SI anomalies
(checked by Elle-style cycle detection on list-append histories), and a
TPC-C-style load at 10k tpmC-equivalent on five nodes.
