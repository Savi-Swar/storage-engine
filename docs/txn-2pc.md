# Cross-shard transactions: two-phase commit over Raft groups

Status: implemented (`src/replicated/txn.rs`, `ShardedClient::begin`,
`txn_get`, `commit`) and tested on three real nodes (`tests/txn.rs`) and
under fault injection on real processes (`jepsen --txn`, `docs/jepsen.md`). Roadmap row: "Distributed
transactions across shards (two-phase commit over Raft groups)", metric
"zero anomalies at snapshot isolation" under fault injection. Not met: the
first 50-hour campaign found an anomaly on Dec 4 (a stale read; the final
total was off, consistent with a lost update; see the README's
transactions section). It stays open until a
full run on the fixed code is clean.

## Why not reuse the single-shard transactions

`src/txn.rs` validates against one engine's sequence numbers under one
engine lock. Shards have independent sequence spaces and no shared lock,
so a transaction touching two shards needs (a) one timestamp order across
shards and (b) a commit decision that survives any participant or the
client failing between the shards' writes. This follows Percolator (Peng
and Dabek, OSDI 2010), with the lock and write records applied inside each
shard's Raft state machine instead of Bigtable's single-row transactions.

## Timestamps

A timestamp oracle (TSO) hands out strictly increasing 64-bit timestamps:
`ts = max(last + 1, now_ms << 18)`, where `now_ms` is the leader's clock.
The physical high bits make a lock TTL mean milliseconds (`txn::ms`); the
`last + 1` keeps timestamps increasing when the clock stands still or is
behind. The oracle lives in shard 0, which always exists (a merge keeps
the left id, and shard 0 is leftmost).

A timestamp does not cost a log entry. The log holds only a **bound**, a
reserved row (`\x00\x00rkv/tso`): the highest timestamp any leader may
have handed out. Shard 0's leader raises it one window (1 s past its
clock, `TSO_WINDOW_MS`) at a time with a `TxnOp::Tso` entry, and hands out
timestamps below it from memory (`txn::TsoLeader`). Three rules keep
timestamps unique and increasing in real time across leader changes, which
snapshot isolation needs (a commit timestamp fetched after a reader's
snapshot timestamp must be above it):

1. A timestamp request is answered like a read: only after a ReadIndex
   round, begun after the request arrived, has confirmed that this node
   was still the leader. A leader deposed before the request arrived cannot
   finish that round.
2. No leader goes past the bound in its applied state. An applied bound is
   committed, so every later leader has it in its log.
3. A leader hands nothing out until a bound-raising entry it appended in
   its own term has applied, and then starts just above the bound that
   entry found. By rule 2 that is above everything earlier leaders handed
   out. The bound a node has applied when it wins an election is not
   enough for this: it may not have applied the last leader's entries yet.

The bound is raised when half a window is left, so a request rarely waits
for that entry; one that does is parked and gets a fresh read index when
the entry applies.

A consequence: after a change of shard 0's leader, timestamps run ahead of
the clock by up to a window until the clock catches up. Lock
TTLs are measured in timestamps, so a lock younger than that lead can look
expired right after the change, and a reader may roll its transaction
back. The owner's commit then fails and it retries: an abort, not an
anomaly. The window is a third of the lock TTL (3 s) to keep that rare.

Before this, each timestamp was its own entry through shard 0's log (two
per read-write transaction); `docs/tpcc.md` has the measurement.

## Data layout (per user key `k`, inside the shard that owns `k`)

| Row                        | Value                        | Meaning                                                     |
| -------------------------- | ---------------------------- | ----------------------------------------------------------- |
| `k 00 00 'd' ~start_ts`    | `'p' value` or `'t'`         | data written by a transaction that started at `start_ts`    |
| `k 00 00 'l'`              | `start_ts, ttl, primary key` | lock: an uncommitted write by `start_ts`                    |
| `k 00 00 'w' ~commit_ts`   | `'c' start_ts`               | write record: `start_ts`'s data is visible from `commit_ts` |
| `k 00 00 'w' ~start_ts`    | `'r'`                        | rollback marker: `start_ts` aborted at `k`                  |

`~ts` is the bitwise-complemented big-endian timestamp, so newest sorts
first. Every row of `k` sorts right after `k` and routes with it (open
question 1). Transactional keys and plain `put`/`get` keys share the
shard; a plain key may not contain `00 00`, so the two never alias.

## Protocol

1. `begin`: `start_ts = TSO`.
2. Reads at `start_ts`: find the newest write record with `commit_ts <=
start_ts`, return the data at its `start_ts`. If a lock with
   `lock.start_ts <= start_ts` exists, the reader resolves it (below) and
   retries: the locking transaction may commit with `commit_ts < start_ts`.
3. Writes are buffered at the client. One written key is the primary.
4. Prewrite, per shard, one log entry per shard: `TxnOp::Prewrite {
   start_ts, primary, ttl, muts }`. At apply time, for every key: abort
   with `Conflict` if a commit record has `commit_ts >= start_ts`
   (first-committer-wins, i.e. snapshot isolation) or our own rollback
   marker exists, or with `Locked` if another transaction's lock exists.
   Other transactions' rollback markers are not writes and do not
   conflict. Otherwise write the lock and the data
   row. Apply is serial per shard, so the check and the write are atomic.
   All keys of one entry succeed or none do.
5. `commit_ts = TSO`.
6. Commit the primary: `TxnOp::Commit { keys: [primary], start_ts, commit_ts }`
   writes the write record and removes the lock, only if the lock is still
   ours. **This entry committing in the primary's Raft log is the commit
   point.** If the lock is gone (a reader rolled us back), the transaction
   aborted.
7. Commit the secondaries (any order, may be lazy): the same op per shard.
8. On any `Conflict`/`Locked` in prewrite: `TxnOp::Rollback { keys, start_ts }`
   per shard removes our locks and data rows and writes a rollback marker
   on the primary, so a late prewrite or commit of the same transaction
   cannot succeed afterwards.

## Resolving a lock left by a failed client

A reader that meets a lock looks at the primary's status:

- primary has a write record for `start_ts`: committed; roll the
  secondary forward (`Commit` with that `commit_ts`);
- primary has a rollback marker: roll the secondary back;
- primary still locked and its TTL (in TSO time) not expired: wait, retry;
- TTL expired: `Rollback` the primary first (this is the race the commit
  point settles: exactly one of `Commit(primary)` and `Rollback(primary)`
  applies, because both are checked against the primary's lock at apply
  time in one log), then roll the secondary the same way.

## Interaction with the rest of the system

- Split: the three row families are under the user key, so a split moves
  them with the key range (`t/` keys route by the embedded user key; the
  engine stores them under a prefix that sorts with the key's shard; see
  open question 1).
- Merge: the freeze refuses `Prewrite`/`Commit`/`Rollback` like any write;
  locks and records are copied as rows.
- Retries do not need client sessions: a retried `Prewrite` finds its own
  lock and passes, and `Commit`/`Rollback` check the key's status first,
  so applying either twice changes nothing.
- Garbage collection of old versions below the oldest active `start_ts` is
  a later step.

## Open questions, decided before code

1. Key routing: shards are ranges of the raw engine key. Prefixing with
   `t/d/` would put all transactional rows in one shard. Decision: encode
   as `k | 0x00 0x00 | family | ~ts`, so every row of `k` sorts right after
   `k` and routes with it. User keys may not contain `0x00 0x00`
   (`bad_key` rejects them).
2. Snapshot isolation only; serializable across shards (read-set
   validation) is out of scope for this row.

3. Size-based splits pick the engine's middle key, which may be a row
   inside one user key's families. The split key is cut back to its user
   key (`txn::user_key_of`) so a key's rows never straddle two shards.
4. Plain `put`/`get` keys must not contain the separator either, or a
   plain key could alias a transactional row: the server's `bad_key`
   rejects it.

## How it is tested

- Unit (`src/replicated/txn.rs`): visibility at a snapshot,
  first-committer-wins, all-or-nothing prewrite, rollback against commit,
  codecs, key layout, TSO monotonicity.
- Cluster (`tests/txn.rs`, three real nodes, two shards): four clients
  transfer between eight accounts on both shards while a fifth takes 40
  snapshot totals, all of which must equal the starting sum; and a client
  that dies after prewrite (a reader rolls it back once the lock expires,
  and the dead client's late commit is refused) or after committing only
  the primary (a reader rolls the secondary forward at the primary's
  commit timestamp). Making reads ignore locks fails both tests.
- Jepsen (`jepsen --txn`): transfers and read-only audits on real
  processes under kill, pause, partition and stall, with a
  snapshot-isolation checker over the whole history (`src/si_check.rs`):
  every read is the latest version committed at or before its snapshot,
  no two overlapping committed writers of one key, every audit sees the
  starting total. Reads that ignore locks, and a prewrite without
  first-committer-wins, each fail it: the checker reports a stale read and
  a lost update respectively (`scripts/negative-controls.sh`, output in
  `results/evidence/jepsen-txn/negative-*.json`).
