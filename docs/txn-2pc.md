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

A timestamp oracle (TSO) hands out strictly increasing 64-bit timestamps.
It is a reserved row (`\x00\x00rkv/tso`) of shard 0, which always exists
(a merge keeps the left id, and shard 0 is leftmost). Each timestamp is
one `TxnOp::Tso` entry through shard 0's log: `ts = max(last + 1, now_ms
<< 18)`, where `now_ms` is the proposing leader's clock, written into the
entry so every replica computes the same value. The physical high bits
make a lock TTL mean milliseconds (`txn::ms`); the `last + 1` keeps
timestamps strictly increasing across failover even if a new leader's
clock is behind. One log entry per timestamp costs a round trip; batching
(reserving blocks) is a later optimization.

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

## Row holds: taking turns on a contended row

Two transactions that overwrite the same row cannot both commit if they
overlap. The second to prewrite finds the first's lock, or its commit above
its own start timestamp, and starts again from `begin`. When every
transaction of a kind overwrites one row (a counter, a running total), the
loser repeats all of its reads and round trips, and it loses again as often
as it overlaps someone. Waiting at the lock does not help: once the holder
commits, the waiter's snapshot is older than that commit and its prewrite is
still refused.

A row hold moves the wait to before the snapshot. A client asks the row's
shard leader for the row with `hold_rows` before `begin`, and gives it back
with `release_rows` after it commits or rolls back. Holders of a row run
one after another, so each takes its start timestamp after the previous one
committed, reads that commit, and finds nothing newer at prewrite.

- **Holds are advice, not isolation.** They live in the leader's memory
  (`src/replicated/rowhold.rs`): never logged, not served at a read index,
  gone when leadership moves, over after a time (3 s by default, 10 s at
  most). Prewrite's first-committer-wins check is unchanged and still
  decides. A transaction that never asks, or whose hold was lost, is
  checked like any other, so the worst a missing hold does is bring the
  retry back. That is why none of this needs the log.
- **A leader change drops every hold, and the owner is not told.** The new
  leader starts with none; requests still waiting are answered "not
  leader" and the client asks the new leader. An owner that already had
  its rows keeps running as if it held them, so another transaction can
  overwrite the row in that time; prewrite still decides, and the cost is
  the conflict and retry the hold was there to save. An owner that wants
  its turn back must ask the new leader again with `hold_rows` (a
  transaction sent back to `begin` should ask again before it starts).
- **Never an error.** A request waits up to a second for a row someone
  else holds. If it does not get it, or the leader cannot be asked, the
  transaction goes ahead without the hold. "Cannot be asked" is not
  bounded by that second: the request is retried like any other while the
  shard has no leader or does not answer, so it can take the client's whole
  timeout (10 s by default) before the transaction goes ahead.
- **Order.** A request names all its rows of a shard at once and gets all
  or none. Waiters of a row are served in arrival order, and a request
  waits behind any earlier one still waiting for one of its rows. Shards
  are asked in key order. So two requests cannot each hold a row the other
  waits for, and a stream of requests for one row cannot starve a request
  for two.
- **Cost.** One request to get the rows and one to give them back, each
  answered by the leader without a log entry or a read index round.
- **A holder that goes away** (a crashed client, a dropped connection)
  keeps its rows until the hold's time runs out, and a waiter whose client
  has gone is still granted the row in its turn. Others wait their second
  and go ahead without the hold, so for up to the hold's time the row is
  back to conflicts and retries. Nothing bounds the number of rows held
  but that time, with one exception: a holder that keeps asking again for
  rows it alone holds renews them, so it keeps them past the hold's time
  from the first grant even while others wait (they give up after their
  own wait and go ahead without the hold).
- **No limit on the queue.** Nothing bounds the number of waiting
  requests or of rows in one request either; a waiter leaves when it is
  granted or its wait runs out. Every hold request, release and tick
  walks all waiters and their rows on the server's loop, so the cost of a
  step grows with the queue. With TPC-C's 32 terminals that is at most 31
  waiters of one or two rows each.

What a hold does not do: it does not make the row's writers faster than one
at a time. If a row's writers arrive faster than one of them can finish,
they queue, and the queue is the row's throughput. A hold only stops the
work of the transactions that would have lost.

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
- Row holds: the table's rules as unit tests (`rowhold.rs`: all or none,
  arrival order, a later request not passing an earlier waiter, expiry,
  a waiter's deadline, renewal, clearing). On the cluster: four clients
  bump one counter 15 times each behind a hold, and no attempt that held
  the row conflicts; a waiter gets a row only after its owner gave it
  back; an owner that never gives it back loses it when its time is up,
  and its late release does not take it from the next owner; a
  transaction that never asked commits while the row is held; and after
  leadership moves, the new leader grants a row the old one still held.
  The checks of what a hold keeps out run again when shard 0's leader or
  term changed during them (`under_one_leader`), since that drops the
  holds they check; under one leader a failed check fails the test.
- Jepsen (`jepsen --txn`): transfers and read-only audits on real
  processes under kill, pause, partition and stall, with a
  snapshot-isolation checker over the whole history (`src/si_check.rs`):
  every read is the latest version committed at or before its snapshot,
  no two overlapping committed writers of one key, every audit sees the
  starting total. Reads that ignore locks, and a prewrite without
  first-committer-wins, each fail it: the checker reports a stale read and
  a lost update respectively (`scripts/negative-controls.sh`, output in
  `results/evidence/jepsen-txn/negative-*.json`).
