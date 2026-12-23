# Secondary indexes on the sharded store

Status: implemented client-side (`src/replicated/index.rs`,
`IndexedTable`) over the cross-shard transactions of `docs/txn-2pc.md`,
and tested on three real nodes (`tests/index.rs`). No server change.
Roadmap row: "Secondary indexes" (Jun to Aug). This is design and code;
nothing here is benchmarked or scored.

The SQL subset (`docs/sql.md`) already has secondary indexes, on one node,
inside one engine's MVCC. This document is the replicated, range-sharded
version: an index entry routes by its own key, so it usually lives on a
different shard (a different Raft group) from its row, and the two are
kept consistent by writing both in one cross-shard transaction.

## Why client-side

Everything an index needs already exists in the transaction layer:

- atomic writes across shards (prewrite per shard, commit point at the
  primary's `Commit` entry), so a row and its entries change together;
- snapshot reads at one timestamp across shards, with lock resolution,
  so a reader sees a row and its entries as of the same instant;
- first-committer-wins on every written key, so two writers of one row,
  or two inserters of one unique value, cannot both commit;
- recovery of a transaction whose client died, driven by readers.

The one missing piece is a range read at a snapshot (there is `Get` and
`MultiGet`, no transactional scan). It can be built on the client from
the plain `Scan`, which already returns a shard's raw engine rows,
transactional rows included (see "Lookup" below). So the server is left
alone. A server-side `TxnOp::Scan` would save a round trip and the
history it has to ship; it is listed under "Later".

## Key layout

A table `t` with primary keys `pk` and indexes `i` stores:

| User key (what the transaction writes) | Value   | Notes                                |
| -------------------------------------- | ------- | ------------------------------------ |
| `r/<t>/<enc(pk)>`                      | the row | the row itself                       |
| `x/<t>/<i>/<enc(v)> 00 <enc(pk)>`      | `pk`    | non-unique index entry for value `v` |
| `x/<t>/<i>/<enc(v)>`                   | `pk`    | unique index entry for value `v`     |

Each of these is an ordinary transactional user key, so the store adds
its own rows after it (`key | 00 00 | d/l/w | ~ts`, `docs/txn-2pc.md`).

`enc` is an order-preserving escape that keeps the transaction layer's
rule that a user key never contains `00 00`: byte `00` becomes `01 01`,
byte `01` becomes `01 02`, every other byte is itself. An encoded string
has no `00` byte, so:

- `00` works as a terminator after `enc(v)`: it sorts below every encoded
  byte, so all entries of `v` are contiguous and sort before those of any
  `v'` that has `v` as a prefix (`"a" < "ab"` holds for the entries too);
- `enc(v) 00 enc(pk)` has no `00 00` (the byte after the terminator is at
  least `01`), and the user key never ends in `00` (pk is non-empty);
- byte order of encoded strings is the byte order of the originals, so a
  range of values is a range of keys.

Table and index names are ASCII without `/`; the row value is opaque
bytes, and each index is a function from the row to an optional value
(`None`: the row has no entry in that index, like a SQL NULL).

The entry's value is the primary key in both shapes, so a reader decodes
a hit the same way whatever the shape. The pk is in the non-unique key
too, which makes each (value, row) pair its own key: two rows with the
same value never write the same key and never conflict over the index.

Routing: `r/` and `x/` are far apart, so with a split anywhere between
them, which a size-based split of any table of real size makes, entries
and rows are on different shards. Entries of one value are contiguous
and usually on one shard; a split can still cut a value's entries in
two, which a lookup handles (it reads a key range across shards).

## Writes: one transaction per row change

`IndexedTable::put(client, txn, pk, row)` and `delete(client, txn, pk)`
add mutations to a caller's `Transaction`; the caller commits it (or
uses `IndexedTable::run`, which begins, runs a closure, commits and
retries on conflict). For each row change:

1. Read the old row at the transaction's snapshot (`txn_get`, which sees
   the transaction's own earlier writes).
2. For each index, compute the old value `o` (from the old row) and the
   new value `n` (from the new row, or none for a delete).
   - `o == n`: no index write.
   - Otherwise delete the old entry (if `o` is some) and put the new one
     (if `n` is some). For a unique index, first read the entry for `n`
     at the snapshot: if it names another primary key, the put fails
     with `IndexError::Unique` and the transaction is not committed.
3. Put the new row, or delete it.

The row and every entry it changes go into one `commit`: one prewrite per
shard touched, then the commit point. So an update that moves a row from
value `a` to `b` is a single cross-shard transaction that deletes
`x/t/i/a 00 pk`, writes `x/t/i/b 00 pk` and writes `r/t/pk`; at any
snapshot either all three are visible or none is.

The primary is the smallest written key (`Transaction::primary`). With
this layout that is the row key, because `r/` sorts before `x/`, so the
commit point of an index change is the row's own shard. Nothing depends
on that: any key would do as primary.

Why concurrent writers stay consistent: every change to a row's entries
comes with a write of the row key itself (step 3 always writes it). Two
transactions that change the same row's entries both write `r/t/pk`, so
first-committer-wins lets at most one of two overlapping ones commit. The
loser's snapshot is older than the winner's commit, so letting it commit
would delete an entry that no longer exists and leave the winner's entry
stale; it is aborted instead, and its retry reads the new row. Entries of
different rows are different keys and never conflict.

## Unique indexes

They are cheap here, so they are in scope. The entry key is the value
alone, `x/<t>/<i>/<enc(v)>`, and stores the pk. Two transactions that
both claim `v` write the same key, so first-committer-wins aborts one of
any two that overlap, and the retry reads the winner's entry and fails
with `IndexError::Unique`. Snapshot isolation's write skew cannot break
the constraint because the constraint is on one key, which both writers
write. This is stronger than the one-node SQL layer, whose unique
entries carry the pk and so let two concurrent snapshot-isolation
inserts of one value both commit (`docs/sql.md`, "Limits").

A spurious `Unique` is possible: a transaction that sees `v` held at its
snapshot fails even if the holder is moving off `v` concurrently. That is
the right answer at its snapshot; retrying later succeeds.

## Lookup at a snapshot

`IndexedTable::lookup(client, txn, index, v)` returns the rows whose
value is `v`, read at `txn.start_ts`; `range(client, txn, index, lo, hi)`
returns those with `lo <= value < hi`.

Unique point lookup: `txn_get` the entry, then `txn_get` the row it
names. Two snapshot reads, at most two shards.

Non-unique lookup and every range lookup:

1. **Candidates.** A plain `ShardedClient::scan` of the entry key range
   (for `v`: from `x/t/i/enc(v) 00` up to `x/t/i/enc(v) 01`) returns the
   raw engine rows there, which are the transactional rows of the entry
   keys: data, lock and write records of every version. The client keeps
   the user key of each (`txn::is_row`, cut at the row suffix), adds the
   keys of its own buffered writes in the range, and deduplicates. The
   scan is paged (each page a separate read on each shard).
2. **Visibility.** `txn_get_many(txn, candidates)` reads every candidate
   at `start_ts` with the existing transactional read: one `MultiGet` per
   shard, and the single-key path (which resolves locks) for any locked
   key. Entries whose read is `None` were deleted or never committed by
   `start_ts`.
3. **Rows.** `txn_get_many(txn, row keys)` for the pks the live entries
   name, at the same `start_ts`.
4. **Check.** Each returned row's value for the index must equal the
   entry's (for a range, lie in it). The write path makes that always
   true, so a mismatch is reported as `IndexError::Inconsistent` instead
   of being filtered: the tests rely on it to catch a stale entry.

Why step 1 is complete, even though the scan is not itself a snapshot
read: an entry visible at `start_ts` was committed at some
`commit_ts <= start_ts`. Its transaction prewrote (wrote the entry's
data row) before it took `commit_ts`, so before this reader took
`start_ts`, so before the scan. Data rows are only removed by a
rollback, and a committed transaction is never rolled back. So every
entry visible at `start_ts` has a data row the scan returns, however
late the scan runs and whether or not the secondary's commit record has
been written yet. The candidate set is a superset; step 2 is the
existing, tested snapshot read that decides. Paging does not change
this, since every page is read after `start_ts` was taken.

The row read and the entry read are at the same `start_ts`, so a lookup
cannot see an entry without its row or a row without its entry
(snapshot isolation across shards, `docs/txn-2pc.md`).

Cost: the candidate scan ships every version of every entry in the range
ever written, since nothing collects old versions yet (a later step in
`docs/txn-2pc.md`). A value whose rows churn makes its lookups slower
over time. Not measured.

## Splits and merges

Entry keys are transactional user keys like any other, so the existing
rules carry over unchanged:

- A key's rows sort right after it and split and merge with it. A
  size-based split cuts its key back to a user key (`txn::user_key_of`
  takes the first `00 00`; an encoded key has none before the
  separator), so an entry's rows never straddle two shards.
- A split may put a value's entries, or a range's, on two shards. The
  candidate scan crosses shard bounds (`ShardedClient::scan` follows the
  map and `WrongShard`), and `txn_get_many` groups by shard and falls
  back to single reads that re-route. `tests/index.rs` splits inside one
  value's entries and checks the lookup.
- A merge freezes the absorbed shard; a frozen shard answers `Frozen`
  and the client re-routes (`call_shard`). Locks and data rows are
  copied as rows, so a half-committed index change on the right shard is
  finished or rolled back on the merged one, as for any transaction
  (`a_merge_keeps_the_right_shards_transactional_rows` in `tests/txn.rs`).

Nothing in the index layer knows about shards.

## Failures

The coordinator is the client that commits. Its failures are the 2PC
failures, and the existing recovery handles them; the index adds no new
state.

- **Dies before or during prewrite.** Some shards hold locks for the row
  or its entries, none is committed. A reader that meets one of those
  locks (a `txn_get` of the row, or a lookup whose candidate read finds
  a locked entry) waits until the lock's TTL runs out, then rolls back
  the primary and the key it met. The row keeps its old value and its
  old entries stay live; the new entry never becomes visible. The dead
  client's late commit of the primary is refused (`Aborted`).
- **Dies after the primary's commit, before a secondary's.** The change
  is committed (the commit point passed). The secondaries' locks stay
  until a reader meets one and rolls it forward at the primary's commit
  timestamp. A lookup of the new value finds the new entry's data row in
  the candidate scan, the read meets the lock, resolves it forward, and
  returns the row; a lookup of the old value finds the old entry's lock
  (a staged delete), resolves it forward, and returns nothing.
- **Unknown outcome.** A `commit` that returns a client error after
  prewrite may or may not have committed. `IndexedTable::run` does not
  retry it (the closure may not be idempotent); the caller can settle it
  with `ShardedClient::txn_outcome` at the transaction's primary. A
  re-run of the same `put` is harmless either way: it reads the new row
  and changes no entry.
- **Leader change, partition, slow shard.** Handled below the index by
  the client's retries and the server's admission rules.

## What it leaves out

- **Index creation on existing data (backfill).** Index definitions are
  code given to `IndexedTable::new`; every writer must use the same
  definitions. Adding an index to a populated table needs the SQL
  layer's write-only, barrier, backfill and publish states driven
  through a replicated catalog, and a barrier on the oldest live
  `start_ts` across clients, which the store does not track. Out of
  scope.
- **A catalog in the store.** Table and index names are not stored.
- **Serializable lookups.** A lookup is a snapshot read; a transaction
  that reads an index and writes elsewhere can write skew, as any
  snapshot-isolation transaction can (`docs/txn-2pc.md`, open question 2).
- **Garbage collection** of old entry versions (see "Cost").
- **Lookups that see what is missing.** A lookup checks the entries it
  finds, so a row whose entry is missing is invisible to it; only
  `audit` reports that. A lookup also trusts the pk an entry stores, not
  the pk in its key: with entries `(a, r1)` and `(a, r2)` both storing
  `r2`, `lookup("a")` would return `r2` twice and no error. The write
  path never makes either; they arise only from hand-written data, and
  `audit` reports both.
- **The SQL layer on the sharded store.** `src/sql/` stays single-node.
- **Covering indexes and multi-column helpers.** An index value is one
  byte string; the extractor can concatenate columns with an
  order-preserving encoding (`src/sql/value.rs` has one) if it needs to.

## Later

- `TxnOp::Scan { start, end, ts, limit }` served at a read index,
  returning the visible `(key, value)` pairs and the locked keys: one
  round per shard, and no history shipped. This is the change that would
  pay for itself first if index lookups were measured.
- Batch the TSO (`docs/txn-2pc.md`): every write is two oracle calls.

## Test plan

Unit (`src/replicated/index.rs`): the escape round-trips every byte,
preserves order, never produces `00`, and composed keys never contain
`00 00` and pass `txn::valid_key`; entry keys of one value are contiguous
and bracketed by the lookup range; names with `/` are refused.

Cluster (`tests/index.rs`, three real nodes, shards split so `r/` and
`x/` are on different shards):

1. **Entry on another shard.** A put writes the row on one shard and the
   entry on the other (checked against the map); lookup finds the row,
   and a raw read of each shard shows the rows where the map says.
2. **Update moves the entry, never both or neither.** One writer moves a
   row between values `a` and `b` many times while readers look up both
   values in one snapshot; every snapshot must find the row under
   exactly one of them, with the row's own value agreeing.
3. **Concurrent writers on one row.** Several clients update one row
   with different values, each also incrementing a counter in it, and
   retry on conflict; afterwards the counter equals the number of
   commits (no lost update), the row holds
   the value of the commit with the highest timestamp, the index has
   exactly one entry for it, and an audit (every entry names a row with
   that value, every row has its entries) passes.
4. **Unique index.** Several clients insert different rows with one
   unique value at once: exactly one commits, the others get
   `IndexError::Unique`; moving the holder off the value frees it.
5. **Coordinator killed mid-commit.** The index change's mutations are
   prewritten on both shards by hand and the "client" stops: (a) before
   any commit, with a short TTL, a lookup after the TTL sees the old
   value only and the late commit is refused; (b) after committing only
   the primary, a lookup sees the new value only, and the entry's
   secondary is committed at the primary's timestamp.
6. **Split inside an index.** A split inside one value's entries leaves
   lookups and ranges answering as before.
7. **Past the first scan page.** One value's range holds more than two
   scan pages of raw rows (every version stays), with the live entries
   sorting last; lookup, range, rows and audit return exactly them.
8. **A row changed twice in one transaction** (a, then b, then c): only
   c's entries are left after the commit.
9. **Prefix values.** Lookups of "a", "ab", "ab\0", "abc" and "abd"
   each return only their own rows; ranges end before their upper value.
10. **Planted disagreements.** Entries written by hand with plain
    transactions, bypassing `IndexedTable`: a plain entry naming a row
    whose value differs, one naming a missing row, unique entries of both
    kinds, a row whose entry was deleted, and an entry key naming one row
    whose value names another. Who reports each as `Inconsistent`:
    - wrong value (plain): `lookup`, `range` and `audit`;
    - missing row (plain): `lookup` and `audit`;
    - both unique cases: `lookup` and `audit`;
    - a row whose entry was deleted: `audit` only; a lookup finds no
      entry, so it returns nothing;
    - key and stored pk naming different rows: `audit` only, the only
      call the test makes for this case.
11. **Unique range bounds.** `range` on a unique index includes an entry
    equal to `lo` and excludes one equal to `hi`, committed or the
    transaction's own (with a unit test of `Transaction::written_range`'s
    bounds in `client.rs`).

The coordinator-killed test drives the protocol by hand with
`IndexedTable::mutations`, the list `put` would add, prewritten on each
shard and then abandoned, as `tests/txn.rs` does for plain keys.

Hand mutants, run once on Dec 22 and not kept in the tree: leaving out
the old entry's delete fails all six cluster tests; skipping the unique
read fails test 4; range reads that ignore the transaction's own writes
fail test 1; committing the entries in a transaction of their own before
the row's fails tests 1 and 2 (test 2 with an entry naming a row whose
value disagrees). A second round for tests 7 to 9, the same day: a
candidate scan that reads only its first page fails test 7; an old-row
read that does not see the transaction's own writes fails test 8 (a
stale b entry); a lookup bracket without the value's terminator fails
test 9. Each fails only its own test. A third round for tests 10 and 11: turning
off each of the seven disagreement checks (plain missing row, plain value
mismatch, unique mismatch, unique missing row, audit stale entry, audit
missing entry, audit key and pk) fails test 10, and making
`written_range` exclude its start or include its end fails test 11 and
the unit test.
