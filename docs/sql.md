# SQL subset

Status: row path implemented, December 2026 (`src/sql/`, `tests/sql.rs`,
`sql` binary). The columnar time-series path below is not built.

## What is built, and where it deviates from the design below

- Everything in Scope except `TIMESTAMP` literals (a timestamp is an
  integer of nanoseconds; integer literals coerce into `TIMESTAMP` and
  `FLOAT` columns). Also `OFFSET`, `IS [NOT] NULL`, `NOT IN`, arithmetic,
  `ABS`/`LENGTH`/`LOWER`/`UPPER`/`COALESCE`, `ORDER BY` an output alias
  or position, `UNIQUE` indexes, `DROP INDEX`, `SHOW TABLES`, and
  `BEGIN`/`COMMIT`/`ROLLBACK` over the engine's optimistic transactions
  (`Session::serializable` switches SI to serializable).
- No `HAVING`, subqueries, `RIGHT`/`FULL` outer joins, or views. Of `ALTER TABLE`,
  only `ADD [COLUMN]` (see Online schema change below).
- Column `DEFAULT <constant>`; an `INSERT` that omits a column stores its
  default.
- Planner: per-column constraints from the `WHERE` conjunction decide
  the access path (point, primary-key prefix or range, secondary-index
  prefix or range, full scan). The full predicate is always re-applied
  on top, so the access path only has to be a superset. `OR` is not split
  into multiple ranges.
- Joins (`[INNER] JOIN` and `LEFT [OUTER] JOIN`): `ON` equalities that
  bind an inner column to an outer expression are the join key, and
  everything else in `ON` is a residual filter. If the key reaches a
  primary-key or secondary-index prefix of the inner table, the join is
  an index nested loop (each outer row probes, planned like a `WHERE`).
  Otherwise it is a hash join: the inner table is read once into an
  in-memory map keyed by the encoded join-key values, and each outer row
  probes it; with no equality at all the key is empty and every pair is
  checked, still reading the inner table once. A `LEFT JOIN` emits a
  left row with NULLs when no inner row satisfies `ON` (a NULL key
  matches nothing); `WHERE` applies after the join. The hash join holds
  the whole inner table in memory; there is no spilling, and no join
  reordering (tables are joined in the order written). A key of two
  numeric types compares by value (`1.0` joins `1`). When the outer value
  has no spelling in the inner column's type, as a FLOAT has none in an INT
  column, neither operator can look it up: the hash join checks every inner
  row for that outer row, and the index nested loop scans the inner table.
  `LEFT` and `OUTER` are now keywords, so neither can be a bare alias of a
  table or of a column (`FROM t left`, `SELECT n outer`); `AS left` still
  works, and so does a table or column of either name.
- `GROUP BY` hashes into an ordered map keyed by the encoded group values,
  so groups come out in key order. `ORDER BY` sorts in memory. Without
  `ORDER BY` or aggregates, `LIMIT` stops the pull pipeline early.
- Statement atomicity inside an explicit transaction: a failed statement
  restores the transaction's write buffer to what it was before.
- Catalog keys are `c/t/<name>`, `c/i/<name>` and `c/next`. Names are
  case-insensitive.

Tests: unit tests for the key and tuple encodings (order preservation
over edge values, round trips), the parser, and the planner's choice of
access path per predicate shape; `tests/sql.rs` for every clause,
three-valued NULL logic, joins (index probe, hash join, `LEFT JOIN`
padding, residual `ON` versus `WHERE`, self-join, a join chain),
unique and secondary index maintenance through updates that move the
primary key, transactions (isolation, lost-update conflict, write skew
allowed under SI and rejected under serializable), reopen, composite keys,
a 1,500-step randomized differential test against an in-memory model,
and a 900-step one for joins: seven inner and left join shapes over two
tables with NULL keys and deletes, checked against a nested-loop model,
with the inner table's index created halfway so the same queries run as
hash joins and then as index nested loops.

## Online schema change

Code: `exec::add_column`, `src/sql/online.rs`; tests: `tests/sql_schema.rs`.

**`ALTER TABLE t ADD [COLUMN] c TYPE [NOT NULL] [DEFAULT k]`** changes
the catalog only. Row values are tuples `2 | count | null bitmap |
values`; a row written before the column existed holds fewer values and
reads the default for the rest, so the statement costs the same on any
table size and needs no backfill. Rows written by the first version of
the encoding (format byte 1, no count) decode with the value count the
table had at its first `ALTER` (`Table::v1_values`). `NOT NULL` needs a
non-NULL default. A transaction that began before the `ALTER` and writes
afterwards stores the shorter tuple, which reads the default: as if it
had committed first.

**`CREATE [UNIQUE] INDEX`** outside an explicit transaction is built
online while other sessions read and write the table:

1. Register the index **write-only** in its own transaction (commit
   sequence `S`). Every later statement maintains it; the planner skips
   it.
2. **Barrier**: wait until no snapshot older than `S` is live
   (`Db::oldest_snapshot`). Transactions that began before step 1 do not
   know the index; once they finish, every writer maintains it. (The
   snapshot registry reads the visible sequence under its own lock, so a
   transaction cannot slip under the barrier between reading a sequence
   and registering it.)
3. **Backfill** in batches (default 1,000 rows), each its own
   transaction: read the next rows at the batch's snapshot, put their
   entries. A concurrent `UPDATE`/`DELETE` of one of those rows deletes
   the old entry, the backfill puts the same key, and snapshot isolation's
   write-write check aborts whichever commits second; the retry reads the
   new row. Rows inserted after the batch's snapshot are indexed by their
   writers.
4. **Publish**: flip the index to public. For a unique index this
   transaction is serializable and first scans the whole index for
   duplicate column values, so a duplicate committed by a concurrent
   session during the build either appears in the scan or conflicts the
   publish.

A failure (a duplicate, or the barrier timing out after
`OnlineOptions::barrier_timeout`, default 60 s) drops the half-built
index. `online::verify_index` checks that an index holds exactly one
entry per row, none missing and none stale; the tests run it after a
build under four concurrent writers doing inserts, updates that move the
indexed value, and deletes. Removing the barrier makes
`online_build_waits_for_transactions_older_than_the_index` fail, and
only that test (`scripts/mutants.sh`, recorded in
`results/evidence/mutants.json`).

Limits: inside `BEGIN ... COMMIT` `CREATE INDEX` is the blocking build in
the caller's transaction; under snapshot isolation it can miss rows
another session commits while it runs (serializable mode aborts it
instead). Uniqueness of a published index is checked per statement, so,
as before, two concurrent SI transactions can insert the same unique
value (serializable rejects that). There is no `DROP COLUMN`, type change
or rename; this is one node, and a replicated catalog would need the
same states driven through the Raft log.

## Scope

`CREATE TABLE`, `DROP TABLE`, `CREATE INDEX`, `INSERT`, `UPDATE`, `DELETE`,
`SELECT` with projection, `WHERE` (comparison, `AND`, `OR`, `BETWEEN`,
`IN`), `GROUP BY` with `COUNT`, `SUM`, `MIN`, `MAX`, `AVG`, `ORDER BY`,
`LIMIT`, and inner and left `JOIN ... ON` (index nested loop when the key
is a primary or secondary key prefix, hash join otherwise). Types: `INT` (i64), `FLOAT` (f64), `TEXT`, `BYTES`,
`TIMESTAMP` (i64 nanoseconds), `BOOL`. No subqueries, no right or full outer joins, no
views, no NULL-able unique constraints in v1.

## Row encoding

Order-preserving key encoding so that a range scan on the engine is a range
scan on the SQL key:

- `INT`: 8 bytes big-endian with the sign bit flipped.
- `FLOAT`: IEEE bits, sign-flipped for negatives, big-endian. The encoding
  is exact, so -0.0 and 0.0 would be two keys although they compare equal.
  They are kept to one a step earlier: a FLOAT column does not keep the sign
  of zero. -0.0 is stored as 0.0 (it reads back as 0.0), and a lookup on
  -0.0 looks for 0.0. A row written with -0.0 before this rule existed still
  reads, updates and deletes correctly, but a primary-key or index lookup on
  zero, or a range over either that starts at zero (`x >= 0.0`), does not
  find it until an `UPDATE` rewrites it; a query that scans the table does,
  and so does a range that starts below zero. The duplicate-key check is such a lookup, so a row with 0.0
  can be inserted beside it, and the rewriting `UPDATE` then fails as a
  duplicate until one of the two is deleted.
- `TEXT`/`BYTES`: bytes with `0x00` escaped as `0x00 0xff`, terminated by
  `0x00 0x00` (so a prefix sorts before its extensions).
- `BOOL`: one byte.
- Composite keys: concatenation.

```
table row:        t/<table_id:4B>/<encoded pk>           -> tuple of non-pk columns
secondary index:  i/<index_id:4B>/<encoded cols>/<encoded pk> -> (empty)
catalog:          c/tables/<name>, c/indexes/<name>         -> JSON descriptor
```

Tuples are length-prefixed column values with a null bitmap. Schema changes
are versioned per table; a tuple carries its schema version so adding a
column is a catalog write, not a rewrite (online schema change target).

## Execution

Hand-written recursive-descent parser to an AST; a planner that picks, in
order: point lookup on the primary key, range on the primary key,
secondary-index range then primary lookups, full scan. Volcano-style pull
iterators (`Scan`, `IndexScan`, `Filter`, `Project`, `HashAggregate`,
`Sort`, `Limit`, `IndexNestedLoopJoin`, `HashJoin`). Every statement runs in one MVCC
transaction; `SELECT` uses a snapshot, writes use the optimistic commit.

## Time-series path

For the tick tables the columnar format (Q3) stores the same logical rows as
column chunks per `(series, time bucket)` under `ts/<table>/<series>/<bucket>`
with per-column compression (delta-of-delta timestamps, Gorilla XOR floats,
dictionary strings). The planner routes aggregate queries over time ranges
to the columnar path and point lookups to the row path; the target is
within 1.5x of DuckDB on the 1B-row aggregate set.

## Why a SQL subset at all

Projects 2 and 3 want to ask "average spread per minute for symbol X
yesterday" and "all documents updated since T" without writing key encodings
by hand. The subset is sized to those two consumers plus the TPC-C-style
benchmark; everything else is deliberately out.
