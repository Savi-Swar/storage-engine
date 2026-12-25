# Columnar time-series path

Roadmap row (Jun to Aug): "Columnar time-series path for the tick data",
metric "tick-data aggregate queries within 1.5x of DuckDB on the same
1B-row set". Code: `src/ts/`, `src/bin/tsbench.rs`,
`scripts/duckdb_ticks.py`; tests: `tests/ts.rs`, `tests/ts_stats.rs`,
`tests/ts_sizes.rs` and the unit tests in `src/ts/`.

## Layout

The row path (`tickload`) stores one engine entry per tick: a 19-byte key
and a 22-byte value, 25.5 bytes per row on disk after LZ4. The columnar
path stores one engine entry per **chunk** of up to 16,384 ticks of one
symbol in time order:

```text
key:   tc/ | symbol u32 BE | last ts | first ts | n u32 BE
       (timestamps i64 with the sign bit flipped, big-endian)
value: header | ts column | price column | size column | order-id column | type column | direction column
```

Keying by the chunk's **last** timestamp makes a time-range query one
seek: the first chunk at or after `(symbol, t0)` is the first chunk whose
last tick is at or after `t0`. The scan stops at the first chunk whose
first tick is after `t1`. `n` numbers a writer's chunks per symbol, so two
chunks made of one repeated timestamp still get distinct keys.

Columns:

- timestamps, prices and order ids: zigzag varints of the delta from the
  previous row (timestamps grow, prices move by small steps, so most
  deltas take one or two bytes);
- sizes: varints;
- event type and direction: one raw byte each.

The header holds per-chunk statistics: row count, first and last
timestamp, minimum and maximum price, first and last price, sum of size
and sum of price × size (i128).

The writer also stores those statistics (the first 85 bytes of the header)
under a second key, `ts/` plus the same suffix, in the same write batch as
the chunk. A query that uses statistics scans the `ts/` keys, which are
85-byte values, and loads a chunk only when the chunk is partly
outside the query's range or the query needs its rows. Chunks written
before this (with no `ts/` keys) are refused by such a query, with an
error that says to reload them, so an old data set cannot silently return
an empty answer. A writer also refuses to add chunks to a symbol that has
chunks but no `ts/` keys: otherwise a statistics query would find the new
chunks' statistics, answer from them and miss the old chunks' rows without
an error (`tests/ts_stats.rs` covers both). The refusal is checked at a
symbol's first tick in each writer, and again at the next tick after a
refusal.

A query stops at the first chunk that starts after its range, which is
right only if a symbol's chunks do not overlap in time. So a writer takes
a symbol's ticks in time order across chunks too, and after the chunks
already stored: before its first tick of a symbol it reads the symbol's
statistics keys for the last stored tick time and the largest chunk
number, refuses a tick earlier than that time, and numbers its own chunks
after that number, so two writers' chunks with the same first and last
time do not share a key. Before this a tick earlier than the last chunk's
end was accepted once a chunk had been cut, and a query could miss it.

A query reads the
statistics and every chunk it then loads through one snapshot, so a
chunk read for its rows is the version its statistics came from.

### The size column under its own key

A scan returns whole values, so a query that needs one column of a chunk
still reads all six. The writer therefore stores the size column a second
time, under a third key in the same write batch as the chunk and its
statistics:

```text
key:   tz/ | the chunk key's suffix (symbol, last ts, first ts, n)
value: 0xC2 | row count u32 LE | the size column as it is in the chunk (one varint a row)
```

A count and sum of sizes without statistics (`count_and_size_sum`, below)
scans these values and loads no chunk that lies inside its range.

The two ways to give the size column its own key were to move it out of
the chunk or to store it twice. It is stored twice:

- `summary`, `bars` and `ticks` need sizes together with timestamps or
  prices. With the column moved out, each of them would read two values a
  chunk where it reads one now. With the column copied, they run the code
  they ran before over chunk values that have not changed by a byte.
- A store written before the size keys stays valid as it is. Its chunks
  are the chunks a new writer would write; only the `tz/` keys are missing,
  and a query notices that per chunk (below).
- The price is disk space: the size column's bytes twice. On one synthetic
  day in chunks of 16,384 that is 1.58 bytes a row on top of the chunk's
  10.48, 15% more (`tests/ts_sizes.rs`,
  `the_size_column_keys_cost_the_size_column_a_second_time`). `tsbench
  load` reports the size-column bytes apart from the chunk bytes.

Old and mixed stores. A chunk written before the size keys has a chunk key
and a statistics key and no `tz/` key; a chunk of the first layout has a
chunk key only. A writer adds to a symbol that has statistics keys, so a
symbol can hold chunks without size keys followed by chunks with them, or
the other way round if an older binary adds to a newer store, and a
symbol that older binaries wrote can hold chunks with and without
statistics keys in any order. The size scan handles all of this per
chunk, and does not look at the statistics keys at all: it walks the
symbol's chunk keys (`tc/`), which are the chunks, with the `tz/` keys
beside them in the same order. A chunk with a `tz/` key is answered from
it; a chunk without one is read by its chunk key and its size column
decoded from the chunk. So the answer without statistics covers the same
chunks as `summary` without statistics on every store. A `tz/` key with no
chunk key is an error, not a skipped column: one that sorts before the
next chunk key is reported there, and one left after the symbol's last
chunk key is reported at the end of the walk (a walk that stops at the
first chunk past the query's range does not look at the size columns
after that chunk). A chunk that is loaded must carry the first and last
tick time its key has, or the query fails. With statistics a symbol of
the first layout is refused as above.

Walking the chunk keys must not read the chunks, or the scan would read
what it was built to avoid. A scan in this engine reads a data block to
get at its keys, and a chunk is most of its block. `Db::scan_keys_at`
yields keys without values: a table's index holds the last key of every
data block, so for a block of one entry the key is in the index, and the
scan tells such a block from its first bytes and does not read it. It
reads the first entry's two length varints and its key (at most 20 bytes
and the key's length) and the block's compression byte, and passes over
the block only when the block is not compressed, the lengths add up to
the block's length exactly, and the first key is byte for byte the key
the index has, which is the block's last (`one_entry_fills` in
`src/sstable/reader.rs`). Keys in a block strictly increase, so in an
intact block of two or more entries the first key is not the last and
the block is read, checksum and all. The comparison also catches a
damaged value length that makes the first entry seem to fill a longer
block. It does not catch every damaged key length (the limits below).

A chunk is not read when its block holds only that chunk. That is the
usual case for full chunks and not a guarantee. The table builder ends a
block after the entry that fills it, so a chunk larger than the block
size (16,384 rows at 10.48 bytes a row, against 4 KiB blocks) ends its
block and the chunk after it starts a new one; a run of such chunks has a
block each. A large chunk that follows a small entry shares that entry's
block and is read with it: a symbol's first chunk after another symbol's
short last chunk, for one. Chunks smaller than a block share blocks, and
those are read as a scan reads them. Every block of a table compressed
with LZ4 is read, since its first bytes are not an entry. A block the
block cache already holds is taken from there without a read.

Limits of this scan, stated:

- The bytes that decide whether a block is passed over are read without
  the block's checksum, and the value bytes of a block that is passed
  over are not read, so damage in a chunk the scan does not load is not
  seen by it. The size column it answers from is read as any value is,
  checksum included.
- One damaged bit can make a block of two entries pass for a block of
  one, with keys built for it. The verifier's case (test
  `a_flipped_bit_in_a_crafted_block_drops_its_first_key` in
  `tests/scan_keys.rs`): a 27-byte key with a 60-byte value, then a
  7,707-byte key that repeats the first entry's bytes with period 97, in
  one block of 7,823 bytes. Flipping the top bit of the block's first
  byte makes the first key length read 7,715 and the value length 97;
  the lengths add up, and the bytes then read as the key are the second
  key. The key scan yields the second key alone and reports nothing,
  where a scan with values reports a checksum mismatch. No one-bit case
  with ordinary keys is known. Closing this needs an entry count
  for each block under the index's checksum, which is a change of the
  table format and is not made here.
- When this was measured, a torn log write could leave a size column
  without its chunk. The engine's log held one record a key and replayed
  every whole record, so a write of several keys was not all-or-nothing
  against a cut inside it (power loss, or a disk that fills part-way
  through the write; a kill can also land inside a `write(2)` on Linux,
  where the review of PR 197 saw a killed process leave a 1 GiB write
  partly written, and the kill test below, with writes of a few
  kilobytes, did not hit that). That was a limit of `Db::write_batch`
  on main, and it already applied to a chunk and its statistics key. The
  state a cut left was a `tz/` key with no chunk, which the size scan
  reported as an error for that symbol. PR 197 fixed the log: recovery
  drops a write whose last record it does not hold. The test that pinned
  the limit now requires the opposite
  (`a_log_cut_inside_a_write_never_gives_a_wrong_count` in
  `tests/ts_sizes.rs`, which cuts the log at 51 lengths): at every cut
  the store holds 0, 16, 32 or 40 chunks, each with its statistics and
  size column, and the count answers with and without statistics. In the
  kill test, after a process is killed mid-load every chunk has its size
  column (`a_killed_load_leaves_every_chunk_with_its_size_column`).
- A well-formed `tz/` value is trusted to be the size column of the chunk
  with the same key suffix. If a chunk value were replaced under its key
  without its `tz/` value (a writer from before the chunk numbering
  described above could write a chunk under a key that exists, and such
  a writer knows no `tz/` keys), the scan answers a chunk inside the
  range from the stale column. The row count in the `tz/` value is
  checked against the varints in it, not against the chunk.
- The check that a chunk's first and last tick time are its key's is made
  on a chunk the scan loads. A chunk answered from its `tz/` value is not
  loaded, so a key that disagrees with its chunk is not seen there.

## Queries

`lsm::ts::Query { symbol, t0, t1, use_stats }`:

- `summary`: count, sum(size), min and max price, first and last price,
  and VWAP (sum(price × size) / sum(size));
- `bars(width)`: OHLC bars with volume, bucket = floor(ts / width);
- `count_and_size_sum`: count and sum(size) and nothing else.

A query decodes only the columns it needs (timestamps, prices, sizes).
With `use_stats`, a chunk that lies entirely inside `[t0, t1]` contributes
its header to a summary without decoding anything, and to a bar query
when the whole chunk falls in one bar. This is the same trick as zone
maps with pre-aggregates (Parquet column statistics, ClickHouse
projections). DuckDB keeps min and max per row group but not sums, so the
benchmark reports both modes: with header statistics and with every chunk
decoded.

`count_and_size_sum` with `use_stats` answers like `summary`: a chunk
inside the range from its statistics, a chunk the range cuts from its
decoded timestamps and sizes. Without `use_stats` no statistics key is
read and every row's size is decoded. The chunks are the symbol's chunk
keys, read without their values (above). Whether a chunk lies inside the
range is read from its key, which carries the chunk's first and last
timestamp. A chunk inside the range is answered from its `tz/` value
alone: the row count is the number of varints found there (checked
against the count in the value's header) and the sum is their sum. A
chunk the range cuts is read by its chunk key, and its timestamps and
sizes are decoded and filtered row by row as `summary` does.

The decode of a size column for count and sum (`sum_varints_u32` in
`src/ts/encode.rs`) builds no vector. It takes eight bytes at a time;
while no varint in the word is longer than two bytes it adds the first
bytes and 128 times the second bytes with word operations, and counts the
bytes that end a varint. A word that holds a longer varint is taken byte
by byte. It refuses a column that ends inside a varint or holds a value
past `u32`.

`QueryStats` counts, besides chunks, chunks answered from statistics and
rows decoded, the chunk values a query asked the engine for
(`chunk_values`) and the size-column values it answered from
(`size_values`). What the engine read from disk for the chunk keys is not
in these counters; `tests/ts_sizes.rs` reads it from the block cache
(`the_size_scan_reads_no_chunk_from_disk_when_chunks_fill_their_own_blocks`).

## Benchmark

The five queries (constants shared by `tsbench query` and
`scripts/duckdb_ticks.py`):

|     | Query                                                                     |
| --- | ------------------------------------------------------------------------- |
| Q1  | count, sum(size), min and max price of symbol 7, all time                 |
| Q2  | VWAP of symbol 7 from 10:00 to 11:00 on day 3                             |
| Q3  | 1-minute OHLC bars of symbol 7 for all of day 3                           |
| Q4  | count and sum(size) per symbol over every row                             |
| Q5  | max minus min price per symbol from 10:00 to 11:00 on day 3, every symbol |

Both systems hold the same rows: `tsbench export` writes them as CSV in
symbol-then-time order, and DuckDB loads them with insertion order kept,
so its zone maps see sorted data. Both systems run each query once to warm
up, then five times, and report the median. Each result is recorded and
compared between the two systems, so a faster wrong answer cannot count.
DuckDB uses all cores. Here Q1 to Q3 run on one thread and Q4 and Q5 split
symbols over eight threads. Q4 runs `count_and_size_sum`; the others run
`summary` and `bars`.

Q3 needs open and close as the first and last tick of each minute.
LOBSTER data has many ticks with equal timestamps, so DuckDB breaks ties
by insertion order (`first(price ORDER BY ts, rowid)`), which is the
order the columnar store keeps.

## Results

The 1B-row run of Dec 4 is in the README, section "Benchmark slot of Dec 4",
with the records in `results/columnar/`. Four of the five queries were
faster than DuckDB; q4 (a per-symbol aggregate over every row) missed the
1.5x target, at 3006 ms against 364 ms, because the scan returned whole
chunk values to read their headers.

The statistics now have their own key (above), so q4 reads only those. The
re-measure of Dec 8 is in `results/columnar/2026-12-08/` (same 1B rows,
five runs per query, medians; ms):

| Query | statistics, pass 1 | statistics, pass 2 | statistics off | DuckDB |
| --- | --- | --- | --- | --- |
| q1 | 0.114 | 0.129 | 200.2 | 15 |
| q2 | 0.373 | 0.371 | 0.692 | 5 |
| q3 | 3.56 | 4.03 | 3.91 | 6 |
| q4 | 2.04 | 2.95 | 3178 | 445 |
| q5 | 4.68 | 5.11 | 8.03 | 8 |

q4 with statistics decodes no row: all 61,056 chunks are answered from
their statistics, in 2.0 to 2.9 ms against DuckDB's 445 ms. That is not a
faster scan: this store wrote the sums when it wrote the chunks, and the
query reads those. With statistics off every row is decoded, and q4 takes
3178 ms, 7.14x DuckDB's
time: the scan itself is still far from the 1.5x target, and so is q1's
(200 ms against 15 ms) when it cannot use statistics. A query that filters
inside chunks or asks for an aggregate the statistics do not hold runs at
the scan's speed.

Both systems returned the same answer to every query. DuckDB's times are
whole milliseconds, so the ratios of the small queries are coarse. The
steps were not quiet: one-minute loads of 5.45 to 7.34 (the 41 s load step
ran just before), a process of a desktop app at 34% to 73% of a core (category other:
the log cuts its path short) and the display server at 41% to
50% (`*.steps.txt`, the state before and after each step).

In those runs q4 ran `summary` over whole chunk values. It now runs
`count_and_size_sum` over the size-column keys (above), which the stores
of Dec 4 and Dec 8 do not have.

That path was timed on Dec 24 on a store loaded with the size-column
keys (`results/columnar/2026-12-24-size-scan/outcome.md`; a quiet laptop
under a HARD lock, five runs a step, medians): q4 with statistics off
182.5 and 141.6 ms in its two passes, DuckDB 413 and 367 ms. Every size
was decoded (1,000,000,000 rows from 61,056 size columns) and no chunk
value was read. The store is 12.08 bytes a row on disk, of which the
size-column keys are 1.58. q1 with statistics off, which needs prices
and has no such copy, took 196.6 and 200.1 ms against DuckDB's 13 and 12.
