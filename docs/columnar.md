# Columnar time-series path

Roadmap row (Jun to Aug): "Columnar time-series path for the tick data",
metric "tick-data aggregate queries within 1.5x of DuckDB on the same
1B-row set". Code: `src/ts/`, `src/bin/tsbench.rs`,
`scripts/duckdb_ticks.py`; tests: `tests/ts.rs` and the unit tests in
`src/ts/`.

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
an empty answer.

## Queries

`lsm::ts::Query { symbol, t0, t1, use_stats }`:

- `summary`: count, sum(size), min and max price, first and last price,
  and VWAP (sum(price × size) / sum(size));
- `bars(width)`: OHLC bars with volume, bucket = floor(ts / width).

A query decodes only the columns it needs (timestamps, prices, sizes).
With `use_stats`, a chunk that lies entirely inside `[t0, t1]` contributes
its header to a summary without decoding anything, and to a bar query
when the whole chunk falls in one bar. This is the same trick as zone
maps with pre-aggregates (Parquet column statistics, ClickHouse
projections). DuckDB keeps min and max per row group but not sums, so the
benchmark reports both modes: with header statistics and with every chunk
decoded.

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
symbols over eight threads.

Q3 needs open and close as the first and last tick of each minute.
LOBSTER data has many ticks with equal timestamps, so DuckDB breaks ties
by insertion order (`first(price ORDER BY ts, rowid)`), which is the
order the columnar store keeps.

## Results

The 1B-row run of Dec 4 is in the README, section "Benchmark slot of Dec 4",
with the records in `results/columnar/`. Four of the five queries are
faster than DuckDB; q4 (a per-symbol aggregate over every row) misses the
1.5x target because the scan returned whole chunk values to read their
headers. The statistics now have their own key (above), so q4 reads only
those; it has not been re-measured with them yet, and the Dec 4 numbers
are from before the change.
