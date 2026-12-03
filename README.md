# storage-engine

A time-series and key-value storage engine built from scratch in Rust on a
log-structured merge tree: write-ahead log, skiplist memtable, SSTables with
block index and Bloom filters, leveled compaction, point reads and range
scans, crash recovery.

## Problem

The other systems in this portfolio (an exchange engine's tick stream and a
search engine's postings) need a store. Instead of adopting RocksDB, this
project builds the engine and measures it against RocksDB on the same
machine with the same harness, then grows it over four quarters into a
replicated, sharded, transactional database. Full design in
[DESIGN.md](DESIGN.md).

## Planned result (Dec 2026 to Feb 2027)

A single-node LSM engine that is within 2x of RocksDB on every YCSB core
workload (A to F), sustains 500k writes/s on one node, serves point reads at
p99 under 1 ms and scans 1M rows in under 500 ms, measured on an Apple M4
with a recorded noise floor. Results land in the table below when the
benchmark script produces them; nothing in that table is typed by hand.

## Results

Not yet measured. See `DESIGN.md` section 9 for the methodology.

## How to run

```bash
cargo build --release
cargo test
cargo run --release --bin ycsb -- --help
```

The RocksDB baseline is behind a feature flag so CI does not compile
RocksDB from source:

```bash
cargo run --release --features rocksdb-bench --bin ycsb -- --engine rocksdb --workload a
```

## Limits

Single node, single process, no transactions, no compression tuning. See
DESIGN.md sections 10 and 11.

## License

MIT.
