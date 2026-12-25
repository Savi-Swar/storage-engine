//! Columnar time-series path for tick data, stored in the LSM engine.
//!
//! Rows of one symbol are cut into chunks of up to `chunk_rows` ticks in
//! time order. A chunk is one engine value under the key
//!
//! ```text
//! tc/ | symbol u32 BE | last ts (i64, sign-flipped) BE | first ts (same) | n u32 BE
//! ```
//!
//! (`n` numbers the writer's chunks of that symbol, so two chunks that
//! hold only one repeated timestamp still get distinct keys)
//!
//! so the chunks of a symbol sort by time, and a range query for
//! `[t0, t1]` seeks to `(symbol, t0)`: the first chunk there is the first
//! whose last tick is at or after `t0`. The value is a header of chunk
//! statistics (row count, time and price range, first and last price, sum
//! of size, sum of price x size) followed by one encoded column per field:
//! timestamps, prices and order ids as zigzag varint deltas, sizes as
//! varints, event type and direction as raw bytes. A query decodes only
//! the columns it needs, and a chunk that lies entirely inside the query's
//! time range answers count/sum/min/max/first/last/VWAP from its header
//! without decoding anything (`Query::use_stats`, on by default; the
//! benchmark reports both).
//!
//! The statistics are also stored on their own, under `ts/` and the same
//! key suffix, written in the same batch as the chunk. A query with
//! `use_stats` scans those small values and reads a chunk only when it
//! has to decode it, so an aggregate answered from statistics alone (a
//! per-symbol count over all time) reads about 100 bytes per chunk instead
//! of the whole chunk. Chunk sets written before the statistics keys
//! existed must be reloaded; a query that finds chunks but no statistics
//! keys for its symbol says so instead of answering, and a writer refuses
//! to add chunks to such a symbol, so no symbol has statistics for only
//! some of its chunks. A query reads the statistics and any chunk it loads
//! from one snapshot.
//!
//! The size column is stored a second time on its own, under `tz/` and the
//! same key suffix, in the same batch again. `Query::count_and_size_sum`
//! without statistics scans those values, which hold nothing but sizes,
//! beside the chunk keys (keys only), and reads a chunk only when the
//! query's range cuts it (it then needs the timestamps) or when the chunk
//! has no `tz/` key because it was written before they existed.
//!
//! Design and measurements: `docs/columnar.md`.

pub mod encode;
pub mod gen;

use crate::db::{Db, Snapshot, WriteOp};
use crate::error::{corrupt, Result};
use encode::{get_varint, put_varint, sum_varints_u32, unzigzag, zigzag};

/// One order-book event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tick {
    /// Nanoseconds since the epoch of the data set.
    pub ts: i64,
    pub typ: u8,
    pub order_id: u64,
    pub size: u32,
    pub price: i64,
    pub direction: i8,
}

const PREFIX: &[u8] = b"tc/";
/// Statistics keys: `STATS_PREFIX` and the chunk key's suffix.
const STATS_PREFIX: &[u8] = b"ts/";
/// Size-column keys: `SIZE_PREFIX` and the chunk key's suffix.
const SIZE_PREFIX: &[u8] = b"tz/";
const MAGIC: u8 = 0xC1;
const SIZE_MAGIC: u8 = 0xC2;
/// Magic and row count, before the sizes of a size-column value.
const SIZE_HEADER: usize = 1 + 4;
/// Symbol, last and first timestamp, chunk number: a chunk key after its
/// prefix. Statistics and size-column keys end in the same bytes.
const SUFFIX_LEN: usize = 4 + 8 + 8 + 4;

fn flip(ts: i64) -> [u8; 8] {
    ((ts as u64) ^ (1u64 << 63)).to_be_bytes()
}

/// Chunk key. `chunk_key(s, t0, i64::MIN, 0)` is a seek target that sorts
/// before every chunk of `s` whose last tick is at or after `t0`.
pub fn chunk_key(symbol: u32, last: i64, first: i64, n: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX.len() + 24);
    k.extend_from_slice(PREFIX);
    k.extend_from_slice(&symbol.to_be_bytes());
    k.extend_from_slice(&flip(last));
    k.extend_from_slice(&flip(first));
    k.extend_from_slice(&n.to_be_bytes());
    k
}

fn symbol_end(symbol: u32) -> Vec<u8> {
    range_end(PREFIX, symbol)
}

/// The end of the statistics keys of `symbol`. Not `stats_key(&symbol_end(..))`:
/// for the last symbol that bound is `tc0`, which has no chunk-key suffix.
fn stats_end(symbol: u32) -> Vec<u8> {
    range_end(STATS_PREFIX, symbol)
}

/// `prefix` and the next symbol, or past every key under `prefix` for the
/// last symbol (`tc/` becomes `tc0`).
fn range_end(prefix: &[u8], symbol: u32) -> Vec<u8> {
    let mut k = prefix.to_vec();
    match symbol.checked_add(1) {
        Some(s) => k.extend_from_slice(&s.to_be_bytes()),
        None => *k.last_mut().unwrap() += 1,
    }
    k
}

/// The statistics key of a chunk key (or of a seek or end bound).
fn stats_key(chunk_key: &[u8]) -> Vec<u8> {
    let mut k = STATS_PREFIX.to_vec();
    k.extend_from_slice(&chunk_key[PREFIX.len()..]);
    k
}

/// The chunk key of a statistics key.
fn chunk_key_of(stats_key: &[u8]) -> Vec<u8> {
    let mut k = PREFIX.to_vec();
    k.extend_from_slice(&stats_key[STATS_PREFIX.len()..]);
    k
}

/// The size-column key of a chunk key (or of a seek bound).
fn size_key(chunk_key: &[u8]) -> Vec<u8> {
    let mut k = SIZE_PREFIX.to_vec();
    k.extend_from_slice(&chunk_key[PREFIX.len()..]);
    k
}

/// The first and last tick time in a key suffix (a chunk, statistics or
/// size-column key without its prefix).
fn suffix_times(suffix: &[u8]) -> Result<(i64, i64)> {
    if suffix.len() != SUFFIX_LEN {
        return corrupt("tick chunk key of the wrong length");
    }
    let unflip = |at: usize| {
        (u64::from_be_bytes(suffix[at..at + 8].try_into().unwrap()) ^ (1u64 << 63)) as i64
    };
    Ok((unflip(12), unflip(4)))
}

/// The value stored under a chunk's size-column key: a magic byte, the row
/// count, and the chunk's size column as it is in the chunk (one varint a
/// row).
pub fn size_column_value(chunk: &Chunk<'_>) -> Vec<u8> {
    let col = chunk.cols[2];
    let mut v = Vec::with_capacity(SIZE_HEADER + col.len());
    v.push(SIZE_MAGIC);
    v.extend_from_slice(&chunk.stats.rows.to_le_bytes());
    v.extend_from_slice(col);
    v
}

/// Decode every size of a size column of `rows` rows; returns their sum.
fn sum_sizes(col: &[u8], rows: u32) -> Result<u64> {
    match sum_varints_u32(col) {
        Some((n, sum)) if n == rows as u64 => Ok(sum),
        _ => corrupt("size column"),
    }
}

/// Decode every size of a size-column value; returns the row count and the
/// sum of the sizes.
fn sum_size_value(v: &[u8]) -> Result<(u64, u64)> {
    if v.len() < SIZE_HEADER || v[0] != SIZE_MAGIC {
        return corrupt("bad tick size column");
    }
    let rows = u32::from_le_bytes(v[1..SIZE_HEADER].try_into().unwrap());
    Ok((rows as u64, sum_sizes(&v[SIZE_HEADER..], rows)?))
}

/// Per-chunk statistics stored in the header.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChunkStats {
    pub rows: u32,
    pub ts_min: i64,
    pub ts_max: i64,
    pub price_min: i64,
    pub price_max: i64,
    pub first_price: i64,
    pub last_price: i64,
    pub size_sum: u64,
    pub pv_sum: i128,
}

/// Magic, rows, eight i64 fields (one reserved) and the i128: the part of
/// the header a statistics key stores.
const STATS_LEN: usize = 1 + 4 + 8 * 8 + 16;
const HEADER: usize = STATS_LEN + 4 * 6;

impl ChunkStats {
    /// Parse the statistics at the start of `b` (a chunk value or a
    /// statistics value).
    pub fn parse(b: &[u8]) -> Result<ChunkStats> {
        if b.len() < STATS_LEN || b[0] != MAGIC {
            return corrupt("bad tick chunk statistics");
        }
        let f = |i: usize| i64_at(b, 5 + 8 * i);
        Ok(ChunkStats {
            rows: u32::from_le_bytes(b[1..5].try_into().unwrap()),
            ts_min: f(0),
            ts_max: f(1),
            price_min: f(2),
            price_max: f(3),
            first_price: f(4),
            last_price: f(5),
            size_sum: f(6) as u64,
            pv_sum: i128::from_le_bytes(b[5 + 64..STATS_LEN].try_into().unwrap()),
        })
    }
}

/// Encode a chunk; `ticks` must be in time order.
pub fn encode_chunk(ticks: &[Tick]) -> Vec<u8> {
    assert!(!ticks.is_empty());
    let mut st = ChunkStats {
        rows: ticks.len() as u32,
        ts_min: ticks[0].ts,
        ts_max: ticks[ticks.len() - 1].ts,
        price_min: i64::MAX,
        price_max: i64::MIN,
        first_price: ticks[0].price,
        last_price: ticks[ticks.len() - 1].price,
        size_sum: 0,
        pv_sum: 0,
    };
    let mut cols: [Vec<u8>; 6] = Default::default();
    let (mut pts, mut ppx, mut poid) = (0i64, 0i64, 0u64);
    for t in ticks {
        st.price_min = st.price_min.min(t.price);
        st.price_max = st.price_max.max(t.price);
        st.size_sum += t.size as u64;
        st.pv_sum += t.price as i128 * t.size as i128;
        put_varint(&mut cols[0], zigzag(t.ts.wrapping_sub(pts)));
        pts = t.ts;
        put_varint(&mut cols[1], zigzag(t.price.wrapping_sub(ppx)));
        ppx = t.price;
        put_varint(&mut cols[2], t.size as u64);
        put_varint(&mut cols[3], zigzag(t.order_id.wrapping_sub(poid) as i64));
        poid = t.order_id;
        cols[4].push(t.typ);
        cols[5].push(t.direction as u8);
    }
    let mut out = Vec::with_capacity(HEADER + cols.iter().map(Vec::len).sum::<usize>());
    out.push(MAGIC);
    out.extend_from_slice(&st.rows.to_le_bytes());
    for x in [
        st.ts_min,
        st.ts_max,
        st.price_min,
        st.price_max,
        st.first_price,
        st.last_price,
        st.size_sum as i64,
    ] {
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.extend_from_slice(&0i64.to_le_bytes()); // reserved
    out.extend_from_slice(&st.pv_sum.to_le_bytes());
    for c in &cols {
        out.extend_from_slice(&(c.len() as u32).to_le_bytes());
    }
    for c in &cols {
        out.extend_from_slice(c);
    }
    out
}

/// A chunk value, parsed lazily: the header now, columns on demand.
pub struct Chunk<'a> {
    pub stats: ChunkStats,
    cols: [&'a [u8]; 6],
}

fn i64_at(b: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

impl<'a> Chunk<'a> {
    pub fn parse(b: &'a [u8]) -> Result<Chunk<'a>> {
        if b.len() < HEADER || b[0] != MAGIC {
            return corrupt("bad tick chunk header");
        }
        let stats = ChunkStats::parse(b)?;
        let mut at = STATS_LEN;
        let mut lens = [0usize; 6];
        for l in &mut lens {
            *l = u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as usize;
            at += 4;
        }
        let mut cols: [&[u8]; 6] = [&[]; 6];
        for (c, l) in cols.iter_mut().zip(lens) {
            *c = b.get(at..at + l).ok_or(crate::Error::Corruption(
                "tick chunk column past the end".into(),
            ))?;
            at += l;
        }
        Ok(Chunk { stats, cols })
    }

    fn deltas(&self, col: usize, out: &mut Vec<i64>) -> Result<()> {
        out.clear();
        let b = self.cols[col];
        let mut pos = 0;
        let mut acc = 0i64;
        for _ in 0..self.stats.rows {
            let d = get_varint(b, &mut pos)
                .ok_or_else(|| crate::Error::Corruption("tick column".into()))?;
            acc = acc.wrapping_add(unzigzag(d));
            out.push(acc);
        }
        Ok(())
    }

    pub fn timestamps(&self, out: &mut Vec<i64>) -> Result<()> {
        self.deltas(0, out)
    }

    pub fn prices(&self, out: &mut Vec<i64>) -> Result<()> {
        self.deltas(1, out)
    }

    pub fn sizes(&self, out: &mut Vec<u32>) -> Result<()> {
        out.clear();
        let b = self.cols[2];
        let mut pos = 0;
        for _ in 0..self.stats.rows {
            out.push(
                get_varint(b, &mut pos)
                    .ok_or_else(|| crate::Error::Corruption("size column".into()))?
                    as u32,
            );
        }
        Ok(())
    }

    /// Every field, for tests and exports.
    pub fn ticks(&self) -> Result<Vec<Tick>> {
        let (mut ts, mut px, mut sz, mut oid) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        self.timestamps(&mut ts)?;
        self.prices(&mut px)?;
        self.sizes(&mut sz)?;
        self.deltas(3, &mut oid)?;
        Ok((0..self.stats.rows as usize)
            .map(|i| Tick {
                ts: ts[i],
                typ: self.cols[4][i],
                order_id: oid[i] as u64,
                size: sz[i],
                price: px[i],
                direction: self.cols[5][i] as i8,
            })
            .collect())
    }
}

/// Buffers ticks per symbol and writes full chunks.
pub struct TsWriter<'db> {
    db: &'db Db,
    chunk_rows: usize,
    bufs: std::collections::HashMap<u32, Vec<Tick>>,
    seq: std::collections::HashMap<u32, u32>,
    /// The last tick time of each symbol this writer has seen, in a chunk
    /// already stored or one it wrote; a symbol is here once it passed
    /// `refuse_chunks_without_statistics`.
    last_ts: std::collections::HashMap<u32, Option<i64>>,
    pending: Vec<WriteOp>,
    /// Off only in `without_size_keys`.
    size_keys: bool,
    pub chunks: u64,
    /// Bytes of the chunk values.
    pub encoded_bytes: u64,
    /// Bytes of the size-column values, which repeat a part of the chunks.
    pub size_column_bytes: u64,
}

impl<'db> TsWriter<'db> {
    pub fn new(db: &'db Db, chunk_rows: usize) -> TsWriter<'db> {
        TsWriter {
            db,
            chunk_rows: chunk_rows.max(1),
            bufs: Default::default(),
            seq: Default::default(),
            last_ts: Default::default(),
            pending: Vec::new(),
            size_keys: true,
            chunks: 0,
            encoded_bytes: 0,
            size_column_bytes: 0,
        }
    }

    /// A writer that stores chunks and statistics but no size-column keys,
    /// as every writer did before those keys existed. For tests of such
    /// stores.
    #[doc(hidden)]
    pub fn without_size_keys(db: &'db Db, chunk_rows: usize) -> TsWriter<'db> {
        TsWriter {
            size_keys: false,
            ..TsWriter::new(db, chunk_rows)
        }
    }

    /// Append one tick; ticks of one symbol must arrive in time order, also
    /// across chunks and after the chunks already stored for it: a query
    /// stops at the first chunk that starts after its range, which is right
    /// only if a symbol's chunks do not overlap in time.
    pub fn append(&mut self, symbol: u32, t: Tick) -> Result<()> {
        if !self.last_ts.contains_key(&symbol) {
            refuse_chunks_without_statistics(self.db, symbol)?;
            let (last, n) = stored_end(self.db, symbol)?;
            self.last_ts.insert(symbol, last);
            self.seq.insert(symbol, n);
        }
        let buf = self.bufs.entry(symbol).or_default();
        let prev = buf.last().map(|x| x.ts).or(self.last_ts[&symbol]);
        if let Some(prev) = prev {
            if t.ts < prev {
                return Err(crate::Error::InvalidArgument(format!(
                    "symbol {symbol}: tick at {} after {prev}",
                    t.ts
                )));
            }
        }
        buf.push(t);
        if buf.len() >= self.chunk_rows {
            let ticks = std::mem::take(buf);
            self.emit(symbol, &ticks)?;
        }
        Ok(())
    }

    fn emit(&mut self, symbol: u32, ticks: &[Tick]) -> Result<()> {
        self.last_ts.insert(symbol, Some(ticks[ticks.len() - 1].ts));
        let v = encode_chunk(ticks);
        self.encoded_bytes += v.len() as u64;
        self.chunks += 1;
        let n = self.seq.entry(symbol).or_insert(0);
        *n += 1;
        let k = chunk_key(symbol, ticks[ticks.len() - 1].ts, ticks[0].ts, *n);
        // The statistics, the size column and the chunk go in one batch, so
        // none is ever visible without the others, to a reader or after a
        // crash (recovery drops a batch the log does not hold whole).
        if self.size_keys {
            let sizes = size_column_value(&Chunk::parse(&v)?);
            self.size_column_bytes += sizes.len() as u64;
            self.pending.push(WriteOp::Put(size_key(&k), sizes));
        }
        self.pending
            .push(WriteOp::Put(stats_key(&k), v[..STATS_LEN].to_vec()));
        self.pending.push(WriteOp::Put(k, v));
        // Sixteen chunks a batch: every chunk's keys are pushed before this
        // looks, so a chunk is never split over two batches.
        if self.pending.len() >= 16 * if self.size_keys { 3 } else { 2 } {
            self.db.write_batch(std::mem::take(&mut self.pending))?;
        }
        Ok(())
    }

    /// Write every partial chunk; returns the number of chunks and the bytes
    /// of their values.
    pub fn finish(self) -> Result<(u64, u64)> {
        let (chunks, bytes, _) = self.finish_with_size_bytes()?;
        Ok((chunks, bytes))
    }

    /// `finish`, and the bytes of the size-column values as a third number.
    pub fn finish_with_size_bytes(mut self) -> Result<(u64, u64, u64)> {
        let mut syms: Vec<u32> = self.bufs.keys().copied().collect();
        syms.sort();
        for s in syms {
            let ticks = std::mem::take(self.bufs.get_mut(&s).unwrap());
            if !ticks.is_empty() {
                self.emit(s, &ticks)?;
            }
        }
        if !self.pending.is_empty() {
            self.db.write_batch(std::mem::take(&mut self.pending))?;
        }
        Ok((self.chunks, self.encoded_bytes, self.size_column_bytes))
    }
}

/// Aggregates over one symbol and time range.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub rows: u64,
    pub size_sum: u64,
    pub pv_sum: i128,
    pub price_min: i64,
    pub price_max: i64,
    pub first_price: Option<i64>,
    pub last_price: Option<i64>,
}

impl Summary {
    fn new() -> Summary {
        Summary {
            price_min: i64::MAX,
            price_max: i64::MIN,
            ..Default::default()
        }
    }

    /// Volume-weighted average price.
    pub fn vwap(&self) -> Option<f64> {
        (self.size_sum > 0).then_some(self.pv_sum as f64 / self.size_sum as f64)
    }
}

/// One OHLC bar.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bar {
    pub start: i64,
    pub open: i64,
    pub high: i64,
    pub low: i64,
    pub close: i64,
    pub volume: u64,
    pub rows: u64,
}

/// Counters of what a query touched.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueryStats {
    pub chunks: u64,
    /// Chunks answered from the header alone.
    pub from_stats: u64,
    pub rows_decoded: u64,
    /// Chunk values read, by a scan over chunks or by key.
    pub chunk_values: u64,
    /// Size-column values whose sizes answered for their chunk.
    pub size_values: u64,
}

impl QueryStats {
    /// Add another query's counters.
    pub fn add(&mut self, o: &QueryStats) {
        self.chunks += o.chunks;
        self.from_stats += o.from_stats;
        self.rows_decoded += o.rows_decoded;
        self.chunk_values += o.chunk_values;
        self.size_values += o.size_values;
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Query {
    pub symbol: u32,
    /// Inclusive bounds.
    pub t0: i64,
    pub t1: i64,
    pub use_stats: bool,
}

impl Query {
    pub fn all(symbol: u32) -> Query {
        Query {
            symbol,
            t0: i64::MIN,
            t1: i64::MAX,
            use_stats: true,
        }
    }

    /// Call `f(stats, chunk, inside_range, chunk_key, snapshot)` for every chunk that
    /// may hold rows in range; returns how many, and how many chunk values
    /// it read for them. `chunk` is `None` when the
    /// chunk is inside the range and `use_stats` is set: `f` then has only
    /// the statistics, read from their own key, and reads the chunk at
    /// `chunk_key` (`load_chunk`, through `snapshot`) if it needs the rows
    /// after all. Otherwise it is the parsed chunk.
    fn for_each_chunk(
        &self,
        db: &Db,
        mut f: impl FnMut(&ChunkStats, Option<&Chunk<'_>>, bool, &[u8], &Snapshot) -> Result<()>,
    ) -> Result<(u64, u64)> {
        let mut n = 0;
        let mut read = 0;
        let start = chunk_key(self.symbol, self.t0, i64::MIN, 0);
        let end = symbol_end(self.symbol);
        // One view for the statistics and every chunk loaded after them.
        let snap = db.snapshot();
        if !self.use_stats {
            for kv in db.scan_at(&snap, Some(&start), Some(&end))? {
                let (k, v) = kv?;
                let c = Chunk::parse(&v)?;
                if c.stats.ts_min > self.t1 {
                    break;
                }
                n += 1;
                let inside = self.t0 <= c.stats.ts_min && c.stats.ts_max <= self.t1;
                f(&c.stats, Some(&c), inside, &k, &snap)?;
            }
            return Ok((n, n));
        }
        let (sstart, send) = (stats_key(&start), stats_end(self.symbol));
        for kv in db.scan_at(&snap, Some(&sstart), Some(&send))? {
            let (k, v) = kv?;
            let st = ChunkStats::parse(&v)?;
            if st.ts_min > self.t1 {
                break;
            }
            n += 1;
            let inside = self.t0 <= st.ts_min && st.ts_max <= self.t1;
            let ck = chunk_key_of(&k);
            if inside {
                f(&st, None, true, &ck, &snap)?;
                continue;
            }
            let cv = load_chunk(db, &snap, &ck)?;
            read += 1;
            f(&st, Some(&Chunk::parse(&cv)?), false, &ck, &snap)?;
        }
        if n == 0 {
            // A chunk set from before the statistics keys has chunks but no
            // statistics: answering from the (empty) statistics would be wrong.
            if let Some(kv) = db.scan_at(&snap, Some(&start), Some(&end))?.next() {
                let (_, v) = kv?;
                if Chunk::parse(&v)?.stats.ts_min <= self.t1 {
                    return Err(crate::Error::InvalidArgument(format!(
                        "symbol {}: tick chunks have no statistics keys (written before they existed); reload the chunks",
                        self.symbol
                    )));
                }
            }
        }
        Ok((n, read))
    }

    /// Count and sum(size).
    ///
    /// With `use_stats` a chunk inside the range answers from its
    /// statistics, as in `summary`. Without, no statistics key is read and
    /// every row's size is decoded. The chunks are the chunk keys of the
    /// symbol, the same set `summary` scans without statistics, read with
    /// `Db::scan_keys_at`, which yields the keys and does not read a chunk
    /// whose data block holds nothing else. Whether a chunk is inside the
    /// range is read from its key, which holds its first and last tick
    /// time. A chunk inside the range is answered from its size column,
    /// found beside it in a scan of the size-column keys. A chunk the range
    /// cuts is loaded for its timestamps and filtered row by row, and so is
    /// a chunk that has no size-column key (one written before they
    /// existed), for its sizes. A size column with no chunk key is an
    /// error, as is a loaded chunk whose times are not its key's.
    pub fn count_and_size_sum(&self, db: &Db, qs: &mut QueryStats) -> Result<(u64, u64)> {
        let (mut rows, mut size_sum) = (0u64, 0u64);
        let (mut ts, mut sz) = (Vec::new(), Vec::new());
        // Count and sum the rows of a loaded chunk: the sizes alone if the
        // chunk is inside the range, else the rows whose timestamp is.
        let mut decode = |c: &Chunk<'_>, inside: bool| -> Result<(u64, u64)> {
            if inside {
                return Ok((c.stats.rows as u64, sum_sizes(c.cols[2], c.stats.rows)?));
            }
            c.timestamps(&mut ts)?;
            c.sizes(&mut sz)?;
            let (mut r, mut s) = (0u64, 0u64);
            for i in 0..ts.len() {
                if ts[i] < self.t0 || ts[i] > self.t1 {
                    continue;
                }
                r += 1;
                s += sz[i] as u64;
            }
            Ok((r, s))
        };
        if !self.use_stats {
            // The chunk keys say which chunks exist, as they do for
            // `summary` without statistics; this scan asks for the keys
            // only and so does not read a chunk whose data block holds
            // nothing else. The size-column keys run beside them in the
            // same order.
            let start = chunk_key(self.symbol, self.t0, i64::MIN, 0);
            let snap = db.snapshot();
            let chunks = db.scan_keys_at(&snap, Some(&start), Some(&symbol_end(self.symbol)))?;
            let mut sizes = db
                .scan_at(
                    &snap,
                    Some(&size_key(&start)),
                    Some(&range_end(SIZE_PREFIX, self.symbol)),
                )?
                .fuse();
            let mut next_sizes: Option<(Vec<u8>, Vec<u8>)> = None;
            let mut past_range = false;
            for k in chunks {
                let k = k?;
                let suffix = &k[PREFIX.len()..];
                let (first, last) = suffix_times(suffix)?;
                // This chunk's size column, if it has one. Both scans run in
                // key order, so it is the next one or there is none; a size
                // column that sorts before this chunk belongs to no chunk.
                if next_sizes.is_none() {
                    next_sizes = sizes.next().transpose()?;
                }
                let column = match &next_sizes {
                    None => None,
                    Some((sk, _)) => match sk[SIZE_PREFIX.len()..].cmp(suffix) {
                        std::cmp::Ordering::Less => return corrupt(SIZE_COLUMN_WITHOUT_CHUNK),
                        std::cmp::Ordering::Equal => next_sizes.take().map(|kv| kv.1),
                        std::cmp::Ordering::Greater => None,
                    },
                };
                if first > self.t1 {
                    past_range = true;
                    break;
                }
                qs.chunks += 1;
                let inside = self.t0 <= first && last <= self.t1;
                match column {
                    Some(v) if inside => {
                        let (r, s) = sum_size_value(&v)?;
                        qs.size_values += 1;
                        qs.rows_decoded += r;
                        rows += r;
                        size_sum += s;
                    }
                    _ => {
                        let cv = load_chunk(db, &snap, &k)?;
                        let c = Chunk::parse(&cv)?;
                        // `inside` came from the key.
                        if (c.stats.ts_min, c.stats.ts_max) != (first, last) {
                            return corrupt("tick chunk key and header disagree");
                        }
                        let (r, s) = decode(&c, inside)?;
                        qs.chunk_values += 1;
                        qs.rows_decoded += c.stats.rows as u64;
                        rows += r;
                        size_sum += s;
                    }
                }
            }
            // After the symbol's last chunk no size column may follow.
            if !past_range && (next_sizes.is_some() || sizes.next().transpose()?.is_some()) {
                return corrupt(SIZE_COLUMN_WITHOUT_CHUNK);
            }
            return Ok((rows, size_sum));
        }
        let (n, read) = self.for_each_chunk(db, |st, chunk, inside, _, _| {
            let Some(c) = chunk else {
                debug_assert!(inside && self.use_stats);
                qs.from_stats += 1;
                rows += st.rows as u64;
                size_sum += st.size_sum;
                return Ok(());
            };
            let (r, s) = decode(c, inside)?;
            qs.rows_decoded += c.stats.rows as u64;
            rows += r;
            size_sum += s;
            Ok(())
        })?;
        qs.chunks += n;
        qs.chunk_values += read;
        Ok((rows, size_sum))
    }

    /// count, sum(size), min/max/first/last price and VWAP.
    pub fn summary(&self, db: &Db, qs: &mut QueryStats) -> Result<Summary> {
        let mut s = Summary::new();
        let (mut ts, mut px, mut sz) = (Vec::new(), Vec::new(), Vec::new());
        let (n, read) = self.for_each_chunk(db, |st, chunk, inside, _, _| {
            let Some(c) = chunk else {
                debug_assert!(inside && self.use_stats);
                qs.from_stats += 1;
                s.rows += st.rows as u64;
                s.size_sum += st.size_sum;
                s.pv_sum += st.pv_sum;
                s.price_min = s.price_min.min(st.price_min);
                s.price_max = s.price_max.max(st.price_max);
                s.first_price.get_or_insert(st.first_price);
                s.last_price = Some(st.last_price);
                return Ok(());
            };
            c.timestamps(&mut ts)?;
            c.prices(&mut px)?;
            c.sizes(&mut sz)?;
            qs.rows_decoded += ts.len() as u64;
            for i in 0..ts.len() {
                if ts[i] < self.t0 || ts[i] > self.t1 {
                    continue;
                }
                s.rows += 1;
                s.size_sum += sz[i] as u64;
                s.pv_sum += px[i] as i128 * sz[i] as i128;
                s.price_min = s.price_min.min(px[i]);
                s.price_max = s.price_max.max(px[i]);
                s.first_price.get_or_insert(px[i]);
                s.last_price = Some(px[i]);
            }
            Ok(())
        })?;
        qs.chunks += n;
        qs.chunk_values += read;
        Ok(s)
    }

    /// OHLC bars of `width` nanoseconds (bucket = floor(ts / width)).
    pub fn bars(&self, db: &Db, width: i64, qs: &mut QueryStats) -> Result<Vec<Bar>> {
        let mut out: Vec<Bar> = Vec::new();
        let (mut ts, mut px, mut sz) = (Vec::new(), Vec::new(), Vec::new());
        let (n, read) = self.for_each_chunk(db, |st, chunk, inside, ck, snap| {
            let b0 = st.ts_min.div_euclid(width);
            let b1 = st.ts_max.div_euclid(width);
            if inside && self.use_stats && b0 == b1 {
                // The whole chunk falls in one bar.
                qs.from_stats += 1;
                push_bar(
                    &mut out,
                    b0 * width,
                    st.first_price,
                    st.price_max,
                    st.price_min,
                    st.last_price,
                    st.size_sum,
                    st.rows as u64,
                );
                return Ok(());
            }
            // Spans bars: decode, reading the chunk if only its statistics
            // came with it.
            let fetched;
            let parsed;
            let c = match chunk {
                Some(c) => c,
                None => {
                    fetched = load_chunk(db, snap, ck)?;
                    qs.chunk_values += 1;
                    parsed = Chunk::parse(&fetched)?;
                    &parsed
                }
            };
            c.timestamps(&mut ts)?;
            c.prices(&mut px)?;
            c.sizes(&mut sz)?;
            qs.rows_decoded += ts.len() as u64;
            for i in 0..ts.len() {
                if ts[i] < self.t0 || ts[i] > self.t1 {
                    continue;
                }
                let start = ts[i].div_euclid(width) * width;
                push_bar(&mut out, start, px[i], px[i], px[i], px[i], sz[i] as u64, 1);
            }
            Ok(())
        })?;
        qs.chunks += n;
        qs.chunk_values += read;
        Ok(out)
    }

    /// Every tick in range (for tests and export).
    pub fn ticks(&self, db: &Db) -> Result<Vec<Tick>> {
        let mut out = Vec::new();
        self.for_each_chunk(db, |_, chunk, _, ck, snap| {
            let fetched;
            let ticks = match chunk {
                Some(c) => c.ticks()?,
                None => {
                    fetched = load_chunk(db, snap, ck)?;
                    Chunk::parse(&fetched)?.ticks()?
                }
            };
            out.extend(
                ticks
                    .into_iter()
                    .filter(|t| self.t0 <= t.ts && t.ts <= self.t1),
            );
            Ok(())
        })?;
        Ok(out)
    }
}

/// Read the chunk at `key`, whose statistics or key were just read through
/// `snap`.
fn load_chunk(db: &Db, snap: &Snapshot, key: &[u8]) -> Result<Vec<u8>> {
    db.get_at(snap, key)?
        .map_or_else(|| corrupt("tick chunk statistics without their chunk"), Ok)
}

const SIZE_COLUMN_WITHOUT_CHUNK: &str = "tick size column without its chunk";

/// The last tick time among `symbol`'s stored chunks and the largest chunk
/// number they use (0 when there are none), read from the statistics keys:
/// a writer continues after both, so its chunks neither overlap the stored
/// ones in time nor reuse a key.
fn stored_end(db: &Db, symbol: u32) -> Result<(Option<i64>, u32)> {
    let start = stats_key(&chunk_key(symbol, i64::MIN, i64::MIN, 0));
    let (mut last, mut n) = (None, 0);
    for kv in db.scan(Some(&start), Some(&stats_end(symbol)))? {
        let (k, _) = kv?;
        let at = STATS_PREFIX.len() + 4;
        let flipped = u64::from_be_bytes(k[at..at + 8].try_into().unwrap());
        last = Some((flipped ^ (1u64 << 63)) as i64);
        n = n.max(u32::from_be_bytes(k[at + 16..at + 20].try_into().unwrap()));
    }
    Ok((last, n))
}

/// A symbol whose chunks were written before the statistics keys existed
/// must be reloaded, not added to: a statistics query would answer from the
/// new chunks' statistics alone and miss the old chunks' rows.
fn refuse_chunks_without_statistics(db: &Db, symbol: u32) -> Result<()> {
    let (start, end) = (chunk_key(symbol, i64::MIN, i64::MIN, 0), symbol_end(symbol));
    if db.scan(Some(&start), Some(&end))?.next().is_none() {
        return Ok(());
    }
    let (sstart, send) = (stats_key(&start), stats_end(symbol));
    if db.scan(Some(&sstart), Some(&send))?.next().is_some() {
        return Ok(());
    }
    Err(crate::Error::InvalidArgument(format!(
        "symbol {symbol}: has tick chunks without statistics keys (written before they existed); reload the symbol instead of adding to it"
    )))
}

#[allow(clippy::too_many_arguments)]
fn push_bar(
    out: &mut Vec<Bar>,
    start: i64,
    open: i64,
    high: i64,
    low: i64,
    close: i64,
    volume: u64,
    rows: u64,
) {
    match out.last_mut() {
        Some(b) if b.start == start => {
            b.high = b.high.max(high);
            b.low = b.low.min(low);
            b.close = close;
            b.volume += volume;
            b.rows += rows;
        }
        _ => out.push(Bar {
            start,
            open,
            high,
            low,
            close,
            volume,
            rows,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ticks(n: usize, seed: u64) -> Vec<Tick> {
        let mut x = seed | 1;
        let mut ts = 1_000_000_000i64;
        let mut px = 2_000_000i64;
        (0..n)
            .map(|i| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                ts += (x % 50_000_000) as i64;
                px += (x >> 20) as i64 % 301 - 150;
                Tick {
                    ts,
                    typ: 1 + (x % 5) as u8,
                    order_id: 1_000 + i as u64 * 3 + (x % 2),
                    size: 1 + (x % 400) as u32,
                    price: px,
                    direction: if x & 2 == 0 { 1 } else { -1 },
                }
            })
            .collect()
    }

    #[test]
    fn chunk_round_trip_and_stats() {
        let t = ticks(5000, 7);
        let v = encode_chunk(&t);
        let c = Chunk::parse(&v).unwrap();
        assert_eq!(c.ticks().unwrap(), t);
        assert_eq!(c.stats.rows, 5000);
        assert_eq!(
            c.stats.size_sum,
            t.iter().map(|x| x.size as u64).sum::<u64>()
        );
        assert_eq!(c.stats.price_max, t.iter().map(|x| x.price).max().unwrap());
        assert_eq!(c.stats.first_price, t[0].price);
        // Varint deltas: under 12 bytes a row against 22 for the row store's
        // fixed-width value (plus its 19-byte key).
        assert!(v.len() < 5000 * 12, "{} bytes", v.len());
        assert!(Chunk::parse(&v[..v.len() - 1]).is_err());
    }

    #[test]
    fn keys_sort_by_symbol_then_time() {
        let a = chunk_key(1, -5, -9, 1);
        let b = chunk_key(1, 3, 0, 2);
        let b2 = chunk_key(1, 3, 3, 3);
        let c = chunk_key(2, i64::MIN, i64::MIN, 0);
        assert!(a < b && b < b2 && b2 < c);
        assert!(chunk_key(1, 3, i64::MIN, 0) < b);
        assert!(b < symbol_end(1) && symbol_end(1) <= c);
    }

    #[test]
    fn vwap_is_none_without_volume_and_the_weighted_mean_with_it() {
        // then_some evaluates the division even when size_sum is 0; for f64
        // that is NaN, never a panic, and the result is still None.
        assert_eq!(Summary::new().vwap(), None);
        let s = Summary {
            size_sum: 4,
            pv_sum: 10,
            ..Summary::new()
        };
        assert_eq!(s.vwap(), Some(2.5));
    }
}
