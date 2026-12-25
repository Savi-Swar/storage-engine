//! The size-column keys (`tz/`) and `Query::count_and_size_sum`: the count
//! and the sum of sizes equal a row-by-row fold and `summary`'s, with and
//! without statistics, on stores with size-column keys, on stores written
//! before them, and on stores with both; without statistics the answer is
//! decoded from the rows, and for chunks inside the range from the size
//! column alone; every chunk of a new store has its size-column key.

use lsm::ts::gen::Day;
use lsm::ts::{
    chunk_key, encode_chunk, size_column_value, Chunk, ChunkStats, Query, QueryStats, Tick,
    TsWriter,
};
use lsm::{Db, Options};
use std::process::Command;

/// xorshift64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Sizes at every varint length boundary.
const EDGES: [u32; 6] = [0, 127, 128, 16_383, 16_384, u32::MAX];

/// `n` ticks in time order: runs of equal timestamps, sizes of every varint
/// length.
fn random_ticks(rng: &mut Rng, n: usize) -> Vec<Tick> {
    let mut ts = rng.below(2_000_000) as i64 - 1_000_000;
    (0..n)
        .map(|i| {
            if rng.below(4) != 0 {
                ts += 1 + rng.below(1_000) as i64;
            }
            let size = match rng.below(10) {
                0 => EDGES[rng.below(EDGES.len() as u64) as usize],
                1 => rng.next() as u32,
                2..=4 => rng.below(20_000) as u32,
                _ => rng.below(128) as u32,
            };
            Tick {
                ts,
                typ: 1 + rng.below(5) as u8,
                order_id: 1_000 + i as u64,
                size,
                price: 500_000 + rng.below(1_000) as i64,
                direction: if rng.below(2) == 0 { 1 } else { -1 },
            }
        })
        .collect()
}

/// Row by row.
fn reference(rows: &[Tick], t0: i64, t1: i64) -> (u64, u64) {
    let mut out = (0, 0);
    for t in rows {
        if t0 <= t.ts && t.ts <= t1 {
            out.0 += 1;
            out.1 += t.size as u64;
        }
    }
    out
}

/// All time, the data's own bounds, empty ranges before, after and inside
/// out, single ticks, whole chunks, and ranges that cut chunks.
fn ranges(rng: &mut Rng, rows: &[Tick], chunk_rows: usize) -> Vec<(i64, i64)> {
    let (lo, hi) = (rows[0].ts, rows[rows.len() - 1].ts);
    let mut r = vec![
        (i64::MIN, i64::MAX),
        (lo, hi),
        (hi + 1, i64::MAX),
        (i64::MIN, lo - 1),
        (hi, lo - 1),
        (lo, lo),
        (hi, hi),
    ];
    // One whole chunk, and the same chunk less its first or last timestamp.
    let k = rng.below(rows.len().div_ceil(chunk_rows) as u64) as usize;
    let (a, b) = (
        rows[k * chunk_rows].ts,
        rows[((k + 1) * chunk_rows).min(rows.len()) - 1].ts,
    );
    r.extend([(a, b), (a + 1, b), (a, b - 1)]);
    for _ in 0..12 {
        let i = rng.below(rows.len() as u64) as usize;
        let j = i + rng.below((rows.len() - i) as u64) as usize;
        // On ticks, and between them.
        r.push((rows[i].ts, rows[j].ts));
        r.push((
            rows[i].ts + rng.below(3) as i64,
            rows[j].ts - rng.below(3) as i64,
        ));
    }
    r
}

fn query(symbol: u32, t0: i64, t1: i64, use_stats: bool) -> Query {
    Query {
        symbol,
        t0,
        t1,
        use_stats,
    }
}

/// `count_and_size_sum` and its counters.
fn count(db: &Db, q: Query) -> ((u64, u64), QueryStats) {
    let mut qs = QueryStats::default();
    let r = q
        .count_and_size_sum(db, &mut qs)
        .unwrap_or_else(|e| panic!("{q:?}: {e}"));
    (r, qs)
}

/// Every range of `ranges`, with and without statistics, against the
/// row-by-row reference and against `summary`.
fn check_symbol(db: &Db, rng: &mut Rng, symbol: u32, rows: &[Tick], chunk_rows: usize, what: &str) {
    for (t0, t1) in ranges(rng, rows, chunk_rows) {
        let want = reference(rows, t0, t1);
        for use_stats in [true, false] {
            let q = query(symbol, t0, t1, use_stats);
            let at = format!("{what}: symbol {symbol} [{t0}, {t1}] statistics {use_stats}");
            let (got, qs) = count(db, q);
            assert_eq!(got, want, "{at}");
            let mut sqs = QueryStats::default();
            let s = q.summary(db, &mut sqs).unwrap();
            assert_eq!((s.rows, s.size_sum), want, "summary, {at}");
            // The same chunks, and the same chunks decoded or answered from
            // statistics, as `summary`.
            assert_eq!(qs.chunks, sqs.chunks, "{at}");
            assert_eq!(qs.from_stats, sqs.from_stats, "{at}");
            assert_eq!(qs.rows_decoded, sqs.rows_decoded, "{at}");
            assert_eq!(
                qs.chunks,
                qs.from_stats + qs.chunk_values + qs.size_values,
                "each chunk is answered from one place, {at}"
            );
            if use_stats {
                assert_eq!(qs.size_values, 0, "{at}");
            } else {
                assert_eq!(qs.from_stats, 0, "{at}");
                assert!(qs.rows_decoded >= want.0, "{at}");
            }
        }
    }
}

#[test]
fn count_and_size_sum_equals_a_row_by_row_reference_on_random_ticks() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut partial_last_chunks = 0;
    for round in 0..12 {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        let chunk_rows = 1 + rng.below(300) as usize;
        // The last symbol there is: its key range ends at the prefix's end.
        let symbols = [0u32, 1, 7, u32::MAX];
        let rows: Vec<Vec<Tick>> = symbols
            .iter()
            .map(|_| {
                let n = 1 + rng.below(2_500) as usize;
                random_ticks(&mut rng, n)
            })
            .collect();
        partial_last_chunks += rows.iter().filter(|r| r.len() % chunk_rows != 0).count();
        // Interleave symbols, as a feed would.
        let mut w = TsWriter::new(&db, chunk_rows);
        for i in 0..rows.iter().map(Vec::len).max().unwrap() {
            for (s, r) in symbols.iter().zip(&rows) {
                if let Some(t) = r.get(i) {
                    w.append(*s, *t).unwrap();
                }
            }
        }
        w.finish().unwrap();
        if round % 2 == 1 {
            db.compact_all().unwrap();
        }
        for (s, r) in symbols.iter().zip(&rows) {
            let what = format!("round {round}, chunks of {chunk_rows}");
            check_symbol(&db, &mut rng, *s, r, chunk_rows, &what);
            // All time without statistics: every row's size decoded, from
            // the size column alone.
            let ((n, _), qs) = count(&db, query(*s, i64::MIN, i64::MAX, false));
            assert_eq!(n, r.len() as u64);
            assert_eq!(qs.chunks, r.len().div_ceil(chunk_rows) as u64);
            assert_eq!(qs.size_values, qs.chunks);
            assert_eq!(qs.chunk_values, 0);
            assert_eq!(qs.rows_decoded, r.len() as u64);
        }
        // A symbol with no ticks.
        for use_stats in [true, false] {
            let (got, qs) = count(&db, query(3, i64::MIN, i64::MAX, use_stats));
            assert_eq!((got, qs), ((0, 0), QueryStats::default()));
        }
    }
    assert!(
        partial_last_chunks >= 24,
        "{partial_last_chunks} symbols ended in a partial chunk"
    );
}

/// Three symbols of synthetic ticks in chunks of 1,000 with a partial last
/// chunk each.
const SYMBOLS: u32 = 3;
const ROWS: u64 = 20_500;
const CHUNKS: u64 = 21;

fn load(db: &Db) -> Vec<Vec<Tick>> {
    let day = Day::synthetic();
    let rows: Vec<Vec<Tick>> = (0..SYMBOLS)
        .map(|s| day.symbol_ticks(s, ROWS).collect())
        .collect();
    let mut w = TsWriter::new(db, 1_000);
    for i in 0..ROWS as usize {
        for (s, r) in rows.iter().enumerate() {
            w.append(s as u32, r[i]).unwrap();
        }
    }
    w.finish().unwrap();
    rows
}

/// Every `(key suffix, value)` under `prefix`.
fn entries(db: &Db, prefix: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut end = prefix.to_vec();
    *end.last_mut().unwrap() += 1;
    db.scan(Some(prefix), Some(&end))
        .unwrap()
        .map(|kv| {
            let (k, v) = kv.unwrap();
            (k[prefix.len()..].to_vec(), v)
        })
        .collect()
}

#[test]
fn without_statistics_a_covered_chunk_is_answered_from_its_size_column_alone() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let rows = load(&db);
    for (s, r) in rows.iter().enumerate() {
        let s = s as u32;
        let all = reference(r, i64::MIN, i64::MAX);
        let (got, qs) = count(&db, query(s, i64::MIN, i64::MAX, false));
        assert_eq!(got, all);
        assert_eq!(
            qs,
            QueryStats {
                chunks: CHUNKS,
                from_stats: 0,
                rows_decoded: ROWS,
                chunk_values: 0,
                size_values: CHUNKS,
            }
        );
        // The counter counts: `summary` reads every chunk value for the
        // same rows.
        let mut sqs = QueryStats::default();
        query(s, i64::MIN, i64::MAX, false)
            .summary(&db, &mut sqs)
            .unwrap();
        assert_eq!((sqs.chunk_values, sqs.size_values), (CHUNKS, 0));

        // A range that cuts its first and its last chunk: those two are
        // read for their timestamps, the 5 between them are not.
        let (t0, t1) = (r[2_500].ts, r[8_499].ts);
        assert!(r[2_499].ts < t0 && t1 < r[8_500].ts);
        let (got, qs) = count(&db, query(s, t0, t1, false));
        assert_eq!(got, reference(r, t0, t1));
        assert_eq!(got.0, 6_000);
        assert_eq!(
            qs,
            QueryStats {
                chunks: 7,
                from_stats: 0,
                rows_decoded: 7_000,
                chunk_values: 2,
                size_values: 5,
            }
        );
        // With statistics, as `summary`: the chunks inside from statistics.
        let (got, qs) = count(&db, query(s, t0, t1, true));
        assert_eq!(got, reference(r, t0, t1));
        assert_eq!(
            qs,
            QueryStats {
                chunks: 7,
                from_stats: 5,
                rows_decoded: 2_000,
                chunk_values: 2,
                size_values: 0,
            }
        );
        let (got, qs) = count(&db, query(s, i64::MIN, i64::MAX, true));
        assert_eq!(got, all);
        assert_eq!(
            qs,
            QueryStats {
                chunks: CHUNKS,
                from_stats: CHUNKS,
                ..Default::default()
            }
        );
    }

    // Not only a counter: with symbol 1's chunk values replaced by bytes
    // that are no chunk, the query that reads none of them still answers,
    // and one that cuts a chunk fails instead of answering without it.
    let r = &rows[1];
    for (suffix, _) in entries(&db, b"tc/") {
        if suffix[..4] == 1u32.to_be_bytes() {
            db.put(&[b"tc/".as_slice(), &suffix].concat(), b"not a chunk")
                .unwrap();
        }
    }
    let (got, qs) = count(&db, query(1, i64::MIN, i64::MAX, false));
    assert_eq!(got, reference(r, i64::MIN, i64::MAX));
    assert_eq!((qs.size_values, qs.chunk_values), (CHUNKS, 0));
    // Whole chunks 2 to 4.
    let (got, _) = count(&db, query(1, r[2_000].ts, r[4_999].ts, false));
    assert_eq!(got.0, 3_000);
    let mut qs = QueryStats::default();
    let e = query(1, r[2_500].ts, r[4_999].ts, false)
        .count_and_size_sum(&db, &mut qs)
        .unwrap_err()
        .to_string();
    assert!(e.contains("bad tick chunk header"), "{e}");
}

/// `v` with the statistics' sum of sizes (the seventh i64 field) replaced.
fn with_size_sum(v: &[u8], size_sum: u64) -> Vec<u8> {
    let mut v = v.to_vec();
    v[5 + 8 * 6..5 + 8 * 7].copy_from_slice(&size_sum.to_le_bytes());
    assert_eq!(ChunkStats::parse(&v).unwrap().size_sum, size_sum);
    v
}

#[test]
fn without_statistics_the_sum_is_decoded_from_the_rows_not_read() {
    // Chunks whose stored sums are wrong, in the statistics key and in the
    // chunk's own header: a query without statistics must not see them.
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(4, 300).collect();
    let truth = reference(&ticks, i64::MIN, i64::MAX);
    for (size_keys, lie_in_header) in [(true, false), (true, true), (false, true), (false, false)] {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        for (n, part) in ticks.chunks(100).enumerate() {
            let k = chunk_key(4, part[99].ts, part[0].ts, n as u32 + 1);
            let v = encode_chunk(part);
            let suffix = &k[3..];
            if size_keys {
                let sizes = size_column_value(&Chunk::parse(&v).unwrap());
                db.put(&[b"tz/".as_slice(), suffix].concat(), &sizes)
                    .unwrap();
            }
            db.put(
                &[b"ts/".as_slice(), suffix].concat(),
                &with_size_sum(&v[..85], 1_000_000),
            )
            .unwrap();
            let v = if lie_in_header {
                with_size_sum(&v, 2_000_000)
            } else {
                v
            };
            db.put(&k, &v).unwrap();
        }
        let at = format!("size keys {size_keys}, header {lie_in_header}");
        // Statistics on: the stored sums, as asked for.
        let (got, qs) = count(&db, query(4, i64::MIN, i64::MAX, true));
        assert_eq!(got, (300, 3_000_000), "{at}");
        assert_eq!(qs.from_stats, 3);
        // Statistics off: the rows.
        let (got, qs) = count(&db, query(4, i64::MIN, i64::MAX, false));
        assert_eq!(got, truth, "{at}");
        assert_eq!((qs.from_stats, qs.rows_decoded), (0, 300), "{at}");
        assert_eq!(
            (qs.size_values, qs.chunk_values),
            if size_keys { (3, 0) } else { (0, 3) },
            "{at}"
        );
        // And for a range that cuts the first and the last chunk.
        let (t0, t1) = (ticks[50].ts, ticks[249].ts);
        let (got, qs) = count(&db, query(4, t0, t1, false));
        assert_eq!(got, reference(&ticks, t0, t1), "{at}");
        assert_eq!(qs.from_stats, 0);
    }
}

#[test]
fn a_size_column_that_does_not_hold_its_row_count_is_refused() {
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(4, 100).collect();
    let k = chunk_key(4, ticks[99].ts, ticks[0].ts, 1);
    let v = encode_chunk(&ticks);
    let good = size_column_value(&Chunk::parse(&v).unwrap());
    assert_eq!(good[0], 0xC2);
    assert_eq!(good[1..5], 100u32.to_le_bytes());
    let mut fewer = good.clone();
    fewer.pop();
    let mut more = good.clone();
    more.push(1);
    let mut cut = good.clone();
    *cut.last_mut().unwrap() |= 0x80;
    let mut magic = good.clone();
    magic[0] = 0xC1;
    for (bad, what) in [
        (fewer, "a row short"),
        (more, "a row over"),
        (cut, "ends inside a size"),
        (magic, "magic"),
        (good[..4].to_vec(), "no header"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        db.put(&[b"tz/".as_slice(), &k[3..]].concat(), &bad)
            .unwrap();
        db.put(&[b"ts/".as_slice(), &k[3..]].concat(), &v[..85])
            .unwrap();
        db.put(&k, &v).unwrap();
        let mut qs = QueryStats::default();
        let e = query(4, i64::MIN, i64::MAX, false)
            .count_and_size_sum(&db, &mut qs)
            .unwrap_err()
            .to_string();
        assert!(e.contains("size column"), "{what}: {e}");
    }
}

/// `count_and_size_sum` and `summary`, both without statistics, over all
/// time and over ranges that cut and that hold whole chunks of `ticks`.
fn check_against_summary_without_statistics(db: &Db, symbol: u32, ticks: &[Tick], what: &str) {
    let n = ticks.len();
    let mut ranges = vec![(i64::MIN, i64::MAX), (ticks[0].ts, ticks[n - 1].ts)];
    for (i, j) in [
        (0, n / 2),
        (n / 2, n - 1),
        (n / 4, 3 * n / 4),
        (10, 20),
        (n - 20, n - 10),
        (n / 2 - 1, n / 2),
    ] {
        ranges.push((ticks[i].ts, ticks[j].ts));
    }
    for (t0, t1) in ranges {
        let q = query(symbol, t0, t1, false);
        let mut sqs = QueryStats::default();
        let s = q.summary(db, &mut sqs).unwrap();
        let want = reference(ticks, t0, t1);
        assert_eq!((s.rows, s.size_sum), want, "summary, {what} [{t0}, {t1}]");
        let (got, qs) = count(db, q);
        assert_eq!(got, want, "{what} [{t0}, {t1}]");
        assert_eq!(qs.chunks, sqs.chunks, "{what} [{t0}, {t1}]");
        assert_eq!(qs.rows_decoded, sqs.rows_decoded, "{what} [{t0}, {t1}]");
        assert_eq!(qs.from_stats, 0);
    }
}

/// A chunk as the first layout stored it: the chunk key and nothing else.
fn put_chunk_alone(db: &Db, symbol: u32, n: u32, part: &[Tick]) {
    let k = chunk_key(symbol, part[part.len() - 1].ts, part[0].ts, n);
    db.put(&k, &encode_chunk(part)).unwrap();
}

/// A chunk as a writer with statistics and without the refusal check
/// stored it: the chunk and its statistics.
fn put_chunk_with_statistics(db: &Db, symbol: u32, n: u32, part: &[Tick]) {
    let k = chunk_key(symbol, part[part.len() - 1].ts, part[0].ts, n);
    let v = encode_chunk(part);
    db.put(&[b"ts/".as_slice(), &k[3..]].concat(), &v[..85])
        .unwrap();
    db.put(&k, &v).unwrap();
}

fn write_new(db: &Db, symbol: u32, chunk_rows: usize, ticks: &[Tick]) {
    let mut w = TsWriter::new(db, chunk_rows);
    ticks.iter().for_each(|t| w.append(symbol, *t).unwrap());
    w.finish().unwrap();
}

#[test]
fn chunks_without_statistics_keys_beside_chunks_with_them_are_all_counted() {
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(6, 300).collect();
    let parts: Vec<&[Tick]> = ticks.chunks(50).collect();
    // Which of the six chunks have only a chunk key (`a`), a chunk and a
    // statistics key (`s`), or come from today's writer (`w`).
    for layout in [
        "aasssw", // first layout, then statistics, then size keys
        "aaaass", // first layout, then a writer with statistics and no refusal
        "aaawww", // (hand-made: today's writer refuses to add to `aaa`)
        "wwwaaa", // an old binary adding to a new store
        "ssssaa", "wwaaww", // and today's writer after it
        "sawsaw", "awawaw", "aaaaaa",
    ] {
        for compact in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
            let mut have_statistics = false;
            for (i, (kind, part)) in layout.chars().zip(&parts).enumerate() {
                match kind {
                    'a' => put_chunk_alone(&db, 6, i as u32 + 1, part),
                    's' => put_chunk_with_statistics(&db, 6, i as u32 + 1, part),
                    // Today's writer adds only to a symbol that has statistics
                    // keys or no chunks; where it would refuse, its three keys
                    // are written by hand.
                    _ if have_statistics || i == 0 => write_new(&db, 6, 50, part),
                    _ => {
                        put_chunk_with_statistics(&db, 6, i as u32 + 1, part);
                        let v = encode_chunk(part);
                        let k = chunk_key(6, part[49].ts, part[0].ts, i as u32 + 1);
                        db.put(
                            &[b"tz/".as_slice(), &k[3..]].concat(),
                            &size_column_value(&Chunk::parse(&v).unwrap()),
                        )
                        .unwrap();
                    }
                }
                have_statistics |= kind != 'a';
            }
            if compact {
                db.compact_all().unwrap();
            }
            let what = format!("layout {layout}, compacted {compact}");
            assert_eq!(entries(&db, b"tc/").len(), 6, "{what}");
            let with_sizes = layout.matches('w').count() as u64;
            assert_eq!(entries(&db, b"tz/").len() as u64, with_sizes, "{what}");
            check_against_summary_without_statistics(&db, 6, &ticks, &what);
            let (got, qs) = count(&db, query(6, i64::MIN, i64::MAX, false));
            assert_eq!(got.0, 300, "{what}");
            assert_eq!(
                (qs.chunks, qs.size_values, qs.chunk_values, qs.rows_decoded),
                (6, with_sizes, 6 - with_sizes, 300),
                "{what}"
            );
        }
    }
}

#[test]
fn a_chunk_whose_statistics_key_is_gone_is_still_counted() {
    // Without statistics the chunk keys say which chunks exist, so a lost
    // statistics key loses no rows, wherever it was.
    for (rows, chunk_rows) in [(100usize, 50usize), (250, 50), (130, 50)] {
        let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(4, rows as u64).collect();
        let chunks = rows.div_ceil(chunk_rows);
        for gone in 0..chunks {
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
            write_new(&db, 4, chunk_rows, &ticks);
            let suffix = entries(&db, b"ts/").remove(gone).0;
            db.delete(&[b"ts/".as_slice(), &suffix].concat()).unwrap();
            assert_eq!(entries(&db, b"ts/").len(), chunks - 1);
            let what = format!("{rows} rows, statistics key {gone} of {chunks} gone");
            check_against_summary_without_statistics(&db, 4, &ticks, &what);
            let (got, qs) = count(&db, query(4, i64::MIN, i64::MAX, false));
            assert_eq!(got.0, rows as u64, "{what}");
            assert_eq!(
                (qs.size_values, qs.chunk_values),
                (chunks as u64, 0),
                "{what}"
            );
        }
    }
}

#[test]
fn a_size_column_whose_chunk_is_gone_is_an_error_wherever_it_is() {
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(4, 250).collect();
    for gone in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        write_new(&db, 4, 50, &ticks);
        // Another symbol after it, whose size columns are not this one's.
        write_new(&db, 5, 50, &ticks);
        let suffix = entries(&db, b"tc/").remove(gone).0;
        db.delete(&[b"tc/".as_slice(), &suffix].concat()).unwrap();
        // `summary` without statistics no longer sees the chunk's rows; the
        // size scan finds the chunk's size column and says so, also when
        // the column is the symbol's last and no chunk comes after it.
        let mut qs = QueryStats::default();
        let s = query(4, i64::MIN, i64::MAX, false)
            .summary(&db, &mut qs)
            .unwrap();
        assert_eq!(s.rows, 200);
        let e = query(4, i64::MIN, i64::MAX, false)
            .count_and_size_sum(&db, &mut qs)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("size column without its chunk"),
            "chunk {gone}: {e}"
        );
        // A range that ends inside the fourth chunk: the walk stops at the
        // fifth chunk's key, or at the symbol's end when that is the chunk
        // that is gone. A size column before a chunk the walk reaches is
        // reported there, not passed over.
        let e = query(4, i64::MIN, ticks[180].ts, false)
            .count_and_size_sum(&db, &mut qs)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("size column without its chunk"),
            "chunk {gone}, range: {e}"
        );
        assert_eq!(count(&db, query(5, i64::MIN, i64::MAX, false)).0 .0, 250);
    }
}

#[test]
fn a_chunk_key_that_disagrees_with_its_chunk_is_refused() {
    // The size scan reads a chunk's first and last tick time from its key.
    // A chunk it loads must carry the same times.
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(4, 100).collect();
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let k = chunk_key(4, ticks[99].ts + 5, ticks[0].ts, 1);
    db.put(&k, &encode_chunk(&ticks)).unwrap();
    let mut qs = QueryStats::default();
    let e = query(4, i64::MIN, i64::MAX, false)
        .count_and_size_sum(&db, &mut qs)
        .unwrap_err()
        .to_string();
    assert!(e.contains("key and header disagree"), "{e}");
}

/// Bytes of data blocks read since the engine was opened (every block read
/// goes into the block cache, which here is large enough to keep them all).
fn blocks_read(db: &Db) -> usize {
    db.block_cache_stats().usage.iter().sum()
}

/// A chunk with its statistics key and its size-column key, each in a
/// write of its own (today's writer refuses to add to a symbol that has
/// chunks and no statistics keys).
fn put_chunk_with_size_column(db: &Db, symbol: u32, n: u32, part: &[Tick]) {
    put_chunk_with_statistics(db, symbol, n, part);
    let v = encode_chunk(part);
    let k = chunk_key(symbol, part[part.len() - 1].ts, part[0].ts, n);
    db.put(
        &[b"tz/".as_slice(), &k[3..]].concat(),
        &size_column_value(&Chunk::parse(&v).unwrap()),
    )
    .unwrap();
}

#[test]
fn on_disk_chunks_in_their_own_blocks_are_counted_with_and_without_size_columns() {
    // The mixed layouts again, with chunks of 2,000 rows (15,000 bytes and
    // more against 1 KiB blocks), flushed or compacted, and read after a
    // reopen: on disk every chunk fills a block, the key scan passes over
    // those blocks, and a chunk with no size column is among them.
    let opts = || Options {
        block_cache_size: 64 << 20,
        ..Options::small_for_tests()
    };
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(6, 16_000).collect();
    let parts: Vec<&[Tick]> = ticks.chunks(2_000).collect();
    let chunk_len: Vec<usize> = parts.iter().map(|p| encode_chunk(p).len()).collect();
    let column_len: Vec<usize> = parts
        .iter()
        .map(|p| size_column_value(&Chunk::parse(&encode_chunk(p)).unwrap()).len())
        .collect();
    let smallest = *chunk_len.iter().min().unwrap();
    assert!(smallest > 15_000);
    let all = reference(&ticks, i64::MIN, i64::MAX);
    // `a`: a chunk key only; `s`: chunk and statistics; `w`: with a size
    // column too.
    for layout in [
        "aswsawas", "wwwwaaaa", "aaaawwww", "wawawawa", "sswwaass", "wwwwwwwa",
    ] {
        for compact in [false, true] {
            let what = format!("layout {layout}, compacted {compact}");
            let dir = tempfile::tempdir().unwrap();
            {
                let db = Db::open(dir.path(), opts()).unwrap();
                // A symbol on each side.
                write_new(&db, 5, 2_000, &ticks);
                write_new(&db, 7, 2_000, &ticks);
                for (i, (kind, part)) in layout.chars().zip(&parts).enumerate() {
                    match kind {
                        'a' => put_chunk_alone(&db, 6, i as u32 + 1, part),
                        's' => put_chunk_with_statistics(&db, 6, i as u32 + 1, part),
                        _ => put_chunk_with_size_column(&db, 6, i as u32 + 1, part),
                    }
                }
                if compact {
                    db.compact_all().unwrap();
                } else {
                    db.flush().unwrap();
                }
                db.close().unwrap();
            }
            let db = Db::open(dir.path(), opts()).unwrap();
            assert_eq!(blocks_read(&db), 0, "{what}");
            let (got, qs) = count(&db, query(6, i64::MIN, i64::MAX, false));
            assert_eq!(got, all, "{what}");
            let with_column = layout.matches('w').count() as u64;
            assert_eq!(
                (qs.chunks, qs.size_values, qs.chunk_values, qs.rows_decoded),
                (8, with_column, 8 - with_column, 16_000),
                "{what}"
            );
            // Read from disk: the chunks that have no size column, the size
            // columns of the others, and not one chunk that has a column.
            let (mut loaded, mut columns) = (0, 0);
            for (i, kind) in layout.chars().enumerate() {
                if kind == 'w' {
                    columns += column_len[i];
                } else {
                    loaded += chunk_len[i];
                }
            }
            let read = blocks_read(&db);
            assert!(
                read >= loaded + columns && read < loaded + columns + smallest / 2,
                "{what}: {read} bytes of blocks read, {loaded} of chunks without \
                 a size column, {columns} of size columns"
            );
            check_against_summary_without_statistics(&db, 6, &ticks, &what);
        }
    }
}

#[test]
fn the_size_scan_reads_no_chunk_from_disk_when_chunks_fill_their_own_blocks() {
    // Chunks of 2,000 rows are about 20 times the 1 KiB block size of these
    // options, so each ends its block and the next starts one: after the
    // first, each has a data block to itself, as a chunk of 16,384
    // rows has with 4 KiB blocks.
    let opts = || Options {
        block_cache_size: 64 << 20,
        ..Options::small_for_tests()
    };
    let dir = tempfile::tempdir().unwrap();
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(2, 20_000).collect();
    // The bytes of symbol 2's ten chunks and of its size columns.
    let (chunks, size_bytes) = {
        let db = Db::open(dir.path(), opts()).unwrap();
        // A symbol on each side, so the scan's ends are other chunks.
        write_new(&db, 1, 2_000, &ticks);
        write_new(&db, 3, 2_000, &ticks);
        let mut w = TsWriter::new(&db, 2_000);
        ticks.iter().for_each(|t| w.append(2, *t).unwrap());
        let (n, _, size_bytes) = w.finish_with_size_bytes().unwrap();
        assert_eq!(n, 10);
        let chunks: Vec<usize> = entries(&db, b"tc/")
            .iter()
            .filter(|kv| kv.0[..4] == 2u32.to_be_bytes())
            .map(|kv| kv.1.len())
            .collect();
        db.compact_all().unwrap();
        db.close().unwrap();
        (chunks, size_bytes as usize)
    };
    let smallest = *chunks.iter().min().unwrap();
    assert_eq!(chunks.len(), 10);
    assert!(smallest > 15_000 && size_bytes > 10 * 2_000 && size_bytes < 2 * smallest);
    let all = reference(&ticks, i64::MIN, i64::MAX);

    let db = Db::open(dir.path(), opts()).unwrap();
    assert_eq!(blocks_read(&db), 0);
    let (got, qs) = count(&db, query(2, i64::MIN, i64::MAX, false));
    assert_eq!(got, all);
    assert_eq!((qs.size_values, qs.chunk_values), (10, 0));
    // The ten size columns and what a scan reads at its ends (the entry
    // after its last one, and the blocks of small entries a seek lands in):
    // less than the smallest chunk more, so no chunk was read.
    let read = blocks_read(&db);
    assert!(read >= size_bytes, "{read} bytes of blocks read");
    assert!(
        read < size_bytes + smallest / 2,
        "{read} bytes of blocks read for {size_bytes} bytes of size columns"
    );
    // A range that cuts its first and last chunk (the second and the ninth
    // of the symbol) reads those two.
    let (t0, t1) = (ticks[3_000].ts, ticks[16_999].ts);
    let before = blocks_read(&db);
    let (got, qs) = count(&db, query(2, t0, t1, false));
    assert_eq!(got, reference(&ticks, t0, t1));
    assert_eq!((qs.size_values, qs.chunk_values), (6, 2));
    let two = blocks_read(&db) - before;
    let cut = chunks[1] + chunks[8];
    assert!(
        two >= cut && two < cut + smallest / 2,
        "{two} bytes of blocks read for two chunks of {cut} bytes"
    );
    // The control: `summary` without statistics reads the other eight too.
    let before = blocks_read(&db);
    let mut sqs = QueryStats::default();
    let s = query(2, i64::MIN, i64::MAX, false)
        .summary(&db, &mut sqs)
        .unwrap();
    assert_eq!((s.rows, s.size_sum), all);
    let rest = blocks_read(&db) - before;
    let others = chunks.iter().sum::<usize>() - cut;
    assert!(
        rest >= others && rest < others + 2 * smallest,
        "{rest} more bytes of blocks read for eight chunks of {others} bytes"
    );
}

#[test]
fn every_chunk_has_its_size_column_key_after_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        load(&db);
        db.close().unwrap();
    }
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let chunks = entries(&db, b"tc/");
    let stats = entries(&db, b"ts/");
    let sizes = entries(&db, b"tz/");
    assert_eq!(chunks.len() as u64, CHUNKS * SYMBOLS as u64);
    assert_eq!(sizes.len(), chunks.len());
    assert_eq!(stats.len(), chunks.len());
    let mut partial = 0;
    for ((ck, cv), (zk, zv)) in chunks.iter().zip(&sizes) {
        assert_eq!(ck, zk, "the size column has its chunk's key suffix");
        let c = Chunk::parse(cv).unwrap();
        assert_eq!(zv, &size_column_value(&c));
        // Magic, the row count, then one varint a row: the chunk's sizes.
        let mut want = vec![0xC2];
        want.extend_from_slice(&c.stats.rows.to_le_bytes());
        for t in c.ticks().unwrap() {
            let mut v = t.size;
            while v >= 0x80 {
                want.push(v as u8 | 0x80);
                v >>= 7;
            }
            want.push(v as u8);
        }
        assert_eq!(zv, &want);
        partial += (c.stats.rows == 500) as u32;
    }
    assert_eq!(partial, SYMBOLS, "each symbol's partial last chunk too");
}

#[test]
fn a_chunk_and_its_two_other_keys_are_one_write() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(2, 1_000).collect();
    let before = db.stats().group_commits;
    let mut w = TsWriter::new(&db, 100);
    // Ten chunks, under a batch's sixteen: all of them wait for `finish`.
    for t in &ticks[..999] {
        w.append(2, *t).unwrap();
    }
    assert_eq!(db.stats().group_commits, before, "nothing written yet");
    assert!(entries(&db, b"tc/").is_empty());
    w.append(2, ticks[999]).unwrap();
    let (chunks, chunk_bytes, size_bytes) = w.finish_with_size_bytes().unwrap();
    assert_eq!(chunks, 10);
    // One write for 10 chunks, 10 statistics and 10 size columns.
    assert_eq!(db.stats().group_commits, before + 1);
    let sum = |prefix: &[u8]| -> (usize, u64) {
        let e = entries(&db, prefix);
        (e.len(), e.iter().map(|kv| kv.1.len() as u64).sum())
    };
    assert_eq!(sum(b"tc/"), (10, chunk_bytes));
    assert_eq!(sum(b"tz/"), (10, size_bytes));
    assert_eq!(sum(b"ts/").0, 10);

    // More than a batch: 40 chunks in batches of 16 whole chunks, so no
    // write holds a chunk without its size column.
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(3, 4_000).collect();
    let before = db.stats().group_commits;
    let mut w = TsWriter::new(&db, 100);
    for (i, t) in ticks.iter().enumerate() {
        w.append(3, *t).unwrap();
        if (i + 1) % 100 == 0 {
            let n = (i + 1) / 100;
            let written = n / 16 * 16;
            for prefix in [b"tc/", b"ts/", b"tz/"] {
                let have = entries(&db, prefix)
                    .iter()
                    .filter(|kv| kv.0[..4] == 3u32.to_be_bytes())
                    .count();
                assert_eq!(have, written, "after chunk {n}");
            }
        }
    }
    w.finish().unwrap();
    assert_eq!(db.stats().group_commits, before + 3);
}

/// A store as main wrote it before the size-column keys: chunks and
/// statistics.
fn load_without_size_keys(db: &Db, symbol: u32, ticks: &[Tick], chunk_rows: usize) {
    let mut w = TsWriter::without_size_keys(db, chunk_rows);
    for t in ticks {
        w.append(symbol, *t).unwrap();
    }
    let (_, _, size_bytes) = w.finish_with_size_bytes().unwrap();
    assert_eq!(size_bytes, 0);
}

#[test]
fn a_store_without_size_column_keys_answers_the_same() {
    let mut rng = Rng(0x0dd_ba11);
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let rows: Vec<Vec<Tick>> = (0..3).map(|_| random_ticks(&mut rng, 2_345)).collect();
    for (s, r) in rows.iter().enumerate() {
        load_without_size_keys(&db, s as u32, r, 100);
    }
    assert!(entries(&db, b"tz/").is_empty());
    assert_eq!(entries(&db, b"ts/").len(), 3 * 24);
    // What that writer stored is what main's writer stored: the chunk under
    // its key and the first 85 bytes of it under the statistics key.
    for ((ck, cv), (sk, sv)) in entries(&db, b"tc/").iter().zip(&entries(&db, b"ts/")) {
        assert_eq!(ck, sk);
        assert_eq!(sv[..], cv[..85]);
    }
    for (s, r) in rows.iter().enumerate() {
        check_symbol(&db, &mut rng, s as u32, r, 100, "no size keys");
        // Without statistics every row is still decoded, from the chunks.
        let (got, qs) = count(&db, query(s as u32, i64::MIN, i64::MAX, false));
        assert_eq!(got, reference(r, i64::MIN, i64::MAX));
        assert_eq!(
            qs,
            QueryStats {
                chunks: 24,
                from_stats: 0,
                rows_decoded: 2_345,
                chunk_values: 24,
                size_values: 0,
            }
        );
        // The queries that were there before see no difference.
        let mut qs = QueryStats::default();
        let ticks = Query::all(s as u32).ticks(&db).unwrap();
        assert_eq!(&ticks, r);
        let all = Query::all(s as u32).summary(&db, &mut qs).unwrap();
        assert_eq!((all.rows, qs.from_stats), (2_345, 24));
    }
}

#[test]
fn chunks_from_before_the_statistics_keys_are_decoded_or_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    // Chunk keys only, as the first writer stored them.
    let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(5, 250).collect();
    for (n, part) in ticks.chunks(100).enumerate() {
        let k = chunk_key(5, part[part.len() - 1].ts, part[0].ts, n as u32 + 1);
        db.put(&k, &encode_chunk(part)).unwrap();
    }
    // With statistics: refused, as `summary` refuses.
    let mut qs = QueryStats::default();
    let e = Query::all(5)
        .count_and_size_sum(&db, &mut qs)
        .unwrap_err()
        .to_string();
    assert!(e.contains("reload"), "{e}");
    // Without: decoded from the chunks.
    for (t0, t1) in [
        (i64::MIN, i64::MAX),
        (ticks[30].ts, ticks[220].ts),
        (ticks[100].ts, ticks[199].ts),
        (ticks[249].ts + 1, i64::MAX),
    ] {
        let (got, qs) = count(&db, query(5, t0, t1, false));
        assert_eq!(got, reference(&ticks, t0, t1), "[{t0}, {t1}]");
        assert_eq!((qs.from_stats, qs.size_values), (0, 0));
        assert_eq!(qs.chunk_values, qs.chunks);
    }
    let (got, qs) = count(&db, query(5, i64::MIN, i64::MAX, false));
    assert_eq!((got.0, qs.chunks, qs.rows_decoded), (250, 3, 250));
}

#[test]
fn a_symbol_with_chunks_from_before_and_after_the_size_keys_answers_the_same() {
    let mut rng = Rng(0x5eed_5eed);
    for (older_first, compact) in [(true, false), (true, true), (false, false), (false, true)] {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        let ticks = random_ticks(&mut rng, 3_000);
        // 1,250 ticks in chunks of 100 (the last one partial) by one
        // writer, then 1,750 by the other.
        let (a, b) = ticks.split_at(1_250);
        if older_first {
            load_without_size_keys(&db, 9, a, 100);
        } else {
            let mut w = TsWriter::new(&db, 100);
            a.iter().for_each(|t| w.append(9, *t).unwrap());
            w.finish().unwrap();
        }
        if older_first {
            let mut w = TsWriter::new(&db, 100);
            b.iter().for_each(|t| w.append(9, *t).unwrap());
            w.finish().unwrap();
        } else {
            // A writer from before the size keys adding to a newer store.
            load_without_size_keys(&db, 9, b, 100);
        }
        if compact {
            db.compact_all().unwrap();
        }
        let (old_chunks, new_chunks) = if older_first { (13, 18) } else { (18, 13) };
        assert_eq!(entries(&db, b"tc/").len(), 31);
        assert_eq!(entries(&db, b"tz/").len(), new_chunks);
        let what = format!("older first {older_first}, compacted {compact}");
        check_symbol(&db, &mut rng, 9, &ticks, 100, &what);
        // Ranges inside each part and across the seam.
        for (i, j) in [
            (0, 1_249),
            (1_250, 2_999),
            (1_100, 1_400),
            (1_249, 1_250),
            (600, 2_400),
        ] {
            let (t0, t1) = (ticks[i].ts, ticks[j].ts);
            for use_stats in [true, false] {
                let (got, _) = count(&db, query(9, t0, t1, use_stats));
                assert_eq!(got, reference(&ticks, t0, t1), "{what} rows {i} to {j}");
            }
        }
        // All time without statistics: the chunks that have a size column
        // from it, the others from their chunk, every row decoded once.
        let (got, qs) = count(&db, query(9, i64::MIN, i64::MAX, false));
        assert_eq!(got, reference(&ticks, i64::MIN, i64::MAX), "{what}");
        assert_eq!(
            qs,
            QueryStats {
                chunks: 31,
                from_stats: 0,
                rows_decoded: 3_000,
                chunk_values: old_chunks,
                size_values: new_chunks as u64,
            },
            "{what}"
        );
    }
}

#[test]
fn sizes_at_the_varint_boundaries_come_back_from_the_size_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let tick = |i: usize, size: u32| Tick {
        ts: 10 * i as i64,
        typ: 1,
        order_id: i as u64,
        size,
        price: 100,
        direction: 1,
    };
    // Symbol 1: one chunk a size. Symbol 2: all of them in one chunk, twice
    // over so that each length follows each other one.
    let mut w = TsWriter::new(&db, 1);
    for (i, size) in EDGES.iter().enumerate() {
        w.append(1, tick(i, *size)).unwrap();
    }
    w.finish().unwrap();
    let pairs: Vec<u32> = EDGES
        .iter()
        .flat_map(|a| EDGES.iter().flat_map(move |b| [*a, *b]))
        .collect();
    let mut w = TsWriter::new(&db, 1_000);
    for (i, size) in pairs.iter().enumerate() {
        w.append(2, tick(i, *size)).unwrap();
    }
    w.finish().unwrap();

    for (i, size) in EDGES.iter().enumerate() {
        let t = 10 * i as i64;
        let (got, qs) = count(&db, query(1, t, t, false));
        assert_eq!(got, (1, *size as u64), "size {size}");
        assert_eq!(
            (qs.size_values, qs.chunk_values, qs.rows_decoded),
            (1, 0, 1)
        );
    }
    let total: u64 = EDGES.iter().map(|s| *s as u64).sum();
    assert_eq!(
        count(&db, query(1, i64::MIN, i64::MAX, false)).0,
        (6, total)
    );
    assert_eq!(count(&db, query(1, i64::MIN, i64::MAX, true)).0, (6, total));

    let (got, qs) = count(&db, query(2, i64::MIN, i64::MAX, false));
    assert_eq!(got, (72, 12 * total));
    assert_eq!(
        (qs.size_values, qs.chunk_values, qs.rows_decoded),
        (1, 0, 72)
    );
    // The same sizes row by row, through the chunk.
    let sizes: Vec<u32> = Query::all(2)
        .ticks(&db)
        .unwrap()
        .iter()
        .map(|t| t.size)
        .collect();
    assert_eq!(sizes, pairs);
    // Each prefix of the rows, which cuts the chunk: timestamps and sizes
    // decoded from the chunk.
    for n in 1..pairs.len() {
        let want: u64 = pairs[..n].iter().map(|s| *s as u64).sum();
        let (got, qs) = count(&db, query(2, 0, 10 * (n as i64 - 1), false));
        assert_eq!(got, (n as u64, want), "the first {n} rows");
        assert_eq!((qs.size_values, qs.chunk_values), (0, 1));
    }
}

#[test]
fn tsbench_q4_counts_from_the_size_columns_and_with_statistics_from_those() {
    let dir = tempfile::tempdir().unwrap();
    let (db_dir, out) = (dir.path().join("db"), dir.path().join("out"));
    let run = |args: &[&str]| {
        let o = Command::new(env!("CARGO_BIN_EXE_tsbench"))
            .args(args)
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "tsbench {args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    };
    let (db_dir, out) = (db_dir.to_str().unwrap(), out.to_str().unwrap());
    // 4 symbols of 5,300 rows in chunks of 1,000: 6 chunks a symbol.
    run(&[
        "load",
        "--rows",
        "21200",
        "--symbols",
        "4",
        "--chunk-rows",
        "1000",
        "--threads",
        "2",
        "--dir",
        db_dir,
        "--out",
        out,
    ]);
    let day = Day::synthetic();
    let mut want = (0u64, 0u64);
    for s in 0..4 {
        for t in day.symbol_ticks(s, 5_300) {
            want.0 += 1;
            want.1 += t.size as u64;
        }
    }
    let q4 = |no_stats: bool| -> serde_json::Value {
        let sub = format!("{out}/{}", if no_stats { "nostats" } else { "stats" });
        let mut args = vec![
            "query",
            "--dir",
            db_dir,
            "--symbols",
            "4",
            "--runs",
            "1",
            "--threads",
            "2",
            "--out",
            &sub,
        ];
        if no_stats {
            args.push("--no-stats");
        }
        run(&args);
        let file = std::fs::read_dir(&sub).unwrap().next().unwrap().unwrap();
        let text = std::fs::read_to_string(file.path()).unwrap();
        let recs: Vec<serde_json::Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(recs.len(), 5);
        recs.into_iter().find(|r| r["query"] == "q4").unwrap()
    };
    let r = q4(true);
    assert_eq!(r["use_stats"], false);
    assert_eq!(r["result"], serde_json::json!([want.0, want.1]));
    assert_eq!(r["chunks"], 24);
    assert_eq!(r["chunks_from_stats"], 0);
    assert_eq!(r["rows_decoded"], 21_200);
    assert_eq!(r["chunk_values"], 0);
    assert_eq!(r["size_values"], 24);
    let r = q4(false);
    assert_eq!(r["use_stats"], true);
    assert_eq!(r["result"], serde_json::json!([want.0, want.1]));
    assert_eq!(r["chunks"], 24);
    assert_eq!(r["chunks_from_stats"], 24);
    assert_eq!(r["rows_decoded"], 0);
    assert_eq!(r["chunk_values"], 0);
    assert_eq!(r["size_values"], 0);
    // The load record reports the size columns apart from the chunks.
    let load = std::fs::read_dir(out)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "json"))
        .unwrap();
    let rec: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(load).unwrap()).unwrap();
    assert_eq!(rec["chunks"], 24);
    assert!(rec["size_column_bytes"].as_u64().unwrap() >= 21_200 + 24 * 5);
    assert!(
        rec["size_column_bytes"].as_u64().unwrap() < rec["encoded_bytes"].as_u64().unwrap() / 4
    );
}

#[test]
fn the_size_column_keys_cost_the_size_column_a_second_time() {
    // One synthetic day of one symbol in the benchmark's chunks of 16,384.
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let rows = 270_000u64;
    let mut w = TsWriter::new(&db, 16_384);
    let mut varint_bytes = 0u64;
    for t in Day::synthetic().symbol_ticks(0, rows) {
        varint_bytes += if t.size < 128 { 1 } else { 2 };
        assert!(t.size < 16_384);
        w.append(0, t).unwrap();
    }
    let (chunks, chunk_bytes, size_bytes) = w.finish_with_size_bytes().unwrap();
    assert_eq!(chunks, 17);
    // Five bytes of header a chunk and the sizes' varints, nothing else.
    assert_eq!(size_bytes, varint_bytes + 5 * chunks);
    let stored: u64 = entries(&db, b"tz/")
        .iter()
        .map(|kv| kv.1.len() as u64)
        .sum();
    assert_eq!(stored, size_bytes);
    let per_row = |b: u64| b as f64 / rows as f64;
    eprintln!(
        "per row: chunk {:.4} bytes, size column {:.4} bytes, {:.2}% more",
        per_row(chunk_bytes),
        per_row(size_bytes),
        100.0 * size_bytes as f64 / chunk_bytes as f64
    );
    // docs/columnar.md quotes these.
    assert_eq!(format!("{:.2}", per_row(chunk_bytes)), "10.48");
    assert_eq!(format!("{:.2}", per_row(size_bytes)), "1.58");
    assert_eq!(
        format!("{:.0}", 100.0 * size_bytes as f64 / chunk_bytes as f64),
        "15"
    );
}

/// A second query answered from the size columns, besides the all-time
/// count per symbol that `tsbench` times as q4: volume per symbol over a
/// time window, for every symbol. The chunks inside the window are answered
/// from their size columns and only the two chunks the window cuts are
/// read; `summary`, which also needs prices, reads all twelve.
#[test]
fn volume_per_symbol_over_a_window_is_answered_from_size_columns() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let rows = load(&db);
    let (mut volume, mut want_volume) = (0u64, 0u64);
    for (s, r) in rows.iter().enumerate() {
        let s = s as u32;
        // From inside chunk 2 to inside chunk 13, in chunks of 1,000 rows:
        // chunks 3 to 12 lie inside the window.
        let (t0, t1) = (r[2_500].ts, r[13_499].ts);
        let want = reference(r, t0, t1);
        assert!(
            want.0 >= 11_000,
            "symbol {s}: {} rows in the window",
            want.0
        );
        let (got, qs) = count(&db, query(s, t0, t1, false));
        assert_eq!(got, want, "symbol {s}");
        assert_eq!(
            qs,
            QueryStats {
                chunks: 12,
                from_stats: 0,
                rows_decoded: 12_000,
                chunk_values: 2,
                size_values: 10,
            },
            "symbol {s}"
        );
        // `summary` for the same window: the same rows, every chunk read.
        let mut sqs = QueryStats::default();
        let sum = query(s, t0, t1, false).summary(&db, &mut sqs).unwrap();
        assert_eq!((sum.rows, sum.size_sum), want, "symbol {s}");
        assert_eq!((sqs.chunk_values, sqs.size_values), (12, 0), "symbol {s}");
        // With statistics the ten chunks inside come from their headers and
        // no size column is read.
        let (got, qs) = count(&db, query(s, t0, t1, true));
        assert_eq!(got, want, "symbol {s}, with statistics");
        assert_eq!((qs.from_stats, qs.chunk_values, qs.size_values), (10, 2, 0));
        volume += got.1;
        want_volume += want.1;
    }
    assert_eq!(volume, want_volume);
    assert!(volume > 0);
}

/// Every chunk in the store has its statistics key and its size-column key,
/// the size column is the chunk's, and for every symbol the all-time count
/// and sum without statistics, answered from the size columns alone, equal
/// a fold over the ticks decoded from the chunks. Returns the chunk count.
fn check_chunks_and_size_columns(db: &Db, what: &str) -> usize {
    let chunks = entries(db, b"tc/");
    let stats = entries(db, b"ts/");
    let sizes = entries(db, b"tz/");
    assert_eq!(sizes.len(), chunks.len(), "{what}: size columns and chunks");
    assert_eq!(stats.len(), chunks.len(), "{what}: statistics and chunks");
    let mut symbols: Vec<u32> = Vec::new();
    for ((ck, cv), (zk, zv)) in chunks.iter().zip(&sizes) {
        assert_eq!(ck, zk, "{what}: the size column has its chunk's key suffix");
        let c = Chunk::parse(cv).unwrap();
        assert_eq!(zv, &size_column_value(&c), "{what}");
        let symbol = u32::from_be_bytes(ck[..4].try_into().unwrap());
        if symbols.last() != Some(&symbol) {
            symbols.push(symbol);
        }
    }
    let mut seen = 0;
    for s in symbols {
        let all = query(s, i64::MIN, i64::MAX, false);
        let ticks = all.ticks(db).unwrap();
        let want = (
            ticks.len() as u64,
            ticks.iter().map(|t| t.size as u64).sum::<u64>(),
        );
        let (got, qs) = count(db, all);
        assert_eq!(got, want, "{what}: symbol {s}");
        assert_eq!(qs.size_values, qs.chunks, "{what}: symbol {s}");
        assert_eq!(qs.chunk_values, 0, "{what}: symbol {s}");
        seen += qs.chunks as usize;
    }
    assert_eq!(
        seen,
        chunks.len(),
        "{what}: every chunk belongs to a symbol queried"
    );
    chunks.len()
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    for e in std::fs::read_dir(from).unwrap() {
        let p = e.unwrap().path();
        if p.is_file() {
            std::fs::copy(&p, to.join(p.file_name().unwrap())).unwrap();
        }
    }
}

/// A torn log write (power loss, a full disk part-way through a write,
/// or on Linux a kill inside one) can leave any prefix of the log. The log
/// marks every record of a write except its last, and recovery drops a
/// write whose last record it does not hold, so a write of several keys
/// comes back whole or not at all. For the size scan that is pinned here:
/// 40 chunks are written in three writes (16, 16 and 8) into a memtable
/// that is never flushed, the log is cut at lengths across its whole size,
/// and at every cut the store holds 0, 16, 32 or 40 chunks, each with its
/// statistics and its size column, and the count without statistics
/// answers with the rows of those chunks. No cut leaves a size column or
/// a statistics key without its chunk.
///
/// Before the log dropped a partly written write this test pinned the
/// opposite: at 10 or more of these cuts a size column was left alone and
/// the scan reported an error.
#[test]
fn a_log_cut_inside_a_write_never_gives_a_wrong_count() {
    let opts = || Options {
        memtable_size: 64 << 20,
        ..Options::small_for_tests()
    };
    let src = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    {
        let db = Db::open(src.path(), opts()).unwrap();
        let ticks: Vec<Tick> = Day::synthetic().symbol_ticks(5, 4_000).collect();
        let before = db.stats().group_commits;
        let mut w = TsWriter::new(&db, 100);
        for t in &ticks {
            w.append(5, *t).unwrap();
        }
        w.finish().unwrap();
        assert_eq!(db.stats().group_commits, before + 3);
        // The directory as a crash now would leave it: nothing was flushed,
        // so the log holds all three writes.
        copy_dir(src.path(), base.path());
        db.close().unwrap();
    }
    let logs: Vec<_> = std::fs::read_dir(base.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .filter(|p| std::fs::metadata(p).unwrap().len() > 0)
        .collect();
    assert_eq!(logs.len(), 1, "one log holds the three writes: {logs:?}");
    let log_name = logs[0].file_name().unwrap().to_owned();
    let len = std::fs::metadata(&logs[0]).unwrap().len();
    assert!(len > 40_000, "the log is {len} bytes");

    let mut cuts: Vec<u64> = (0..=48).map(|i| len * i / 48).collect();
    cuts.extend([1, len - 1]);
    cuts.sort_unstable();
    cuts.dedup();
    let mut counts = Vec::new();
    for cut in cuts {
        let what = format!("log cut at {cut} of {len}");
        let dir = tempfile::tempdir().unwrap();
        copy_dir(base.path(), dir.path());
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join(&log_name))
            .unwrap();
        f.set_len(cut).unwrap();
        drop(f);
        let db = Db::open(dir.path(), opts()).unwrap_or_else(|e| panic!("{what}: {e}"));
        let n = |prefix: &[u8]| entries(&db, prefix).len();
        let (chunks, stats, sizes) = (n(b"tc/"), n(b"ts/"), n(b"tz/"));
        // Whole writes only: every chunk has both its other keys, and
        // neither is there without it.
        assert_eq!((stats, sizes), (chunks, chunks), "{what}");
        assert!(
            [0, 16, 32, 40].contains(&chunks),
            "{what}: {chunks} chunks is not a whole number of writes"
        );
        let all = query(5, i64::MIN, i64::MAX, false);
        let ticks = all.ticks(&db).unwrap();
        assert_eq!(ticks.len(), chunks * 100, "{what}");
        let want = (
            ticks.len() as u64,
            ticks.iter().map(|t| t.size as u64).sum::<u64>(),
        );
        let mut qs = QueryStats::default();
        let got = all
            .count_and_size_sum(&db, &mut qs)
            .unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(got, want, "{what}");
        assert_eq!(qs.size_values as usize, chunks, "{what}");
        // With statistics the same count, from the statistics keys alone.
        let mut qs = QueryStats::default();
        let with_stats = query(5, i64::MIN, i64::MAX, true)
            .count_and_size_sum(&db, &mut qs)
            .unwrap_or_else(|e| panic!("{what}, with statistics: {e}"));
        assert_eq!(with_stats, want, "{what}, with statistics");
        if cut == len {
            assert_eq!(check_chunks_and_size_columns(&db, &what), 40);
        }
        db.close().unwrap();
        counts.push(chunks);
    }
    assert!(counts.windows(2).all(|w| w[0] <= w[1]), "{counts:?}");
    assert_eq!(counts.first(), Some(&0));
    assert_eq!(counts.last(), Some(&40));
    // Every whole number of writes is seen, so the cuts do land inside
    // each write and not only on their ends.
    for n in [0, 16, 32, 40] {
        assert!(counts.contains(&n), "no cut left {n} chunks: {counts:?}");
    }
    assert!(
        counts.iter().filter(|&&c| c == 16).count() >= 10,
        "few cuts inside the second write: {counts:?}"
    );
}

const CRASH_DIR: &str = "LSM_TS_SIZES_CRASH_DIR";
const CRASH_ROUND: &str = "LSM_TS_SIZES_CRASH_ROUND";

fn crash_opts() -> Options {
    Options {
        memtable_size: 32 << 10,
        level_base_size: 128 << 10,
        target_file_size: 32 << 10,
        block_size: 1024,
        ..Options::default()
    }
}

/// Entry point for the child process of the test below. A no-op unless the
/// environment names a directory: then it appends ticks for three symbols
/// of its round until it is killed, and reports the ticks appended so far
/// in a side file.
#[test]
fn size_column_crash_child() {
    let Ok(dir) = std::env::var(CRASH_DIR) else {
        return;
    };
    let round: u32 = std::env::var(CRASH_ROUND).unwrap().parse().unwrap();
    let db = Db::open(&dir, crash_opts()).unwrap();
    let day = Day::synthetic();
    let mut feeds: Vec<_> = (0..3u32)
        .map(|s| day.symbol_ticks(round * 10 + s, 100_000_000))
        .collect();
    let progress = std::path::Path::new(&dir).join(format!("progress-{round}"));
    let mut w = TsWriter::new(&db, 100);
    let mut appended = 0u64;
    loop {
        for (s, feed) in feeds.iter_mut().enumerate() {
            w.append(round * 10 + s as u32, feed.next().unwrap())
                .unwrap();
        }
        appended += 3;
        if appended.is_multiple_of(3_000) {
            std::fs::write(&progress, appended.to_string()).unwrap();
        }
    }
}

/// A process killed while it loads ticks, with flushes and compactions in
/// flight, leaves a store in which every chunk has its size column: three
/// rounds on one directory, each killed at a different moment.
#[test]
fn a_killed_load_leaves_every_chunk_with_its_size_column() {
    let dir = tempfile::tempdir().unwrap();
    let exe = std::env::current_exe().unwrap();
    let read = |round: u32| -> u64 {
        std::fs::read_to_string(dir.path().join(format!("progress-{round}")))
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    };
    let mut chunks_before = 0;
    for round in 0..3u32 {
        let mut child = Command::new(&exe)
            .args(["--exact", "size_column_crash_child", "--nocapture"])
            .env(CRASH_DIR, dir.path())
            .env(CRASH_ROUND, round.to_string())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        // 60,000 ticks are several memtables, so tables are being written.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while read(round) < 60_000 {
            assert!(
                std::time::Instant::now() < deadline,
                "round {round}: the child appended {} ticks in 60 s",
                read(round)
            );
            assert!(
                child.try_wait().unwrap().is_none(),
                "round {round}: the child exited"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        std::thread::sleep(std::time::Duration::from_millis(
            (round as u64 * 37 + 11) % 90,
        ));
        let acked = read(round);
        assert!(
            child.try_wait().unwrap().is_none(),
            "round {round}: the child exited"
        );
        child.kill().unwrap();
        child.wait().unwrap();

        let db = Db::open(dir.path(), crash_opts()).unwrap();
        let chunks = check_chunks_and_size_columns(&db, &format!("round {round}"));
        // Full chunks of 100 rows only (a partial chunk is written by
        // `finish`, which never ran). The writer holds back at most 16
        // chunks and 99 rows a symbol; everything before that was written.
        let rows = (chunks - chunks_before) as u64 * 100;
        assert!(
            rows + 16 * 100 + 3 * 99 >= acked,
            "round {round}: {rows} rows recovered of {acked} appended"
        );
        let tables = std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "sst")
            })
            .count();
        assert!(
            tables > 0,
            "round {round}: no table was written before the kill"
        );
        db.close().unwrap();
        chunks_before = chunks;
    }
}
