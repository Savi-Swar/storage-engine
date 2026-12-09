//! The columnar tick path through a real engine: queries answered from the
//! statistics keys agree with queries that decode every chunk and with a
//! brute-force model of the rows, each chunk has exactly one statistics key,
//! and a chunk set from before the statistics keys is refused, not answered
//! or added to.

use lsm::ts::gen::Day;
use lsm::ts::{chunk_key, encode_chunk, Query, QueryStats, Summary, Tick, TsWriter};
use lsm::{Db, Options};

const SYMBOLS: u32 = 3;
const ROWS: u64 = 20_500; // 20 full chunks of 1,000 and one partial chunk per symbol

fn load(db: &Db) -> Vec<Vec<Tick>> {
    let day = Day::synthetic();
    let rows: Vec<Vec<Tick>> = (0..SYMBOLS)
        .map(|s| day.symbol_ticks(s, ROWS).collect())
        .collect();
    let mut w = TsWriter::new(db, 1_000);
    // Interleave symbols, as a feed would.
    for i in 0..ROWS as usize {
        for (s, r) in rows.iter().enumerate() {
            w.append(s as u32, r[i]).unwrap();
        }
    }
    w.finish().unwrap();
    rows
}

fn model(rows: &[Tick], t0: i64, t1: i64) -> Summary {
    let r: Vec<&Tick> = rows.iter().filter(|t| t0 <= t.ts && t.ts <= t1).collect();
    Summary {
        rows: r.len() as u64,
        size_sum: r.iter().map(|t| t.size as u64).sum(),
        pv_sum: r.iter().map(|t| t.price as i128 * t.size as i128).sum(),
        price_min: r.iter().map(|t| t.price).min().unwrap_or(i64::MAX),
        price_max: r.iter().map(|t| t.price).max().unwrap_or(i64::MIN),
        first_price: r.first().map(|t| t.price),
        last_price: r.last().map(|t| t.price),
    }
}

#[test]
fn statistics_keys_answer_like_decoding_every_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let rows = load(&db);
    for (s, r) in rows.iter().enumerate() {
        let (lo, hi) = (r[0].ts, r[r.len() - 1].ts);
        let mid = |f: f64| lo + ((hi - lo) as f64 * f) as i64;
        // All time, ranges cutting chunks, one point, and an empty range.
        let ranges = [
            (i64::MIN, i64::MAX),
            (mid(0.13), mid(0.71)),
            (lo, mid(0.5)),
            (mid(0.5), hi),
            (r[777].ts, r[777].ts),
            (hi + 1, i64::MAX),
        ];
        for (t0, t1) in ranges {
            let q = Query {
                symbol: s as u32,
                t0,
                t1,
                use_stats: true,
            };
            let nq = Query {
                use_stats: false,
                ..q
            };
            let (mut a, mut b) = (QueryStats::default(), QueryStats::default());
            let want = model(r, t0, t1);
            assert_eq!(
                q.summary(&db, &mut a).unwrap(),
                want,
                "symbol {s} [{t0}, {t1}]"
            );
            assert_eq!(nq.summary(&db, &mut b).unwrap(), want);
            assert_eq!(a.chunks, b.chunks, "the same chunks either way");
            assert_eq!(b.from_stats, 0);
            if (t0, t1) == (i64::MIN, i64::MAX) {
                assert_eq!(a.chunks, 21);
                assert_eq!(a.from_stats, 21, "all time: no chunk is read");
                assert_eq!(a.rows_decoded, 0);
            }
            // Bars of an hour (whole chunks in one bar, from statistics) and of
            // a second (chunks spanning bars, read and decoded).
            for width in [3_600_000_000_000i64, 1_000_000_000] {
                let (mut c, mut d) = (QueryStats::default(), QueryStats::default());
                assert_eq!(
                    q.bars(&db, width, &mut c).unwrap(),
                    nq.bars(&db, width, &mut d).unwrap(),
                    "bars of {width} ns, symbol {s} [{t0}, {t1}]"
                );
            }
            let ticks: Vec<Tick> = r
                .iter()
                .copied()
                .filter(|t| t0 <= t.ts && t.ts <= t1)
                .collect();
            assert_eq!(q.ticks(&db).unwrap(), ticks);
            assert_eq!(nq.ticks(&db).unwrap(), ticks);
        }
    }
}

#[test]
fn every_chunk_has_one_statistics_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    load(&db);
    let suffixes = |prefix: &[u8], end: &[u8]| -> Vec<(Vec<u8>, Vec<u8>)> {
        db.scan(Some(prefix), Some(end))
            .unwrap()
            .map(|kv| {
                let (k, v) = kv.unwrap();
                (k[prefix.len()..].to_vec(), v)
            })
            .collect()
    };
    let chunks = suffixes(b"tc/", b"tc0");
    let stats = suffixes(b"ts/", b"ts0");
    assert_eq!(chunks.len(), 21 * SYMBOLS as usize);
    assert_eq!(chunks.len(), stats.len());
    for ((ck, cv), (sk, sv)) in chunks.iter().zip(&stats) {
        assert_eq!(ck, sk);
        assert!(sv.len() < 100, "statistics value of {} bytes", sv.len());
        assert_eq!(&cv[..sv.len()], &sv[..], "the chunk header's statistics");
    }
}

#[test]
fn chunks_without_statistics_keys_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    // A chunk written the old way: the chunk key only.
    let t: Vec<Tick> = Day::synthetic().symbol_ticks(5, 100).collect();
    db.put(&chunk_key(5, t[99].ts, t[0].ts, 1), &encode_chunk(&t))
        .unwrap();
    let mut qs = QueryStats::default();
    let e = Query::all(5).summary(&db, &mut qs).unwrap_err().to_string();
    assert!(e.contains("reload"), "{e}");
    let old = Query {
        use_stats: false,
        ..Query::all(5)
    };
    assert_eq!(old.summary(&db, &mut qs).unwrap().rows, 100);
    // A symbol with no chunks at all is simply empty.
    assert_eq!(Query::all(6).summary(&db, &mut qs).unwrap().rows, 0);
}

#[test]
fn a_writer_refuses_to_add_to_chunks_without_statistics_keys() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let t: Vec<Tick> = Day::synthetic().symbol_ticks(5, 200).collect();
    // The first 100 ticks written the old way: the chunk key only.
    db.put(
        &chunk_key(5, t[99].ts, t[0].ts, 1),
        &encode_chunk(&t[..100]),
    )
    .unwrap();
    // Adding the next 100 with statistics would leave a symbol whose
    // statistics cover only some of its chunks.
    let mut w = TsWriter::new(&db, 100);
    let e = t[100..]
        .iter()
        .try_for_each(|x| w.append(5, *x))
        .and_then(|()| w.finish().map(|_| ()))
        .unwrap_err()
        .to_string();
    assert!(e.contains("reload"), "{e}");
    // Nothing was added: still refused by a statistics query, still the old
    // rows only without statistics.
    assert!(db
        .scan(Some(b"ts/"), Some(b"ts0"))
        .unwrap()
        .next()
        .is_none());
    let mut qs = QueryStats::default();
    let e = Query::all(5).summary(&db, &mut qs).unwrap_err().to_string();
    assert!(e.contains("reload"), "{e}");
    let old = Query {
        use_stats: false,
        ..Query::all(5)
    };
    assert_eq!(old.summary(&db, &mut qs).unwrap().rows, 100);
}

#[test]
fn a_second_writer_adds_to_a_symbol_that_has_statistics_keys() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let t: Vec<Tick> = Day::synthetic().symbol_ticks(5, 300).collect();
    for part in [&t[..150], &t[150..]] {
        let mut w = TsWriter::new(&db, 100);
        for x in part {
            w.append(5, *x).unwrap();
        }
        w.finish().unwrap();
    }
    let mut qs = QueryStats::default();
    assert_eq!(
        Query::all(5).summary(&db, &mut qs).unwrap(),
        model(&t, i64::MIN, i64::MAX)
    );
    assert_eq!(Query::all(5).ticks(&db).unwrap(), t);
}

fn tick(ts: i64) -> Tick {
    Tick {
        ts,
        typ: 1,
        order_id: ts as u64,
        size: 10,
        price: 100 + ts,
        direction: 1,
    }
}

fn write(db: &Db, symbol: u32, chunk_rows: usize, ts: &[i64]) -> lsm::Result<()> {
    let mut w = TsWriter::new(db, chunk_rows);
    for &t in ts {
        w.append(symbol, tick(t))?;
    }
    w.finish().map(|_| ())
}

#[test]
fn a_tick_before_the_last_chunk_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    // Chunks of 2: 10 and 20 form a chunk, then 5 would start one that
    // overlaps it, and a query up to 7 would stop at the first chunk and
    // miss the tick at 5.
    let e = write(&db, 1, 2, &[10, 20, 5, 30]).unwrap_err().to_string();
    assert!(e.contains("tick at 5 after 20"), "{e}");
    // A tick at the same time as the last one is in order.
    write(&db, 2, 2, &[10, 20, 20, 30]).unwrap();
    let mut qs = QueryStats::default();
    assert_eq!(Query::all(2).summary(&db, &mut qs).unwrap().rows, 4);
}

#[test]
fn a_second_writer_continues_after_the_stored_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    write(&db, 1, 2, &[10, 20, 30]).unwrap();
    let e = write(&db, 1, 2, &[15]).unwrap_err().to_string();
    assert!(e.contains("tick at 15 after 30"), "{e}");
    write(&db, 1, 2, &[30, 40]).unwrap();
    let ticks: Vec<i64> = Query::all(1)
        .ticks(&db)
        .unwrap()
        .iter()
        .map(|t| t.ts)
        .collect();
    assert_eq!(ticks, [10, 20, 30, 30, 40]);
    // Chunks with the same first and last time from two writers get
    // different chunk numbers, so the second does not overwrite the first.
    write(&db, 3, 2, &[100, 100]).unwrap();
    write(&db, 3, 2, &[100, 100]).unwrap();
    let mut qs = QueryStats::default();
    assert_eq!(Query::all(3).summary(&db, &mut qs).unwrap().rows, 4);
}

#[test]
fn a_refusal_is_repeated_and_looks_only_at_its_own_symbol() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    // Symbol 5 the old way; symbol 6 next to it with statistics keys.
    let t: Vec<Tick> = Day::synthetic().symbol_ticks(5, 100).collect();
    db.put(&chunk_key(5, t[99].ts, t[0].ts, 1), &encode_chunk(&t))
        .unwrap();
    write(&db, 6, 10, &[1, 2, 3]).unwrap();
    let mut w = TsWriter::new(&db, 10);
    let later = t[99].ts + 1;
    for _ in 0..3 {
        let e = w.append(5, tick(later)).unwrap_err().to_string();
        assert!(e.contains("reload"), "{e}");
    }
    w.finish().unwrap();
    assert!(db
        .scan(Some(b"ts/\0\0\0\x05"), Some(b"ts/\0\0\0\x06"))
        .unwrap()
        .next()
        .is_none());
}

#[test]
fn the_last_symbol_is_answered_from_its_statistics() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    write(&db, u32::MAX, 2, &[1, 2, 3]).unwrap();
    write(&db, u32::MAX, 2, &[4, 5]).unwrap();
    let mut qs = QueryStats::default();
    let s = Query::all(u32::MAX).summary(&db, &mut qs).unwrap();
    assert_eq!(s.rows, 5);
    assert_eq!(
        qs.from_stats, qs.chunks,
        "every chunk answered from statistics"
    );
}
