//! Columnar tick path: every query answer must equal a brute-force fold
//! over the same generated rows, with and without header statistics, for
//! windows that start and end inside chunks, on chunk edges, and outside
//! the data.

use lsm::ts::gen::{Day, DAY_NS};
use lsm::ts::{Query, QueryStats, Summary, TsWriter};
use lsm::{Db, Options};

const PER_SYMBOL: u64 = 400_000; // two synthetic days
const SYMBOLS: u32 = 3;

fn brute(day: &Day, sym: u32, t0: i64, t1: i64) -> Summary {
    let mut s = Summary {
        price_min: i64::MAX,
        price_max: i64::MIN,
        ..Default::default()
    };
    for t in day.symbol_ticks(sym, PER_SYMBOL) {
        if t.ts < t0 || t.ts > t1 {
            continue;
        }
        s.rows += 1;
        s.size_sum += t.size as u64;
        s.pv_sum += t.price as i128 * t.size as i128;
        s.price_min = s.price_min.min(t.price);
        s.price_max = s.price_max.max(t.price);
        s.first_price.get_or_insert(t.price);
        s.last_price = Some(t.price);
    }
    s
}

#[test]
fn columnar_answers_match_brute_force() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let day = Day::synthetic();
    let mut w = TsWriter::new(&db, 5_000);
    // Interleave symbols, as a live feed would.
    let mut its: Vec<_> = (0..SYMBOLS)
        .map(|s| day.symbol_ticks(s, PER_SYMBOL))
        .collect();
    let mut live = true;
    while live {
        live = false;
        for (s, it) in its.iter_mut().enumerate() {
            for _ in 0..1_000 {
                if let Some(t) = it.next() {
                    w.append(s as u32, t).unwrap();
                    live = true;
                }
            }
        }
    }
    let (chunks, bytes) = w.finish().unwrap();
    assert_eq!(chunks, SYMBOLS as u64 * PER_SYMBOL.div_ceil(5_000));
    eprintln!(
        "{chunks} chunks, {:.2} encoded bytes per row",
        bytes as f64 / (SYMBOLS as u64 * PER_SYMBOL) as f64
    );
    db.compact_all().unwrap();

    // A whole symbol, back to front.
    let all = Query::all(1).ticks(&db).unwrap();
    assert!(all.iter().copied().eq(day.symbol_ticks(1, PER_SYMBOL)));

    let ticks: Vec<i64> = day.symbol_ticks(0, PER_SYMBOL).map(|t| t.ts).collect();
    let windows = [
        (i64::MIN, i64::MAX),
        (ticks[0], ticks[ticks.len() - 1]),
        (ticks[4_999], ticks[5_000]),    // straddles a chunk edge
        (ticks[5_000], ticks[9_999]),    // exactly one chunk
        (ticks[12_345], ticks[123_456]), // starts and ends inside chunks
        (
            DAY_NS + 10 * 3_600_000_000_000,
            DAY_NS + 11 * 3_600_000_000_000 - 1,
        ),
        (ticks[ticks.len() - 1] + 1, i64::MAX), // after the data
        (i64::MIN, ticks[0] - 1),               // before it
    ];
    for sym in 0..SYMBOLS {
        for &(t0, t1) in &windows {
            let want = brute(&day, sym, t0, t1);
            for use_stats in [true, false] {
                let mut qs = QueryStats::default();
                let q = Query {
                    symbol: sym,
                    t0,
                    t1,
                    use_stats,
                };
                let got = q.summary(&db, &mut qs).unwrap();
                assert_eq!(got, want, "symbol {sym} [{t0}, {t1}] stats {use_stats}");
                if !use_stats {
                    assert_eq!(qs.from_stats, 0);
                }
            }
        }
    }
    // Header statistics actually skip decoding.
    let mut qs = QueryStats::default();
    Query::all(2).summary(&db, &mut qs).unwrap();
    assert_eq!(qs.from_stats, qs.chunks);
    assert_eq!(qs.rows_decoded, 0);

    // Minute bars over one day equal a brute-force bucketing.
    let width = 60_000_000_000i64;
    for use_stats in [true, false] {
        let q = Query {
            symbol: 2,
            t0: DAY_NS,
            t1: 2 * DAY_NS - 1,
            use_stats,
        };
        let bars = q.bars(&db, width, &mut QueryStats::default()).unwrap();
        let mut want: Vec<(i64, i64, i64, i64, i64, u64)> = Vec::new();
        for t in day.symbol_ticks(2, PER_SYMBOL) {
            if t.ts < DAY_NS || t.ts >= 2 * DAY_NS {
                continue;
            }
            let b = t.ts.div_euclid(width) * width;
            match want.last_mut() {
                Some(x) if x.0 == b => {
                    x.2 = x.2.max(t.price);
                    x.3 = x.3.min(t.price);
                    x.4 = t.price;
                    x.5 += t.size as u64;
                }
                _ => want.push((b, t.price, t.price, t.price, t.price, t.size as u64)),
            }
        }
        let got: Vec<_> = bars
            .iter()
            .map(|b| (b.start, b.open, b.high, b.low, b.close, b.volume))
            .collect();
        assert_eq!(got, want, "bars, stats {use_stats}");
    }

    // Out-of-order appends are refused.
    let mut w = TsWriter::new(&db, 10);
    let t = day.symbol_ticks(9, 2).collect::<Vec<_>>();
    w.append(9, t[1]).unwrap();
    assert!(w.append(9, t[0]).is_err());
}
