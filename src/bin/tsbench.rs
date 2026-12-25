//! Columnar tick store vs DuckDB on the same rows.
//!
//! ```text
//! tsbench load   --rows 1000000000 --symbols 64 --source <lobster.csv> --dir <db>
//! tsbench export --rows 1000000000 --symbols 64 --source <lobster.csv> --out <csv dir> --parts 16
//! tsbench query  --dir <db> --symbols 64 --runs 5 [--no-stats]
//! ```
//!
//! `load` writes the columnar chunks (`lsm::ts`) and compacts; `export`
//! writes the identical rows as CSV for `scripts/duckdb_ticks.py`;
//! `query` runs Q1-Q5 (defined in `docs/columnar.md` and mirrored in SQL
//! in the DuckDB script) and prints one JSON line per query with the
//! median time and the result, so the two systems' answers can be compared
//! exactly.

use clap::{Parser, Subcommand};
use lsm::ts::gen::{Day, DAY_NS};
use lsm::ts::{Query, QueryStats, TsWriter};
use lsm::{Compression, Db, Options, SyncPolicy};
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Load {
        #[arg(long)]
        rows: u64,
        #[arg(long, default_value_t = 64)]
        symbols: u32,
        #[arg(long)]
        source: Option<PathBuf>,
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value_t = 16384)]
        chunk_rows: usize,
        #[arg(long, default_value_t = 8)]
        threads: u32,
        #[arg(long, default_value = "none")]
        compression: String,
        #[arg(long, default_value = "results/columnar")]
        out: PathBuf,
    },
    Export {
        #[arg(long)]
        rows: u64,
        #[arg(long, default_value_t = 64)]
        symbols: u32,
        #[arg(long)]
        source: Option<PathBuf>,
        #[arg(long)]
        out: PathBuf,
        #[arg(long, default_value_t = 16)]
        parts: u32,
    },
    Query {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value_t = 64)]
        symbols: u32,
        #[arg(long, default_value_t = 5)]
        runs: usize,
        /// Decode every chunk instead of answering covered chunks from
        /// their header statistics.
        #[arg(long)]
        no_stats: bool,
        #[arg(long, default_value_t = 8)]
        threads: u32,
        #[arg(long, default_value = "none")]
        compression: String,
        #[arg(long, default_value = "results/columnar")]
        out: PathBuf,
    },
}

fn sh(cmd: &str, args: &[&str]) -> String {
    Command::new(cmd)
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|| "unknown".into())
}

fn machine() -> serde_json::Value {
    serde_json::json!({
        "load": sh("sysctl", &["-n", "vm.loadavg"]),
        "cpu": sh("sysctl", &["-n", "machdep.cpu.brand_string"]),
        "cores": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        "os": std::env::consts::OS,
    })
}

fn day(source: &Option<PathBuf>) -> Day {
    match source {
        Some(p) => Day::lobster(p).expect("read source"),
        None => Day::synthetic(),
    }
}

fn opts(compression: &str) -> Options {
    Options {
        sync: SyncPolicy::Never,
        compression: if compression == "lz4" {
            Compression::Lz4
        } else {
            Compression::None
        },
        ..Options::default()
    }
}

fn dir_size(p: &std::path::Path) -> u64 {
    std::fs::read_dir(p)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter_map(|e| e.metadata().ok())
                .filter(|m| m.is_file())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

fn ts_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// The fixed query parameters (also in scripts/duckdb_ticks.py).
const Q_SYMBOL: u32 = 7;
const Q_DAY: i64 = 3;
const HOUR: i64 = 3_600_000_000_000;
const MINUTE: i64 = 60_000_000_000;

fn window() -> (i64, i64) {
    // 10:00 to 11:00 on day 3, inclusive bounds.
    (Q_DAY * DAY_NS + 10 * HOUR, Q_DAY * DAY_NS + 11 * HOUR - 1)
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

/// Run `f` over every symbol on `threads` threads, collecting per-symbol
/// results in symbol order.
fn per_symbol<T: Send>(symbols: u32, threads: u32, f: impl Fn(u32) -> T + Sync) -> Vec<T> {
    let next = AtomicU32::new(0);
    let out: parking_lot::Mutex<Vec<Option<T>>> =
        parking_lot::Mutex::new((0..symbols).map(|_| None).collect());
    std::thread::scope(|s| {
        for _ in 0..threads.max(1) {
            s.spawn(|| loop {
                let sym = next.fetch_add(1, Ordering::Relaxed);
                if sym >= symbols {
                    return;
                }
                let r = f(sym);
                out.lock()[sym as usize] = Some(r);
            });
        }
    });
    out.into_inner().into_iter().map(Option::unwrap).collect()
}

/// The counters of every symbol's query, added up.
fn total<'a>(per_symbol: impl Iterator<Item = &'a QueryStats>) -> QueryStats {
    let mut all = QueryStats::default();
    per_symbol.for_each(|qs| all.add(qs));
    all
}

fn main() {
    match Args::parse().cmd {
        Cmd::Load {
            rows,
            symbols,
            source,
            dir,
            chunk_rows,
            threads,
            compression,
            out,
        } => {
            let day = day(&source);
            let db = Db::open(&dir, opts(&compression)).expect("open");
            let per = rows.div_ceil(symbols as u64);
            let load_before = machine();
            let t0 = Instant::now();
            let totals = per_symbol(symbols, threads, |sym| {
                let mut w = TsWriter::new(&db, chunk_rows);
                for t in day.symbol_ticks(sym, per) {
                    w.append(sym, t).expect("append");
                }
                w.finish_with_size_bytes().expect("finish")
            });
            let load_secs = t0.elapsed().as_secs_f64();
            let t1 = Instant::now();
            db.compact_all().expect("compact");
            let compact_secs = t1.elapsed().as_secs_f64();
            let stats = db.stats();
            let on_disk = dir_size(&dir);
            let chunks: u64 = totals.iter().map(|t| t.0).sum();
            let encoded: u64 = totals.iter().map(|t| t.1).sum();
            let size_column: u64 = totals.iter().map(|t| t.2).sum();
            let total_rows = per * symbols as u64;
            let rec = serde_json::json!({
                "kind": "load",
                "timestamp": ts_now(),
                "source": day.source,
                "rows": total_rows,
                "symbols": symbols,
                "chunk_rows": chunk_rows,
                "threads": threads,
                "compression": compression,
                "load_secs": load_secs,
                "rows_per_sec": total_rows as f64 / load_secs,
                "compact_secs": compact_secs,
                "chunks": chunks,
                "encoded_bytes": encoded,
                "encoded_bytes_per_row": encoded as f64 / total_rows as f64,
                "size_column_bytes": size_column,
                "size_column_bytes_per_row": size_column as f64 / total_rows as f64,
                "on_disk_bytes": on_disk,
                "on_disk_bytes_per_row": on_disk as f64 / total_rows as f64,
                "write_amplification": stats.write_amplification,
                "machine_before": load_before,
                "machine_after": machine(),
            });
            std::fs::create_dir_all(&out).unwrap();
            let path = out.join(format!("load-{}.json", ts_now()));
            std::fs::write(&path, serde_json::to_string_pretty(&rec).unwrap()).unwrap();
            eprintln!("{rec}");
        }
        Cmd::Export {
            rows,
            symbols,
            source,
            out,
            parts,
        } => {
            let day = day(&source);
            std::fs::create_dir_all(&out).unwrap();
            let per = rows.div_ceil(symbols as u64);
            let per_part = symbols.div_ceil(parts);
            std::thread::scope(|s| {
                for p in 0..parts {
                    let (day, out) = (&day, &out);
                    s.spawn(move || {
                        let lo = p * per_part;
                        let hi = ((p + 1) * per_part).min(symbols);
                        if lo >= hi {
                            return;
                        }
                        let f =
                            std::fs::File::create(out.join(format!("part-{p:03}.csv"))).unwrap();
                        let mut w = std::io::BufWriter::with_capacity(1 << 20, f);
                        for sym in lo..hi {
                            for t in day.symbol_ticks(sym, per) {
                                writeln!(
                                    w,
                                    "{sym},{},{},{},{},{},{}",
                                    t.ts, t.typ, t.order_id, t.size, t.price, t.direction
                                )
                                .unwrap();
                            }
                        }
                        w.flush().unwrap();
                    });
                }
            });
            eprintln!(
                "exported {} rows to {}",
                per * symbols as u64,
                out.display()
            );
        }
        Cmd::Query {
            dir,
            symbols,
            runs,
            no_stats,
            threads,
            compression,
            out,
        } => {
            let db = Db::open(&dir, opts(&compression)).expect("open");
            let use_stats = !no_stats;
            let (w0, w1) = window();
            let q = |symbol: u32, t0: i64, t1: i64| Query {
                symbol,
                t0,
                t1,
                use_stats,
            };
            type QFn<'a> = Box<dyn Fn() -> (serde_json::Value, QueryStats) + 'a>;
            let queries: Vec<(&str, &str, QFn)> = vec![
                (
                    "q1",
                    "count, sum(size), min/max price of one symbol, all time",
                    Box::new(|| {
                        let mut qs = QueryStats::default();
                        let s = q(Q_SYMBOL, i64::MIN, i64::MAX)
                            .summary(&db, &mut qs)
                            .unwrap();
                        (
                            serde_json::json!([s.rows, s.size_sum, s.price_min, s.price_max]),
                            qs,
                        )
                    }),
                ),
                (
                    "q2",
                    "VWAP of one symbol over one hour",
                    Box::new(|| {
                        let mut qs = QueryStats::default();
                        let s = q(Q_SYMBOL, w0, w1).summary(&db, &mut qs).unwrap();
                        (
                            serde_json::json!([s.rows, s.size_sum, s.pv_sum.to_string()]),
                            qs,
                        )
                    }),
                ),
                (
                    "q3",
                    "1-minute OHLC bars of one symbol for one day",
                    Box::new(|| {
                        let mut qs = QueryStats::default();
                        let bars = q(Q_SYMBOL, Q_DAY * DAY_NS, (Q_DAY + 1) * DAY_NS - 1)
                            .bars(&db, MINUTE, &mut qs)
                            .unwrap();
                        let sum = |f: fn(&lsm::ts::Bar) -> i64| -> i64 { bars.iter().map(f).sum() };
                        (
                            serde_json::json!([
                                bars.len(),
                                sum(|b| b.open),
                                sum(|b| b.high),
                                sum(|b| b.low),
                                sum(|b| b.close),
                                bars.iter().map(|b| b.volume).sum::<u64>()
                            ]),
                            qs,
                        )
                    }),
                ),
                (
                    "q4",
                    "count and sum(size) per symbol, every row",
                    Box::new(|| {
                        let r = per_symbol(symbols, threads, |sym| {
                            let mut qs = QueryStats::default();
                            let (rows, size_sum) = q(sym, i64::MIN, i64::MAX)
                                .count_and_size_sum(&db, &mut qs)
                                .unwrap();
                            (rows, size_sum, qs)
                        });
                        let qs = total(r.iter().map(|x| &x.2));
                        (
                            serde_json::json!([
                                r.iter().map(|x| x.0).sum::<u64>(),
                                r.iter().map(|x| x.1).sum::<u64>()
                            ]),
                            qs,
                        )
                    }),
                ),
                (
                    "q5",
                    "high minus low per symbol over one hour, every symbol",
                    Box::new(|| {
                        let r = per_symbol(symbols, threads, |sym| {
                            let mut qs = QueryStats::default();
                            let s = q(sym, w0, w1).summary(&db, &mut qs).unwrap();
                            (
                                if s.rows == 0 {
                                    0
                                } else {
                                    s.price_max - s.price_min
                                },
                                s.rows,
                                qs,
                            )
                        });
                        let qs = total(r.iter().map(|x| &x.2));
                        (
                            serde_json::json!([
                                r.iter().map(|x| x.0).sum::<i64>(),
                                r.iter().map(|x| x.1).sum::<u64>()
                            ]),
                            qs,
                        )
                    }),
                ),
            ];
            std::fs::create_dir_all(&out).unwrap();
            let stamp = ts_now();
            let path = out.join(format!(
                "query-lsm-{}-{stamp}.jsonl",
                if use_stats { "stats" } else { "nostats" }
            ));
            let mut f = std::fs::File::create(&path).unwrap();
            for (name, what, run) in &queries {
                let _ = run(); // warm-up
                let mut times = Vec::new();
                let mut last = None;
                for _ in 0..runs {
                    let t = Instant::now();
                    let r = run();
                    times.push(t.elapsed().as_secs_f64() * 1e3);
                    last = Some(r);
                }
                let (result, qs) = last.unwrap();
                let rec = serde_json::json!({
                    "system": "lsm-columnar",
                    "use_stats": use_stats,
                    "query": name,
                    "what": what,
                    "median_ms": median(times.clone()),
                    "times_ms": times,
                    "result": result,
                    "chunks": qs.chunks,
                    "chunks_from_stats": qs.from_stats,
                    "rows_decoded": qs.rows_decoded,
                    "chunk_values": qs.chunk_values,
                    "size_values": qs.size_values,
                    "threads": threads,
                    "timestamp": stamp,
                    "machine": machine(),
                });
                writeln!(f, "{rec}").unwrap();
                eprintln!("{name}: {:.1} ms  {}", rec["median_ms"], rec["result"]);
            }
            eprintln!("results: {}", path.display());
        }
    }
}
