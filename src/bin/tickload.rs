//! Tick-stream ingest benchmark: load order-book messages shaped like the
//! exchange engine's LOBSTER day into the engine with an order-preserving
//! time-series key, then report bytes per row, compression ratio, write
//! amplification and a per-symbol range-scan time.
//!
//! ```text
//! tickload --source data/AMZN_message_10.csv --rows 100000000 --symbols 64 --compression lz4
//! ```
//!
//! Rows are the real day's messages (inter-arrival times, sizes, prices,
//! event types) replayed for `symbols` synthetic symbols across as many
//! synthetic days as `rows` needs; the distribution is real, the volume is
//! not, and the report says so. Without `--source` a built-in generator with
//! the same field shapes is used.
//!
//! Key (order-preserving, see docs/sql.md): `ts/` + symbol u32 BE +
//! timestamp ns (i64, sign-flipped) BE + seq u32 BE. Value: type u8,
//! order_id u64, size u32, price i64, direction i8 (little-endian packed).

use clap::Parser;
use lsm::{Compression, Db, Options, SyncPolicy, WriteOp};
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

#[derive(Parser)]
#[command(about = "Tick-stream ingest benchmark for the LSM engine")]
struct Args {
    /// LOBSTER message CSV (time,type,order_id,size,price,direction).
    #[arg(long)]
    source: Option<PathBuf>,
    #[arg(long, default_value_t = 1_000_000)]
    rows: u64,
    #[arg(long, default_value_t = 16)]
    symbols: u32,
    #[arg(long, default_value_t = 4)]
    threads: usize,
    /// Rows per write_batch call.
    #[arg(long, default_value_t = 256)]
    batch: usize,
    #[arg(long, default_value = "none")]
    compression: String,
    #[arg(long, default_value_t = 64)]
    memtable_mib: usize,
    #[arg(long)]
    dir: Option<PathBuf>,
    #[arg(long, default_value = "results/tickload")]
    out: PathBuf,
    /// Keep the data directory after the run.
    #[arg(long)]
    keep: bool,
}

#[derive(Clone, Copy)]
struct Tick {
    /// Nanoseconds since the day's midnight.
    t_ns: i64,
    typ: u8,
    order_id: u64,
    size: u32,
    price: i64,
    direction: i8,
}

const KEY_LEN: usize = 3 + 4 + 8 + 4;
const VAL_LEN: usize = 1 + 8 + 4 + 8 + 1;

fn key(symbol: u32, day: u32, t_ns: i64, seq: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(KEY_LEN);
    k.extend_from_slice(b"ts/");
    k.extend_from_slice(&symbol.to_be_bytes());
    let ts = (day as i64) * 86_400_000_000_000 + t_ns;
    k.extend_from_slice(&((ts as u64) ^ (1u64 << 63)).to_be_bytes());
    k.extend_from_slice(&seq.to_be_bytes());
    k
}

fn value(t: &Tick, scale: i64) -> Vec<u8> {
    let mut v = Vec::with_capacity(VAL_LEN);
    v.push(t.typ);
    v.extend_from_slice(&t.order_id.to_le_bytes());
    v.extend_from_slice(&t.size.to_le_bytes());
    v.extend_from_slice(&(t.price + scale).to_le_bytes());
    v.push(t.direction as u8);
    v
}

fn load_source(path: &PathBuf) -> Vec<Tick> {
    let f = fs::File::open(path).expect("open source");
    let mut out = Vec::new();
    for line in BufReader::new(f).lines() {
        let line = line.unwrap();
        let mut it = line.split(',');
        let (Some(t), Some(ty), Some(oid), Some(sz), Some(px), Some(dir)) = (
            it.next(),
            it.next(),
            it.next(),
            it.next(),
            it.next(),
            it.next(),
        ) else {
            continue;
        };
        let secs: f64 = t.trim().parse().unwrap_or(0.0);
        out.push(Tick {
            t_ns: (secs * 1e9) as i64,
            typ: ty.trim().parse().unwrap_or(0),
            order_id: oid.trim().parse().unwrap_or(0),
            size: sz.trim().parse().unwrap_or(0),
            price: px.trim().parse().unwrap_or(0),
            direction: dir.trim().parse().unwrap_or(0),
        });
    }
    out
}

fn synthetic_day() -> Vec<Tick> {
    // Same field shapes as the LOBSTER day: 270k events over 6.5 hours.
    let mut out = Vec::with_capacity(270_000);
    let mut t = 34_200_000_000_000i64;
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut px = 2_238_000i64;
    for i in 0..270_000u64 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        t += ((x % 200_000_000) as i64) + 1; // ~0.1 s mean gap
        px += (x >> 20) as i64 % 300 - 150;
        out.push(Tick {
            t_ns: t,
            typ: 1 + (x % 5) as u8,
            order_id: 10_000_000 + i * 7,
            size: 1 + (x % 300) as u32,
            price: px,
            direction: if x & 1 == 0 { 1 } else { -1 },
        });
    }
    out
}

fn loadavg() -> String {
    if let Ok(o) = Command::new("sysctl").args(["-n", "vm.loadavg"]).output() {
        if o.status.success() {
            return String::from_utf8_lossy(&o.stdout).trim().to_string();
        }
    }
    fs::read_to_string("/proc/loadavg")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "unknown".into())
}

fn dir_size(p: &std::path::Path) -> u64 {
    fs::read_dir(p)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter_map(|e| e.metadata().ok())
                .filter(|m| m.is_file())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

fn main() {
    let args = Args::parse();
    let day: Arc<Vec<Tick>> = Arc::new(match &args.source {
        Some(p) => load_source(p),
        None => synthetic_day(),
    });
    assert!(!day.is_empty(), "no ticks loaded");
    let source_desc = match &args.source {
        // File name only: reports are committed, local paths are not.
        Some(p) => format!(
            "{} ({} messages)",
            p.file_name().map_or_else(
                || p.display().to_string(),
                |f| f.to_string_lossy().into_owned()
            ),
            day.len()
        ),
        None => format!("synthetic ({} messages per day)", day.len()),
    };
    let tmp;
    let dir = match &args.dir {
        Some(d) => d.clone(),
        None => {
            tmp = tempfile::tempdir().expect("tempdir");
            tmp.path().join("ticks")
        }
    };
    let compression = match args.compression.as_str() {
        "lz4" => Compression::Lz4,
        _ => Compression::None,
    };
    let opts = Options {
        compression,
        memtable_size: args.memtable_mib << 20,
        sync: SyncPolicy::Never,
        ..Options::default()
    };
    let db = Arc::new(Db::open(&dir, opts).expect("open"));

    let load_before = loadavg();
    let rows_per_symbol = args.rows.div_ceil(args.symbols as u64);
    let next_symbol = Arc::new(AtomicU64::new(0));
    let rows_done = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    let mut hs = Vec::new();
    for _ in 0..args.threads {
        let db = db.clone();
        let day = day.clone();
        let next_symbol = next_symbol.clone();
        let rows_done = rows_done.clone();
        let batch = args.batch;
        let symbols = args.symbols;
        hs.push(std::thread::spawn(move || loop {
            let sym = next_symbol.fetch_add(1, Ordering::Relaxed);
            if sym >= symbols as u64 {
                break;
            }
            let scale = (sym as i64) * 1_000_000;
            let mut written = 0u64;
            let mut d = 0u32;
            let mut ops = Vec::with_capacity(batch);
            'days: loop {
                for (i, t) in day.iter().enumerate() {
                    ops.push(WriteOp::Put(
                        key(sym as u32, d, t.t_ns, i as u32),
                        value(t, scale),
                    ));
                    written += 1;
                    if ops.len() == batch {
                        db.write_batch(std::mem::take(&mut ops)).expect("write");
                        rows_done.fetch_add(batch as u64, Ordering::Relaxed);
                    }
                    if written >= rows_per_symbol {
                        break 'days;
                    }
                }
                d += 1;
            }
            if !ops.is_empty() {
                rows_done.fetch_add(ops.len() as u64, Ordering::Relaxed);
                db.write_batch(ops).expect("write");
            }
        }));
    }
    // Progress line every 5 s.
    let reporter = {
        let rows_done = rows_done.clone();
        let total = args.rows;
        std::thread::spawn(move || {
            let mut last = 0u64;
            loop {
                std::thread::sleep(std::time::Duration::from_secs(5));
                let n = rows_done.load(Ordering::Relaxed);
                if n >= total {
                    break;
                }
                eprintln!(
                    "[{:>6.1}s] {} rows ({:.0} rows/s recent), load {}",
                    t0.elapsed().as_secs_f64(),
                    n,
                    (n - last) as f64 / 5.0,
                    loadavg()
                );
                last = n;
            }
        })
    };
    for h in hs {
        h.join().unwrap();
    }
    let load_secs = t0.elapsed().as_secs_f64();
    let rows = rows_done.load(Ordering::Relaxed);
    drop(reporter);
    let t1 = Instant::now();
    db.flush().expect("flush");
    let flush_secs = t1.elapsed().as_secs_f64();
    let on_disk_before_compact = dir_size(&dir);
    let t2 = Instant::now();
    db.compact_all().expect("compact");
    let compact_secs = t2.elapsed().as_secs_f64();
    let on_disk = dir_size(&dir);
    let stats = db.stats();

    // Range scan of one whole symbol: count rows and sum sizes.
    let sym = 0u32;
    let start = key(sym, 0, 0, 0);
    let end = key(sym + 1, 0, 0, 0);
    let t3 = Instant::now();
    let mut n = 0u64;
    let mut size_sum = 0u64;
    for kv in db.scan(Some(&start), Some(&end)).expect("scan") {
        let (_, v) = kv.expect("scan row");
        n += 1;
        size_sum += u32::from_le_bytes(v[9..13].try_into().unwrap()) as u64;
    }
    let scan_secs = t3.elapsed().as_secs_f64();
    let load_after = loadavg();

    let logical = rows * (KEY_LEN + VAL_LEN) as u64;
    let report = serde_json::json!({
        "source": source_desc,
        "rows": rows,
        "symbols": args.symbols,
        "threads": args.threads,
        "batch": args.batch,
        "compression": args.compression,
        "memtable_mib": args.memtable_mib,
        "load_secs": load_secs,
        "rows_per_sec": rows as f64 / load_secs,
        "flush_secs": flush_secs,
        "compact_secs": compact_secs,
        "logical_bytes": logical,
        "logical_bytes_per_row": KEY_LEN + VAL_LEN,
        "on_disk_bytes_before_compact": on_disk_before_compact,
        "on_disk_bytes": on_disk,
        "on_disk_bytes_per_row": on_disk as f64 / rows as f64,
        "compression_ratio": logical as f64 / on_disk as f64,
        "write_amplification": stats.write_amplification,
        "wal_bytes": stats.wal_bytes,
        "flush_bytes": stats.flush_bytes,
        "compaction_write_bytes": stats.compaction_write_bytes,
        "scan_symbol_rows": n,
        "scan_symbol_secs": scan_secs,
        "scan_rows_per_sec": n as f64 / scan_secs,
        "scan_size_sum": size_sum,
        "machine": { "load_before": load_before, "load_after": load_after,
                     "os": std::env::consts::OS, "arch": std::env::consts::ARCH },
    });
    fs::create_dir_all(&args.out).unwrap();
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let path = args.out.join(format!("{ts}.json"));
    fs::write(&path, serde_json::to_string_pretty(&report).unwrap()).unwrap();
    eprintln!(
        "{rows} rows in {load_secs:.1}s ({:.0} rows/s); on disk {on_disk} B = {:.1} B/row (logical {} B/row, ratio {:.2}x); write amp {:.2}; scan {n} rows in {scan_secs:.3}s; load {load_before} -> {load_after}",
        rows as f64 / load_secs,
        on_disk as f64 / rows as f64,
        KEY_LEN + VAL_LEN,
        logical as f64 / on_disk as f64,
        stats.write_amplification
    );
    eprintln!("report: {}", path.display());
    if args.keep {
        eprintln!("data kept in {}", dir.display());
    }
}
