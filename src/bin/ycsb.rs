//! YCSB-style benchmark driver for this engine and (behind the
//! `rocksdb-bench` feature) RocksDB, with the same key generator, threads
//! and histograms for both. See DESIGN.md section 9 for the methodology.
//!
//! Workloads follow the YCSB core spec: A 50/50 read/update, B 95/5,
//! C read-only, D 95/5 read/insert (latest), E 95/5 scan/insert,
//! F 50/50 read/read-modify-write. Zipfian theta 0.99, scan length uniform
//! 1..=100. Keys are `user` + 16 hex digits of a 64-bit hash of the record
//! id, so the load phase writes in random key order (YCSB's default
//! hashed-key behaviour).
//!
//! `fillseq` and `fillrandom` are write-only loads for the write-path
//! comparison (scripts/fillbench.sh): every record once, keys in ascending
//! order or in hashed (random) order, then flush and wait for compaction.
//! They report writes/s, write amplification from the engine's own counters
//! and from the operating system's disk-write counters, and space
//! amplification, and then check that every record reads back.

use clap::Parser;
use hdrhistogram::Histogram;
use rand::rngs::StdRng;
use rand::{Rng, RngCore, SeedableRng};
use serde_json::{json, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Parser, Debug, Clone)]
#[command(about = "YCSB A-F against the from-scratch LSM engine and RocksDB")]
struct Args {
    /// lsm | rocksdb
    #[arg(long, default_value = "lsm")]
    engine: String,
    /// a | b | c | d | e | f | load | scan1m | fillseq | fillrandom | all
    #[arg(long, default_value = "a")]
    workload: String,
    #[arg(long, default_value_t = 1_000_000)]
    records: u64,
    #[arg(long, default_value_t = 1_000_000)]
    ops: u64,
    /// Bound the run phase by time instead of by `--ops`: after the warmup,
    /// the client threads run the workload for this many seconds. An
    /// operation is measured if it starts inside that window: `run.ops`
    /// counts those, the latency histograms hold those and no others, and
    /// `run.secs` is the window as it ended (when the last of them
    /// returned), which the throughput divides by. Not allowed with
    /// `--ops`.
    #[arg(long, conflicts_with = "ops", value_parser = clap::value_parser!(u64).range(1..))]
    run_secs: Option<u64>,
    /// With `--run-secs`: run the workload for this many seconds first.
    /// Warmup operations are counted (`run.warmup_ops`) and are in no
    /// latency histogram and not in the throughput. What they write stays
    /// in the byte totals, on both sides of each amplification figure.
    /// `run.cache_stats` starts after the warmup too; `engine_stats`
    /// counts from when the database was opened, the warmup included. Not
    /// allowed with `--ops` either.
    #[arg(
        long,
        default_value_t = 0,
        requires = "run_secs",
        conflicts_with = "ops"
    )]
    warmup_secs: u64,
    #[arg(long, default_value_t = 8)]
    threads: usize,
    #[arg(long, default_value_t = 1000)]
    value_size: usize,
    /// Parent directory for the database; a fresh subdirectory per run.
    #[arg(long, default_value = "bench-data")]
    dir: PathBuf,
    /// Append one JSON object per run to this file (JSON lines).
    #[arg(long)]
    json: Option<PathBuf>,
    /// Repeat each (engine, workload) this many times from a fresh load.
    #[arg(long, default_value_t = 1)]
    runs: usize,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Skip the flush + wait-for-compaction between load and run phases.
    #[arg(long, default_value_t = false)]
    no_settle: bool,
    /// After the settle, also empty L0, so every run starts with an empty
    /// L0: this engine compacts every L0 file into L1; RocksDB lowers its
    /// L0 compaction trigger to 1, waits for its compactions to finish and
    /// restores the trigger, so its own picker moves L0 into L1. Without it, L0 holds anywhere
    /// from none to trigger - 1 files after the settle, by timing.
    /// Not allowed with --no-settle: emptying L0 settles the tree first.
    #[arg(long, default_value_t = false, conflicts_with = "no_settle")]
    settle_l0_empty: bool,
    /// After the run phase is measured, settle (flush and wait for
    /// compaction) and measure again into `run.after_settle`. The run
    /// phase's own figures stay as read right after its last operation.
    #[arg(long, default_value_t = false)]
    settle_after_run: bool,
    /// Keep the database directory after the run.
    #[arg(long, default_value_t = false)]
    keep: bool,
    /// Run on a database already loaded and settled at
    /// `<dir>/<engine>-<workload>` (one made by `--workload load --keep`,
    /// copied there): no load and no settle before the run phase. The
    /// engine's counters and pick trace then cover the run phase and its
    /// settle only, and write amplification counts the run's writes only.
    /// The row's `load` is null and `existing` is true.
    #[arg(long, default_value_t = false)]
    existing: bool,
    /// Memtable / write buffer size in MiB (both engines).
    #[arg(long, default_value_t = 64)]
    memtable_mib: usize,
    /// Block cache size in MiB (both engines).
    #[arg(long, default_value_t = 256)]
    cache_mib: usize,
    /// Block cache shards (lsm only; RocksDB keeps its default).
    #[arg(long, default_value_t = 16)]
    block_cache_shards: usize,
    /// Background compaction threads (lsm only; RocksDB keeps its
    /// default of max_background_jobs = 2).
    #[arg(long, default_value_t = 1)]
    compaction_threads: usize,
    /// Level-n file pick (lsm only): rr (round-robin) or min (fewest
    /// overlapping bytes below, RocksDB's default and, since the amp-20
    /// retry, this engine's).
    #[arg(long, default_value = "min")]
    compaction_pick: String,
    /// lsm only: score a level less the bytes already being compacted out
    /// of it (`Options::score_less_in_flight`, the pick study). The engine's
    /// default since the amp-20 retry; the flag stays for old commands.
    #[arg(
        long,
        default_value_t = false,
        conflicts_with = "no_score_less_in_flight"
    )]
    score_less_in_flight: bool,
    /// lsm only: score each level whole, the engine's default before the
    /// amp-20 retry.
    #[arg(long, default_value_t = false)]
    no_score_less_in_flight: bool,
    /// lsm only: cut compaction outputs at the next level's file
    /// boundaries (`Options::align_compaction_outputs`, RocksDB's
    /// `level_compaction_dynamic_file_size`).
    #[arg(long, default_value_t = false)]
    align_outputs: bool,
    /// RocksDB's statistics (rocksdb only): `on` (`enable_statistics()` at
    /// its default level, as every run before Dec 10), `counters`
    /// (`ExceptHistogramOrTimers`) or `off`. On a Linux runner `on` made
    /// RocksDB 2.8x slower in fillseq and `counters` 2.3x
    /// (`results/fillbench/2026-12-10-rocksdb-runner/`). With `off`
    /// RocksDB reports no byte counts of its own; use
    /// `process_write_amplification`, which matched its own count within 1%
    /// on Linux (it lags on macOS).
    #[arg(long, default_value = "on")]
    rocksdb_stats: String,
    /// RocksDB's setup in the fills (rocksdb only). `off`: this engine's
    /// shape, as in every run before this flag. `t1`, `t2` and `t3` are
    /// three setups taken from RocksDB's own guides, helper functions and
    /// benchmark script (`rocks::tune`; the sources are in
    /// `results/2027-01-01-ltm-tuned-h2h/plan.md`). They keep
    /// `--memtable-mib` and `--cache-mib`.
    #[arg(long, default_value = "off", value_parser = ["off", "t1", "t2", "t3"])]
    rocksdb_tuning: String,
    /// fillseq and fillrandom only: compaction runs, but its backlog never
    /// slows or stops a writer. Both engines lose their L0 slowdown and stop
    /// triggers, and RocksDB its two pending-compaction limits, as its wiki's
    /// page on write stalls offers. A writer still waits when too many
    /// memtables are unflushed.
    #[arg(long, default_value_t = false)]
    lift_stall_limits: bool,
    /// fillseq and fillrandom only: no compaction, and no slowdown or stop
    /// for a deep L0, in either engine. Memtables are still flushed, and a
    /// writer still waits when too many are unflushed. The load then
    /// measures the write path and its flushes alone, and the tree is left
    /// as the L0 files the flushes made.
    #[arg(long, default_value_t = false)]
    no_compaction: bool,
    /// This engine only: time each write group's serial steps (writer
    /// lock wait, WAL write, memtable inserts, waking followers) into the
    /// `wp_*` fields of `engine_stats`.
    #[arg(long, default_value_t = false)]
    time_write_path: bool,
    /// This engine only: record every compaction pick (level, sizes, what
    /// was in flight) into `engine_stats.picks`. Diagnostic
    /// (docs/pick-study.md); off by default.
    #[arg(long, default_value_t = false)]
    trace_picks: bool,
    /// Sync every write: this engine fsyncs its WAL once per write group
    /// (`SyncPolicy::Always`), RocksDB sets `WriteOptions::sync`. Off by
    /// default, as in every published figure.
    #[arg(long, default_value_t = false)]
    sync: bool,
    /// The order the load phase writes its records in. `random` (the
    /// default, and every load before this flag): each thread writes its
    /// own range of record ids, so the hashed keys arrive in random key
    /// order. `sorted`: the same hashed keys in ascending key order, the
    /// threads taking places in one sorted list from a shared counter as
    /// `fillseq` takes ids, so keys are out of order only among the writes
    /// in flight at once. The list of (key hash, id) is built before the
    /// load is timed (`load.order_prep_secs`) and takes 16 bytes a record
    /// until the load ends. For `load`, `a` to `f` and `scan1m`; not for
    /// the fills, whose order is their name, or with `--existing`.
    #[arg(long, default_value = "random", value_parser = ["random", "sorted"])]
    load_order: String,
}

// ---------------------------------------------------------------------------
// Store abstraction
// ---------------------------------------------------------------------------

trait Store: Send + Sync {
    fn put(&self, k: &[u8], v: &[u8]);
    fn get(&self, k: &[u8]) -> Option<Vec<u8>>;
    /// Count up to `n` rows starting at `start`.
    fn scan(&self, start: &[u8], n: usize) -> usize;
    /// Flush and wait for compaction to go quiet.
    fn settle(&self);
    /// Empty L0 by compacting it into L1 (RocksDB: through its own picker,
    /// with the L0 trigger at 1). Returns true only if L0 is empty
    /// afterwards; false if the engine has no such step.
    fn empty_l0(&self) -> bool {
        false
    }
    /// Total bytes the engine wrote to disk (WAL + flush + compaction).
    fn bytes_written(&self) -> Option<u64>;
    fn extra(&self) -> Value;
    /// Zero the engine's cache counts (lsm with `cache-stats` only).
    fn reset_cache_stats(&self) {}
    /// The engine's cache counts since the last reset, if it keeps them.
    fn cache_stats(&self) -> Option<Value> {
        None
    }
}

struct LsmStore(lsm::Db);

impl Store for LsmStore {
    fn put(&self, k: &[u8], v: &[u8]) {
        self.0.put(k, v).unwrap()
    }
    fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
        self.0.get(k).unwrap()
    }
    fn scan(&self, start: &[u8], n: usize) -> usize {
        self.0
            .scan(Some(start), None)
            .unwrap()
            .take(n)
            .map(|r| r.unwrap())
            .fold(0, |c, _| c + 1)
    }
    fn settle(&self) {
        self.0.compact_all().unwrap()
    }
    fn empty_l0(&self) -> bool {
        self.0.compact_l0().unwrap();
        true
    }
    fn bytes_written(&self) -> Option<u64> {
        let s = self.0.stats();
        Some(s.wal_bytes + s.flush_bytes + s.compaction_write_bytes)
    }
    fn extra(&self) -> Value {
        serde_json::to_value(self.0.stats()).unwrap()
    }
    fn reset_cache_stats(&self) {
        self.0.reset_cache_stats()
    }
    fn cache_stats(&self) -> Option<Value> {
        cfg!(feature = "cache-stats").then(|| {
            json!({
                "block": self.0.block_cache_stats(),
                "table": self.0.table_cache_stats(),
            })
        })
    }
}

/// This engine's options for a run.
fn lsm_options(args: &Args) -> lsm::Options {
    let mut opts = lsm::Options {
        memtable_size: args.memtable_mib << 20,
        block_cache_size: args.cache_mib << 20,
        block_cache_shards: args.block_cache_shards,
        compaction_threads: args.compaction_threads,
        compaction_pick: match args.compaction_pick.as_str() {
            "rr" => lsm::db::CompactionPick::RoundRobin,
            "min" => lsm::db::CompactionPick::MinOverlap,
            other => panic!("--compaction-pick {other}: use rr or min"),
        },
        score_less_in_flight: !args.no_score_less_in_flight,
        align_compaction_outputs: args.align_outputs,
        sync: if args.sync {
            lsm::SyncPolicy::Always
        } else {
            lsm::SyncPolicy::Never
        },
        ..lsm::Options::default()
    };
    if args.no_compaction {
        // No number of L0 files reaches these, and nothing but L0's count
        // starts a compaction of a tree that is all L0.
        opts.l0_compaction_trigger = usize::MAX;
    }
    if args.no_compaction || args.lift_stall_limits {
        opts.l0_slowdown_trigger = usize::MAX;
        opts.l0_stop_trigger = usize::MAX;
    }
    opts
}

fn open_lsm(path: &Path, args: &Args) -> Box<dyn Store> {
    let db = lsm::Db::open(path, lsm_options(args)).unwrap();
    db.time_write_path(args.time_write_path);
    if args.trace_picks {
        db.trace_picks(true);
    }
    Box::new(LsmStore(db))
}

#[cfg(feature = "rocksdb-bench")]
mod rocks {
    use super::*;
    use rocksdb::{
        BlockBasedOptions, Cache, DBCompressionType, IteratorMode, Options, WaitForCompactOptions,
        WriteOptions, DB,
    };

    /// RocksDB's L0 compaction trigger (its default).
    const L0_TRIGGER: i32 = 4;

    pub struct RocksStore {
        db: DB,
        opts: Options,
        wo: WriteOptions,
    }

    impl Store for RocksStore {
        fn put(&self, k: &[u8], v: &[u8]) {
            self.db.put_opt(k, v, &self.wo).unwrap()
        }
        fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
            self.db.get(k).unwrap()
        }
        fn scan(&self, start: &[u8], n: usize) -> usize {
            self.db
                .iterator(IteratorMode::From(start, rocksdb::Direction::Forward))
                .take(n)
                .map(|r| r.unwrap())
                .fold(0, |c, _| c + 1)
        }
        fn settle(&self) {
            self.db.flush().unwrap();
            let mut w = WaitForCompactOptions::default();
            w.set_flush(true);
            self.db.wait_for_compact(&w).unwrap();
        }
        fn empty_l0(&self) -> bool {
            // L0 into L1 only, as this engine's compact_l0: with the L0
            // trigger at 1, RocksDB's own picker compacts any L0 file into
            // L1; the levels below stay as they are unless L1 outgrows its
            // target, as in any compaction. (A manual compact_range would
            // push every level down into the last one.)
            let set = |n: i32| {
                let v = n.to_string();
                self.db
                    .set_options(&[("level0_file_num_compaction_trigger", v.as_str())])
                    .unwrap()
            };
            set(1);
            let mut w = WaitForCompactOptions::default();
            w.set_flush(true);
            self.db.wait_for_compact(&w).unwrap();
            set(L0_TRIGGER);
            // True only if L0 really is empty afterwards.
            self.db
                .property_int_value("rocksdb.num-files-at-level0")
                .unwrap()
                == Some(0)
        }
        fn bytes_written(&self) -> Option<u64> {
            let s = self.opts.get_statistics()?;
            let mut total = 0u64;
            for name in [
                "rocksdb.wal.bytes",
                "rocksdb.flush.write.bytes",
                "rocksdb.compact.write.bytes",
            ] {
                total += stat_count(&s, name)?;
            }
            Some(total)
        }
        fn extra(&self) -> Value {
            let s = self.opts.get_statistics().unwrap_or_default();
            let mut m = serde_json::Map::new();
            for name in [
                "rocksdb.wal.bytes",
                "rocksdb.flush.write.bytes",
                "rocksdb.compact.write.bytes",
                "rocksdb.compact.read.bytes",
                "rocksdb.bloom.filter.useful",
                "rocksdb.stall.micros",
                // A histogram: its count is 0 when the statistics level
                // drops histograms (`--rocksdb-stats counters`).
                "rocksdb.db.get.micros",
            ] {
                if let Some(v) = stat_count(&s, name) {
                    m.insert(name.to_string(), json!(v));
                }
            }
            if let Ok(Some(l)) = self.db.property_value("rocksdb.levelstats") {
                m.insert("levelstats".into(), json!(l));
            }
            // RocksDB's own tables of compaction bytes per level and of
            // write stalls. It keeps them whether statistics are on or
            // not, so a run with `--rocksdb-stats off` still says whether
            // RocksDB stalled.
            for (name, key) in [
                ("rocksdb.dbstats", "dbstats"),
                ("rocksdb.cfstats", "cfstats"),
            ] {
                if let Ok(Some(s)) = self.db.property_value(name) {
                    m.insert(key.into(), json!(s));
                }
            }
            Value::Object(m)
        }
    }

    /// `--rocksdb-tuning`: the setup RocksDB's own sources advise for many
    /// writers and a database larger than memory, over the options `open`
    /// has set. The L0 slowdown and stop triggers are `open`'s: RocksDB's
    /// defaults (20 and 36), or none with `--lift-stall-limits`.
    fn tune(opts: &mut Options, bbo: &mut BlockBasedOptions, args: &Args) {
        let budget = 4 * (args.memtable_mib << 20);
        match args.rocksdb_tuning.as_str() {
            "off" => return,
            // Level compaction at its defaults, with room for more
            // unflushed memtables.
            "t1" => opts.set_max_write_buffer_number(6),
            // RocksDB's helper for level compaction: memtables of a quarter
            // of the budget, up to 6, two merged per flush, L0 compacted at
            // 2 files, L1 the size of the budget. It turns LZ4 on for the
            // deeper levels; compression is off for both engines.
            "t2" => {
                opts.optimize_level_style_compaction(budget);
                opts.set_compression_per_level(&[DBCompressionType::None; 7]);
            }
            // The same for universal compaction, with the trigger and the
            // number of levels RocksDB's benchmark script gives it.
            "t3" => {
                opts.optimize_universal_style_compaction(budget);
                opts.set_level_zero_file_num_compaction_trigger(8);
                opts.set_num_levels(40);
            }
            other => panic!("--rocksdb-tuning must be off, t1, t2 or t3, not {other}"),
        }
        // For level compaction only: RocksDB turns it off for universal.
        opts.set_level_compaction_dynamic_level_bytes(args.rocksdb_tuning != "t3");
        opts.set_max_background_jobs(6);
        opts.set_max_subcompactions(4);
        opts.set_enable_pipelined_write(true);
        opts.set_bytes_per_sync(1 << 20);
        opts.set_max_open_files(-1);
        bbo.set_block_size(16 << 10);
        bbo.set_cache_index_and_filter_blocks(true);
        bbo.set_pin_l0_filter_and_index_blocks_in_cache(true);
        bbo.set_optimize_filters_for_memory(true);
        bbo.set_format_version(6);
    }

    fn stat_count(stats: &str, name: &str) -> Option<u64> {
        // Lines look like: "rocksdb.compact.write.bytes COUNT : 12345"
        let line = stats
            .lines()
            .find(|l| l.starts_with(name) && l[name.len()..].starts_with(' '))?;
        let after = line.split("COUNT :").nth(1)?;
        after.split_whitespace().next()?.parse().ok()
    }

    pub fn open(path: &Path, args: &Args) -> Box<dyn Store> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_write_buffer_size(args.memtable_mib << 20);
        opts.set_max_write_buffer_number(3);
        opts.set_level_zero_file_num_compaction_trigger(L0_TRIGGER);
        opts.set_level_zero_slowdown_writes_trigger(20);
        opts.set_level_zero_stop_writes_trigger(36);
        opts.set_max_bytes_for_level_base(256 << 20);
        opts.set_max_bytes_for_level_multiplier(10.0);
        opts.set_target_file_size_base(64 << 20);
        opts.set_num_levels(7);
        // Static level targets, like this engine; RocksDB's default since
        // 8.4 is dynamic level bytes.
        opts.set_level_compaction_dynamic_level_bytes(false);
        opts.set_compression_type(DBCompressionType::None);
        opts.set_max_background_jobs(2);
        opts.set_max_open_files(1000);
        if args.no_compaction {
            opts.set_disable_auto_compactions(true);
        }
        if args.no_compaction || args.lift_stall_limits {
            opts.set_level_zero_slowdown_writes_trigger(i32::MAX);
            opts.set_level_zero_stop_writes_trigger(i32::MAX);
            // 0 turns each limit off.
            opts.set_soft_pending_compaction_bytes_limit(0);
            opts.set_hard_pending_compaction_bytes_limit(0);
        }
        match args.rocksdb_stats.as_str() {
            "on" => opts.enable_statistics(),
            "counters" => {
                opts.enable_statistics();
                opts.set_statistics_level(rocksdb::statistics::StatsLevel::ExceptHistogramOrTimers);
            }
            "off" => {}
            other => panic!("--rocksdb-stats must be on, counters or off, not {other}"),
        }
        let mut bbo = BlockBasedOptions::default();
        bbo.set_block_size(4096);
        bbo.set_block_cache(&Cache::new_lru_cache(args.cache_mib << 20));
        bbo.set_bloom_filter(10.0, false);
        tune(&mut opts, &mut bbo, args);
        opts.set_block_based_table_factory(&bbo);
        let db = DB::open(&opts, path).unwrap();
        let mut wo = WriteOptions::default();
        wo.set_sync(args.sync);
        Box::new(RocksStore { db, opts, wo })
    }
}

/// The `rocksdb_stats` field of a row: the statistics level for RocksDB,
/// null for this engine.
fn rocksdb_stats_field(args: &Args) -> Option<&str> {
    (args.engine == "rocksdb").then_some(args.rocksdb_stats.as_str())
}

fn open_store(engine: &str, path: &Path, args: &Args) -> Box<dyn Store> {
    match engine {
        "lsm" => open_lsm(path, args),
        #[cfg(feature = "rocksdb-bench")]
        "rocksdb" => rocks::open(path, args),
        #[cfg(not(feature = "rocksdb-bench"))]
        "rocksdb" => {
            eprintln!("rocksdb engine requires: cargo build --release --features rocksdb-bench");
            std::process::exit(2);
        }
        other => {
            eprintln!("unknown engine {other}");
            std::process::exit(2);
        }
    }
}

// ---------------------------------------------------------------------------
// CPU time of a load, split between the client threads and the engine's
// background threads (Linux only)
// ---------------------------------------------------------------------------

/// The thread name and the CPU time (user + system, in clock ticks) from
/// the text of a `/proc/<pid>/stat` or `/proc/<pid>/task/<tid>/stat` file.
/// The name sits in parentheses and may itself hold spaces or parentheses,
/// so the fields are counted from the last `)`.
fn stat_cpu_ticks(text: &str) -> Option<(String, u64)> {
    let open = text.find('(')?;
    let close = text.rfind(')')?;
    let name = text.get(open + 1..close)?.to_string();
    // After the name: state is field 3, utime field 14, stime field 15.
    let f: Vec<&str> = text[close + 1..].split_whitespace().collect();
    let utime: u64 = f.get(11)?.parse().ok()?;
    let stime: u64 = f.get(12)?.parse().ok()?;
    Some((name, utime + stime))
}

/// One reading of this process's CPU time: the whole process (threads that
/// have exited included) and each thread `/proc/self/task` lists now.
#[derive(Debug, Clone, PartialEq)]
struct CpuSnapshot {
    /// Seconds per clock tick.
    tick: f64,
    process: u64,
    main_tid: u64,
    /// (thread id, name, ticks)
    threads: Vec<(u64, String, u64)>,
}

/// The thread ids `/proc/self/task` lists, in order.
fn list_tids() -> Option<Vec<u64>> {
    let mut tids = Vec::new();
    for e in std::fs::read_dir("/proc/self/task").ok()? {
        tids.push(e.ok()?.file_name().to_str()?.parse().ok()?);
    }
    tids.sort_unstable();
    Some(tids)
}

/// Every thread id seen by `list`, called until two listings in a row
/// agree (five times at most).
///
/// One listing is not enough: taken while threads started before it exit,
/// it can leave out a thread that is alive throughout (measured on Linux
/// 7.0; `docs/flakes.md`, 2026-12-24). A second reading comes right after
/// a load's clients exit, so it is taken at just such a time, and a
/// background thread left out of it would be counted as client time. An id
/// that has gone by the time its `stat` is read is dropped there.
fn settled_tids(mut list: impl FnMut() -> Option<Vec<u64>>) -> Option<Vec<u64>> {
    let mut last = list()?;
    let mut all: std::collections::BTreeSet<u64> = last.iter().copied().collect();
    for _ in 0..4 {
        let next = list()?;
        all.extend(next.iter().copied());
        if next == last {
            break;
        }
        last = next;
    }
    Some(all.into_iter().collect())
}

fn cpu_snapshot() -> Option<CpuSnapshot> {
    cpu_snapshot_from(list_tids)
}

/// `cpu_snapshot` with the thread listing passed in, so a test can hand it
/// a listing that leaves a thread out.
fn cpu_snapshot_from(list: impl FnMut() -> Option<Vec<u64>>) -> Option<CpuSnapshot> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    if hz <= 0 {
        return None;
    }
    let (_, process) = stat_cpu_ticks(&std::fs::read_to_string("/proc/self/stat").ok()?)?;
    let mut threads = Vec::new();
    for tid in settled_tids(list)? {
        // A thread can exit between the listing and the read.
        let Ok(text) = std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")) else {
            continue;
        };
        let (name, ticks) = stat_cpu_ticks(&text)?;
        threads.push((tid, name, ticks));
    }
    threads.sort();
    Some(CpuSnapshot {
        tick: 1.0 / hz as f64,
        process,
        main_tid: std::process::id() as u64,
        threads,
    })
}

/// The calling thread's id as `/proc/self/task` lists it (Linux only).
fn current_tid() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        Some(unsafe { libc::gettid() } as u64)
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// The CPU time between two readings taken around a load whose client
/// threads, `clients` by thread id, have been joined by the second one.
///
/// - `process_secs`: every thread, the exited ones included.
/// - `background_secs`: the threads listed at the second reading other
///   than the main thread and the clients, each counted from the first
///   reading (from 0 if it started in between). These are the engine's
///   flush and compaction threads; `background_by_thread` names them.
/// - `client_secs`: the rest: the client threads, which is the time spent
///   building values and inside `put`.
///
/// A joined thread can still be listed: `join` returns once the exiting
/// thread's id word is cleared, and the kernel clears it before it takes
/// the task off `/proc/self/task`. So the clients are left out by id, not
/// by being absent; a client's time is in the process total either way.
///
/// `client_threads` is how many client ids the split was given, so a row
/// shows that its load's clients were named.
///
/// A tick is 10 ms on Linux, so each figure is good to a few ticks.
fn cpu_between(a: &CpuSnapshot, b: &CpuSnapshot, clients: &[u64]) -> Value {
    let secs = |ticks: u64| ticks as f64 * b.tick;
    let before = |tid: u64| a.threads.iter().find(|t| t.0 == tid).map_or(0, |t| t.2);
    let mut by_name = std::collections::BTreeMap::<String, u64>::new();
    let (mut background, mut main) = (0u64, 0u64);
    for (tid, name, ticks) in &b.threads {
        let d = ticks.saturating_sub(before(*tid));
        if *tid == b.main_tid {
            main = d;
        } else if !clients.contains(tid) {
            background += d;
            *by_name.entry(name.clone()).or_default() += d;
        }
    }
    let process = b.process.saturating_sub(a.process);
    json!({
        "process_secs": secs(process),
        "background_secs": secs(background),
        "main_secs": secs(main),
        "client_secs": secs(process.saturating_sub(background + main)),
        "client_threads": clients.len(),
        "background_by_thread": by_name.into_iter().map(|(k, v)| (k, json!(secs(v)))).collect::<serde_json::Map<_, _>>(),
    })
}

// ---------------------------------------------------------------------------
// What the operating system counted for this process (Linux only)
// ---------------------------------------------------------------------------

/// This process's cgroup from the text of `/proc/self/cgroup`: the path on
/// the cgroup v2 line, `0::<path>`. None where there is no such line (a
/// host with version 1 hierarchies only).
fn cgroup_v2_path(text: &str) -> Option<&str> {
    text.lines().find_map(|l| l.strip_prefix("0::"))
}

/// Where a cgroup's file is, the cgroup named as `/proc/self/cgroup` names
/// it.
fn cgroup_file(path: &str, name: &str) -> PathBuf {
    Path::new("/sys/fs/cgroup")
        .join(path.trim_start_matches('/'))
        .join(name)
}

/// The text of a cgroup limit file (`memory.max`, `memory.swap.max`): a
/// number of bytes, or the string `max` for no limit. Null for anything
/// else.
fn cgroup_limit(text: &str) -> Value {
    match text.trim() {
        "max" => json!("max"),
        t => t.parse::<u64>().map_or(Value::Null, |n| json!(n)),
    }
}

/// The `cgroup` object of the `os` block: the process's own cgroup and that
/// cgroup's own two limits (a limit set on an ancestor is not looked for).
/// Each is null where it cannot be read: off Linux, and the limits in the
/// root cgroup, which has no such files.
fn cgroup_block() -> Value {
    let text = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let path = cgroup_v2_path(&text);
    let limit = |name: &str| {
        path.and_then(|p| std::fs::read_to_string(cgroup_file(p, name)).ok())
            .map_or(Value::Null, |t| cgroup_limit(&t))
    };
    json!({
        "path": path,
        "memory_max": limit("memory.max"),
        "memory_swap_max": limit("memory.swap.max"),
    })
}

/// `read_bytes` and `write_bytes` from the text of `/proc/self/io`: the
/// bytes this process caused to be read from storage and to be written to
/// it, as Linux counts them (a write when its page is dirtied).
fn proc_io_bytes(text: &str) -> Option<(u64, u64)> {
    let field = |name: &str| -> Option<u64> {
        let v = text.lines().find_map(|l| l.strip_prefix(name))?;
        v.trim().parse().ok()
    };
    Some((field("read_bytes: ")?, field("write_bytes: ")?))
}

/// `ru_maxrss`, `ru_majflt` and `ru_minflt` of this process from
/// getrusage. `ru_maxrss` is in KiB on Linux.
fn rusage_self() -> Option<(u64, u64, u64)> {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    (rc == 0).then_some((
        ru.ru_maxrss as u64,
        ru.ru_majflt as u64,
        ru.ru_minflt as u64,
    ))
}

/// One reading of the process's counters. A row's `os` block takes the
/// difference of two of them around its measured phase.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct OsReading {
    /// `/proc/self/io`: (read_bytes, write_bytes).
    io: Option<(u64, u64)>,
    /// getrusage: (ru_maxrss in KiB, ru_majflt, ru_minflt).
    ru: Option<(u64, u64, u64)>,
}

/// A reading now. Off Linux it holds nothing.
fn os_reading() -> OsReading {
    if !cfg!(target_os = "linux") {
        return OsReading::default();
    }
    OsReading {
        io: std::fs::read_to_string("/proc/self/io")
            .ok()
            .and_then(|t| proc_io_bytes(&t)),
        ru: rusage_self(),
    }
}

/// The `os` block of a row whose measured phase lies between the two
/// readings of `window`.
///
/// - `window`: the phase (`run`: the measured window of a YCSB run, its
///   warmup left out; `load`: the load of a fill or of `--workload load`;
///   `scan`: the scans of `scan1m`), and over it the storage bytes read and
///   written and the major and minor page faults, each the difference of
///   the two readings. No sync() comes before either reading.
/// - `io_total`, `ru_majflt`, `ru_minflt`: the same counters from the start
///   of the process to the moment the row is built, so with what came
///   before the phase and with the settle and read-back after it.
/// - `ru_maxrss_kib`: the process's largest resident size up to then.
///
/// The counters are the process's, so a process that makes several rows
/// (`--runs`, or several workloads) carries the earlier ones in each total.
/// Off Linux `supported` is false and every figure is null.
fn os_block(phase: &str, window: (OsReading, OsReading)) -> Value {
    os_block_from(
        cfg!(target_os = "linux"),
        cgroup_block(),
        phase,
        window,
        os_reading(),
    )
}

/// `os_block` from readings passed in.
fn os_block_from(
    supported: bool,
    cgroup: Value,
    phase: &str,
    (a, b): (OsReading, OsReading),
    now: OsReading,
) -> Value {
    let diff = |x: Option<u64>, y: Option<u64>| Some(y?.saturating_sub(x?));
    json!({
        "platform": std::env::consts::OS,
        "supported": supported,
        "cgroup": cgroup,
        "window": {
            "phase": phase,
            "read_bytes": diff(a.io.map(|i| i.0), b.io.map(|i| i.0)),
            "write_bytes": diff(a.io.map(|i| i.1), b.io.map(|i| i.1)),
            "ru_majflt": diff(a.ru.map(|r| r.1), b.ru.map(|r| r.1)),
            "ru_minflt": diff(a.ru.map(|r| r.2), b.ru.map(|r| r.2)),
        },
        "io_total": {
            "read_bytes": now.io.map(|i| i.0),
            "write_bytes": now.io.map(|i| i.1),
        },
        "ru_maxrss_kib": now.ru.map(|r| r.0),
        "ru_majflt": now.ru.map(|r| r.1),
        "ru_minflt": now.ru.map(|r| r.2),
    })
}

// ---------------------------------------------------------------------------
// Key generation and distributions
// ---------------------------------------------------------------------------

fn fnv64(mut x: u64) -> u64 {
    // FNV-1a over the 8 little-endian bytes of x.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for _ in 0..8 {
        h ^= x & 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
        x >>= 8;
    }
    h
}

fn make_key(id: u64) -> [u8; 20] {
    let mut k = *b"user0000000000000000";
    let h = fnv64(id);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for i in 0..16 {
        k[4 + i] = HEX[((h >> (60 - 4 * i)) & 0xf) as usize];
    }
    k
}

/// `user` + the id as 16 hex digits: keys sort in id order (fillseq).
fn make_seq_key(id: u64) -> [u8; 20] {
    let mut k = *b"user0000000000000000";
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for i in 0..16 {
        k[4 + i] = HEX[((id >> (60 - 4 * i)) & 0xf) as usize];
    }
    k
}

/// RocksDB built into this binary (Cargo.lock; a unit test keeps it in step).
#[allow(dead_code)]
const ROCKSDB_VERSION: &str = "8.10.0 (librocksdb-sys 0.16.0+8.10.0, rocksdb crate 0.22.0)";

/// Bytes this process has written to disk since `before` (a reading of
/// `process_disk_written`). It calls sync() first, as the fill path does
/// before it reads the device counter; the process counter does not need
/// it: Linux charges a write when its page is dirtied, and a test without
/// the sync() still passed on a Linux runner (run 48537671149, Dec 10).
fn process_written_since(before: Option<u64>) -> Option<u64> {
    unsafe { libc::sync() };
    process_disk_written()
        .zip(before)
        .map(|(a, b)| a.saturating_sub(b))
}

/// Bytes this process has written to storage devices, as the OS counts them
/// (macOS `proc_pid_rusage` ri_diskio_byteswritten, Linux /proc/self/io
/// write_bytes). On macOS it usually includes bytes soon after the process
/// writes them, before write-back (64 MiB written with no fsync showed all
/// 64 MiB at once on the M4 laptop, Dec 6), but it can lag: in the fill test
/// it read 0.80 times the engine's own count on GitHub's macOS runner and
/// 0.86 times in 2 of 20 runs on the M4 (Dec 7). The device counter needs the
/// sync() before it is read.
fn process_disk_written() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        let mut info: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
        let rc = unsafe {
            libc::proc_pid_rusage(
                std::process::id() as libc::c_int,
                libc::RUSAGE_INFO_V4,
                &mut info as *mut libc::rusage_info_v4 as *mut libc::rusage_info_t,
            )
        };
        (rc == 0).then_some(info.ri_diskio_byteswritten)
    }
    #[cfg(target_os = "linux")]
    {
        let s = std::fs::read_to_string("/proc/self/io").ok()?;
        s.lines()
            .find_map(|l| l.strip_prefix("write_bytes: "))
            .and_then(|v| v.trim().parse().ok())
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        None
    }
}

/// Bytes written to the machine's block devices by everything on it
/// (macOS IOBlockStorageDriver statistics, Linux /proc/diskstats).
fn device_disk_written() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        let out = std::process::Command::new("ioreg")
            .args(["-c", "IOBlockStorageDriver", "-r", "-w", "0"])
            .output()
            .ok()?;
        let text = String::from_utf8_lossy(&out.stdout);
        let mut total = None;
        for part in text.split("\"Bytes (Write)\"=").skip(1) {
            let digits: String = part.chars().take_while(|c| c.is_ascii_digit()).collect();
            *total.get_or_insert(0u64) += digits.parse::<u64>().ok()?;
        }
        total
    }
    #[cfg(target_os = "linux")]
    {
        // Whole disks only, so partitions are not counted twice.
        let s = std::fs::read_to_string("/proc/diskstats").ok()?;
        let mut total = 0u64;
        for l in s.lines() {
            let f: Vec<&str> = l.split_whitespace().collect();
            if f.len() < 10 {
                continue;
            }
            let name = f[2];
            let whole = (name.starts_with("nvme") && !name.contains('p'))
                || ((name.starts_with("sd") || name.starts_with("vd"))
                    && !name.ends_with(|c: char| c.is_ascii_digit()));
            if whole {
                total += f[9].parse::<u64>().ok()? * 512;
            }
        }
        Some(total)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        None
    }
}

/// YCSB's ZipfianGenerator (Gray et al. "Quickly generating billion-record
/// synthetic databases") over `items` elements, theta 0.99.
struct Zipfian {
    items: u64,
    theta: f64,
    alpha: f64,
    zetan: f64,
    eta: f64,
}

impl Zipfian {
    fn new(items: u64, theta: f64) -> Zipfian {
        let zeta = |n: u64| -> f64 { (1..=n).map(|i| 1.0 / (i as f64).powf(theta)).sum() };
        let zetan = zeta(items);
        let zeta2 = zeta(2);
        let alpha = 1.0 / (1.0 - theta);
        let eta = (1.0 - (2.0 / items as f64).powf(1.0 - theta)) / (1.0 - zeta2 / zetan);
        Zipfian {
            items,
            theta,
            alpha,
            zetan,
            eta,
        }
    }

    /// Returns a rank in `0..items`, 0 being the most popular.
    fn next(&self, rng: &mut impl Rng) -> u64 {
        let u: f64 = rng.gen();
        let uz = u * self.zetan;
        if uz < 1.0 {
            return 0;
        }
        if uz < 1.0 + 0.5f64.powf(self.theta) {
            return 1;
        }
        let v = (self.items as f64 * (self.eta * u - self.eta + 1.0).powf(self.alpha)) as u64;
        v.min(self.items - 1)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Dist {
    /// Scrambled zipfian over the loaded records.
    Zipfian,
    /// Skewed toward the most recently inserted records.
    Latest,
}

#[derive(Clone, Copy, Debug)]
#[allow(dead_code)] // `name` and `rmw` are read through Debug output in the JSON record
struct Spec {
    name: &'static str,
    read: f64,
    update: f64,
    insert: f64,
    scan: f64,
    rmw: f64,
    dist: Dist,
}

fn spec(w: &str) -> Spec {
    let z = Dist::Zipfian;
    match w {
        "a" => Spec {
            name: "A",
            read: 0.5,
            update: 0.5,
            insert: 0.0,
            scan: 0.0,
            rmw: 0.0,
            dist: z,
        },
        "b" => Spec {
            name: "B",
            read: 0.95,
            update: 0.05,
            insert: 0.0,
            scan: 0.0,
            rmw: 0.0,
            dist: z,
        },
        "c" => Spec {
            name: "C",
            read: 1.0,
            update: 0.0,
            insert: 0.0,
            scan: 0.0,
            rmw: 0.0,
            dist: z,
        },
        "d" => Spec {
            name: "D",
            read: 0.95,
            update: 0.0,
            insert: 0.05,
            scan: 0.0,
            rmw: 0.0,
            dist: Dist::Latest,
        },
        "e" => Spec {
            name: "E",
            read: 0.0,
            update: 0.0,
            insert: 0.05,
            scan: 0.95,
            rmw: 0.0,
            dist: z,
        },
        "f" => Spec {
            name: "F",
            read: 0.5,
            update: 0.0,
            insert: 0.0,
            scan: 0.0,
            rmw: 0.5,
            dist: z,
        },
        other => panic!("unknown workload {other}"),
    }
}

// ---------------------------------------------------------------------------
// Measurement
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Op {
    Read,
    Update,
    Insert,
    Scan,
    Rmw,
}

const OPS: [Op; 5] = [Op::Read, Op::Update, Op::Insert, Op::Scan, Op::Rmw];

fn op_name(o: Op) -> &'static str {
    match o {
        Op::Read => "read",
        Op::Update => "update",
        Op::Insert => "insert",
        Op::Scan => "scan",
        Op::Rmw => "rmw",
    }
}

/// Whether an operation writes a record.
fn op_writes(o: Op) -> bool {
    matches!(o, Op::Update | Op::Insert | Op::Rmw)
}

struct Hists {
    all: Histogram<u64>,
    per_op: Vec<Histogram<u64>>, // indexed like OPS
    /// Summed over the client threads, from /proc/thread-self/schedstat
    /// (Linux): nanoseconds on a CPU, and waiting on a run queue for one.
    /// None where schedstat cannot be read.
    sched: Option<(u64, u64)>,
}

/// This thread's (on-CPU, run-queue wait) nanoseconds so far, from
/// /proc/thread-self/schedstat; None off Linux or without schedstats.
fn thread_sched() -> Option<(u64, u64)> {
    let s = std::fs::read_to_string("/proc/thread-self/schedstat").ok()?;
    let mut f = s.split_whitespace().map(|x| x.parse::<u64>().ok());
    Some((f.next()??, f.next()??))
}

impl Hists {
    fn new() -> Hists {
        let h = || Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
        Hists {
            all: h(),
            per_op: OPS.iter().map(|_| h()).collect(),
            sched: None,
        }
    }
    fn record(&mut self, op: Op, nanos: u64) {
        let n = nanos.max(1);
        self.all.record(n).unwrap();
        self.per_op[OPS.iter().position(|o| *o == op).unwrap()]
            .record(n)
            .unwrap();
    }
    fn merge(&mut self, o: &Hists) {
        self.all.add(&o.all).unwrap();
        for (a, b) in self.per_op.iter_mut().zip(&o.per_op) {
            a.add(b).unwrap();
        }
        if let Some((cpu, wait)) = o.sched {
            let (c, w) = self.sched.unwrap_or((0, 0));
            self.sched = Some((c + cpu, w + wait));
        }
    }
}

fn pct(h: &Histogram<u64>, p: f64) -> f64 {
    h.value_at_quantile(p) as f64 / 1000.0 // microseconds
}

/// The `per_op` object of a row: one histogram per kind of operation the
/// run did.
fn per_op_json(h: &Hists) -> serde_json::Map<String, Value> {
    let mut per_op = serde_json::Map::new();
    for (i, o) in OPS.iter().enumerate() {
        if !h.per_op[i].is_empty() {
            per_op.insert(op_name(*o).into(), hist_json(&h.per_op[i]));
        }
    }
    per_op
}

fn hist_json(h: &Histogram<u64>) -> Value {
    json!({
        "count": h.len(),
        "p50_us": pct(h, 0.5),
        "p90_us": pct(h, 0.9),
        "p99_us": pct(h, 0.99),
        "p999_us": pct(h, 0.999),
        "max_us": h.max() as f64 / 1000.0,
        "mean_us": h.mean() / 1000.0,
    })
}

/// Files and bytes in a store's directory by extension ("sst", "log",
/// "" for none), subdirectories included, so bytes outside the tree's
/// levels can be told apart: table files, write-ahead logs, the rest.
fn dir_files(p: &Path) -> Value {
    fn walk(p: &Path, m: &mut std::collections::BTreeMap<String, (u64, u64)>) {
        if let Ok(rd) = std::fs::read_dir(p) {
            for e in rd.flatten() {
                let Ok(md) = e.metadata() else { continue };
                if md.is_dir() {
                    walk(&e.path(), m);
                } else {
                    let ext = e
                        .path()
                        .extension()
                        .map(|x| x.to_string_lossy().into_owned());
                    let c = m.entry(ext.unwrap_or_default()).or_default();
                    c.0 += 1;
                    c.1 += md.len();
                }
            }
        }
    }
    let mut m = std::collections::BTreeMap::new();
    walk(p, &mut m);
    Value::Object(
        m.into_iter()
            .map(|(k, (files, bytes))| (k, json!({"files": files, "bytes": bytes})))
            .collect(),
    )
}

fn dir_bytes(p: &Path) -> u64 {
    let mut total = 0;
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            if let Ok(m) = e.metadata() {
                total += if m.is_dir() {
                    dir_bytes(&e.path())
                } else {
                    m.len()
                };
            }
        }
    }
    total
}

fn random_value(rng: &mut impl RngCore, buf: &mut [u8]) {
    rng.fill_bytes(buf);
}

/// A loaded value: random bytes, then (when it is 12 bytes or more) the
/// record id in bytes 0..8 and a CRC-32 of bytes 12.. in bytes 8..12, so a
/// read can tell a value that is wrong from one that is only the right size.
fn load_value(rng: &mut impl RngCore, id: u64, buf: &mut [u8]) {
    rng.fill_bytes(buf);
    if buf.len() >= 12 {
        buf[..8].copy_from_slice(&id.to_le_bytes());
        let crc = crc32fast::hash(&buf[12..]);
        buf[8..12].copy_from_slice(&crc.to_le_bytes());
    }
}

/// Whether `v` is the value `load_value` wrote for `id`.
fn value_matches(id: u64, v: &[u8]) -> bool {
    v.len() >= 12
        && v[..8] == id.to_le_bytes()
        && v[8..12] == crc32fast::hash(&v[12..]).to_le_bytes()
}

/// The order a load writes its records in.
#[derive(Clone, Copy)]
enum LoadPlan<'a> {
    /// Hashed keys, each thread its own range of ids: random key order.
    Random,
    /// Sequential keys, ids from one shared counter (`fillseq`).
    Seq,
    /// Hashed keys in ascending key order: places in this list
    /// (`sorted_ids`) from one shared counter (`--load-order sorted`).
    Sorted(&'a [(u64, u64)]),
}

/// Every record id beside its key's hash, in ascending order of the hash,
/// which is the order of the keys: `make_key` writes the hash as 16
/// lower-case hex digits, most significant first. Two ids with one hash
/// would be one key, in this order or any other.
fn sorted_ids(records: u64) -> Vec<(u64, u64)> {
    let mut v: Vec<(u64, u64)> = (0..records).map(|id| (fnv64(id), id)).collect();
    v.sort_unstable();
    v
}

/// Load phase: `records` inserts split evenly across threads, hashed keys.
/// With `seq`, threads instead take ids from one shared counter and write
/// sequential keys, so the keys reach the engine in ascending order (out of
/// order only among the writes in flight at once).
///
/// Also returns the client threads' ids (Linux only, else empty), which
/// `cpu_between` needs.
fn load(store: &dyn Store, args: &Args, seq: bool) -> (Duration, Hists, Vec<u64>) {
    let plan = if seq { LoadPlan::Seq } else { LoadPlan::Random };
    load_in(store, args, plan)
}

/// `load` in any of its orders. A sorted load is `fillseq`'s loop over the
/// sorted list: the shared counter gives a place, and the record written is
/// the one whose hashed key has that place.
fn load_in(store: &dyn Store, args: &Args, plan: LoadPlan) -> (Duration, Hists, Vec<u64>) {
    let t0 = Instant::now();
    let per = args.records / args.threads as u64;
    let next = AtomicU64::new(0);
    let next = &next;
    let done: Vec<(Hists, Option<u64>)> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..args.threads)
            .map(|t| {
                s.spawn(move || {
                    let tid = current_tid();
                    let mut rng = StdRng::seed_from_u64(args.seed * 7919 + t as u64);
                    let mut h = Hists::new();
                    let mut val = vec![0u8; args.value_size];
                    if let LoadPlan::Seq = plan {
                        loop {
                            let id = next.fetch_add(1, Ordering::Relaxed);
                            if id >= args.records {
                                break;
                            }
                            load_value(&mut rng, id, &mut val);
                            let k = make_seq_key(id);
                            let t = Instant::now();
                            store.put(&k, &val);
                            h.record(Op::Insert, t.elapsed().as_nanos() as u64);
                        }
                        return (h, tid);
                    }
                    if let LoadPlan::Sorted(list) = plan {
                        loop {
                            let place = next.fetch_add(1, Ordering::Relaxed);
                            let Some(&(_, id)) = list.get(place as usize) else {
                                break;
                            };
                            load_value(&mut rng, id, &mut val);
                            let k = make_key(id);
                            let t = Instant::now();
                            store.put(&k, &val);
                            h.record(Op::Insert, t.elapsed().as_nanos() as u64);
                        }
                        return (h, tid);
                    }
                    let start = t as u64 * per;
                    let end = if t + 1 == args.threads {
                        args.records
                    } else {
                        start + per
                    };
                    for id in start..end {
                        load_value(&mut rng, id, &mut val);
                        let k = make_key(id);
                        let t = Instant::now();
                        store.put(&k, &val);
                        h.record(Op::Insert, t.elapsed().as_nanos() as u64);
                    }
                    (h, tid)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let mut all = Hists::new();
    for (h, _) in &done {
        all.merge(h);
    }
    let clients = done.iter().filter_map(|d| d.1).collect();
    (t0.elapsed(), all, clients)
}

/// The load phase of `load`, `a` to `f` and `scan1m`, in the order
/// `--load-order` asks for. Also returns the seconds a sorted load took to
/// build its list (None for the default order): the list is built before
/// the load is timed and freed when the load ends, before the settle and
/// the run phase. The last value is the process's counters before and
/// after the load itself, the list's building left out.
fn load_phase(
    store: &dyn Store,
    args: &Args,
) -> (Duration, Hists, Option<f64>, (OsReading, OsReading)) {
    let prep_t = Instant::now();
    let sorted = (args.load_order == "sorted").then(|| sorted_ids(args.records));
    let order_prep_secs = sorted.as_ref().map(|_| prep_t.elapsed().as_secs_f64());
    let plan = sorted.as_deref().map_or(LoadPlan::Random, LoadPlan::Sorted);
    let os0 = os_reading();
    let (load_d, load_h, _) = load_in(store, args, plan);
    (load_d, load_h, order_prep_secs, (os0, os_reading()))
}

/// What ends the run phase.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RunBound {
    /// `--ops`: this many operations, split across the threads.
    Ops(u64),
    /// `--run-secs` after `--warmup-secs`.
    Timed { warmup: Duration, measure: Duration },
}

impl RunBound {
    fn of(args: &Args) -> RunBound {
        match args.run_secs {
            Some(secs) => RunBound::Timed {
                warmup: Duration::from_secs(args.warmup_secs),
                measure: Duration::from_secs(secs),
            },
            None => RunBound::Ops(args.ops),
        }
    }
}

/// What a run phase did.
struct RunOut {
    /// The measured window. Bounded by operations: from before the client
    /// threads start until the last is joined, as it always was. Timed:
    /// from the end of the warmup until the last thread is joined, so it is
    /// never shorter than `--run-secs` and runs over by the operations in
    /// flight when the time is up.
    elapsed: Duration,
    /// The measured window's operations, and no warmup operation.
    hists: Hists,
    /// Records inserted, the warmup's included: they are live data.
    inserted: u64,
    /// Operations in the measured window; each is in `hists`.
    ops: u64,
    /// Operations of the warmup: counted here and in no histogram.
    warmup_ops: u64,
    /// The warmup operations that wrote a record (update, insert,
    /// read-modify-write): the logical bytes written count them, since
    /// every count of bytes written to disk does.
    warmup_writes: u64,
    /// The process's counters when the measured window opened (before the
    /// client threads start, or at the end of the warmup) and when the
    /// last thread was joined.
    os_window: (OsReading, OsReading),
}

/// Run phase of one YCSB workload, bounded as the arguments say.
fn run(store: &dyn Store, args: &Args, sp: Spec) -> RunOut {
    run_bounded(store, args, sp, RunBound::of(args))
}

/// Run phase of one YCSB workload.
///
/// A timed run has one deadline for every thread. Each thread reads the
/// clock once per operation, as a run bounded by operations does (the
/// operation's own end is the next one's time), and an operation belongs to
/// the phase it starts in: one that starts in the warmup and ends in the
/// window is a warmup operation, and one that starts in the window is
/// measured whenever it ends.
fn run_bounded(store: &dyn Store, args: &Args, sp: Spec, bound: RunBound) -> RunOut {
    run_with(store, args, sp, bound, &os_reading)
}

/// `run_bounded` with the reading of the process's counters passed in, so
/// a test can see when each is taken.
fn run_with(
    store: &dyn Store,
    args: &Args,
    sp: Spec,
    bound: RunBound,
    reading: &dyn Fn() -> OsReading,
) -> RunOut {
    let insert_counter = Arc::new(AtomicU64::new(args.records));
    let zipf = Arc::new(Zipfian::new(args.records, 0.99));
    let os_at_start = reading();
    let t0 = Instant::now();
    let (ops, warm_end, end) = match bound {
        RunBound::Ops(n) => (n, t0, t0),
        RunBound::Timed { warmup, measure } => (0, t0 + warmup, t0 + warmup + measure),
    };
    let timed = matches!(bound, RunBound::Timed { .. });
    let per = ops / args.threads as u64;
    let (done, os_after_warmup): (Vec<(Hists, u64, u64)>, _) = std::thread::scope(|s| {
        let handles: Vec<_> = (0..args.threads)
            .map(|t| {
                let zipf = zipf.clone();
                let counter = insert_counter.clone();
                s.spawn(move || {
                    let mut rng = StdRng::seed_from_u64(args.seed * 104_729 + 1000 + t as u64);
                    let mut h = Hists::new();
                    let mut val = vec![0u8; args.value_size];
                    // One operation: which it was, when it started and
                    // when it returned.
                    let mut one_op = || {
                        let r: f64 = rng.gen();
                        let op = if r < sp.read {
                            Op::Read
                        } else if r < sp.read + sp.update {
                            Op::Update
                        } else if r < sp.read + sp.update + sp.insert {
                            Op::Insert
                        } else if r < sp.read + sp.update + sp.insert + sp.scan {
                            Op::Scan
                        } else {
                            Op::Rmw
                        };
                        let id = match (op, sp.dist) {
                            (Op::Insert, _) => counter.fetch_add(1, Ordering::Relaxed),
                            (_, Dist::Zipfian) => fnv64(zipf.next(&mut rng)) % args.records,
                            (_, Dist::Latest) => {
                                let newest = counter.load(Ordering::Relaxed) - 1;
                                newest.saturating_sub(zipf.next(&mut rng))
                            }
                        };
                        let k = make_key(id);
                        let t = Instant::now();
                        match op {
                            Op::Read => {
                                store.get(&k);
                            }
                            Op::Update | Op::Insert => {
                                random_value(&mut rng, &mut val);
                                store.put(&k, &val);
                            }
                            Op::Scan => {
                                let len = rng.gen_range(1..=100);
                                store.scan(&k, len);
                            }
                            Op::Rmw => {
                                store.get(&k);
                                random_value(&mut rng, &mut val);
                                store.put(&k, &val);
                            }
                        }
                        (op, t, Instant::now())
                    };
                    let (mut warmup_ops, mut warmup_writes) = (0u64, 0u64);
                    let mut sched0 = None;
                    if timed {
                        let mut now = Instant::now();
                        let mut measuring = false;
                        while now < end {
                            if !measuring && now >= warm_end {
                                measuring = true;
                                sched0 = thread_sched();
                            }
                            let (op, t, returned) = one_op();
                            if measuring {
                                h.record(op, (returned - t).as_nanos() as u64);
                            } else {
                                warmup_ops += 1;
                                warmup_writes += u64::from(op_writes(op));
                            }
                            now = returned;
                        }
                    } else {
                        sched0 = thread_sched();
                        let n = if t + 1 == args.threads {
                            ops - per * (args.threads as u64 - 1)
                        } else {
                            per
                        };
                        for _ in 0..n {
                            let (op, t, returned) = one_op();
                            h.record(op, (returned - t).as_nanos() as u64);
                        }
                    }
                    if let (Some((c0, w0)), Some((c1, w1))) = (sched0, thread_sched()) {
                        h.sched = Some((c1 - c0, w1 - w0));
                    }
                    (h, warmup_ops, warmup_writes)
                })
            })
            .collect();
        let mut os_after_warmup = None;
        if timed && warm_end > t0 {
            // The measured window starts here: a profiler can key its
            // window on this line, as on the start line.
            std::thread::sleep(warm_end.saturating_duration_since(Instant::now()));
            os_after_warmup = Some(reading());
            // The cache counts are of the measured window, as the
            // histograms are.
            store.reset_cache_stats();
            eprintln!(
                "[{} {}] run: warmup done, measuring",
                args.engine,
                sp.name.to_lowercase()
            );
        }
        let done = handles.into_iter().map(|h| h.join().unwrap()).collect();
        (done, os_after_warmup)
    });
    let elapsed = if timed {
        warm_end.elapsed()
    } else {
        t0.elapsed()
    };
    let os_window = (os_after_warmup.unwrap_or(os_at_start), reading());
    let mut all = Hists::new();
    for (h, _, _) in &done {
        all.merge(h);
    }
    RunOut {
        elapsed,
        ops: all.all.len(),
        hists: all,
        inserted: insert_counter.load(Ordering::Relaxed) - args.records,
        warmup_ops: done.iter().map(|d| d.1).sum(),
        warmup_writes: done.iter().map(|d| d.2).sum(),
        os_window,
    }
}

/// How the run phase's start line names its bound.
fn bound_text(args: &Args) -> String {
    match RunBound::of(args) {
        RunBound::Ops(n) => format!("{n} ops"),
        RunBound::Timed { warmup, measure } => format!(
            "{} s after a {} s warmup",
            measure.as_secs(),
            warmup.as_secs()
        ),
    }
}

fn ops_per_sec(n: u64, d: Duration) -> f64 {
    n as f64 / d.as_secs_f64()
}

fn append_json(path: &Option<PathBuf>, v: &Value) {
    if let Some(p) = path {
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .unwrap();
        writeln!(f, "{}", serde_json::to_string(v).unwrap()).unwrap();
    }
}

fn machine() -> Value {
    let out = |args: &[&str]| {
        std::process::Command::new(args[0])
            .args(&args[1..])
            .output()
            .ok()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default()
    };
    if cfg!(target_os = "linux") {
        let read = |p: &str| std::fs::read_to_string(p).unwrap_or_default();
        return json!({
            "cpu": cpuinfo_model(&read("/proc/cpuinfo")),
            "ncpu": std::thread::available_parallelism().map_or(String::new(), |n| n.to_string()),
            "mem_bytes": meminfo_total_bytes(&read("/proc/meminfo"))
                .map_or(String::new(), |b| b.to_string()),
            "os": out(&["uname", "-sr"]),
            "rustc": out(&["rustc", "--version"]),
            "loadavg": proc_loadavg(&read("/proc/loadavg")),
        });
    }
    json!({
        "cpu": out(&["sysctl", "-n", "machdep.cpu.brand_string"]),
        "ncpu": out(&["sysctl", "-n", "hw.ncpu"]),
        "mem_bytes": out(&["sysctl", "-n", "hw.memsize"]),
        "os": out(&["sw_vers", "-productVersion"]),
        "rustc": out(&["rustc", "--version"]),
        // 1/5/15-minute load averages at the start of the run: other work on
        // the machine shows up here and in the run-to-run spread.
        "loadavg": out(&["sysctl", "-n", "vm.loadavg"]),
    })
}

/// The first `model name` of /proc/cpuinfo; empty where there is none (some
/// ARM kernels).
fn cpuinfo_model(text: &str) -> String {
    text.lines()
        .filter_map(|l| l.strip_prefix("model name"))
        .find_map(|rest| rest.trim_start().strip_prefix(':'))
        .map_or(String::new(), |v| v.trim().to_string())
}

/// `MemTotal` of /proc/meminfo, in bytes.
fn meminfo_total_bytes(text: &str) -> Option<u64> {
    let kb = text.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    let kb: u64 = kb.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kb.checked_mul(1024)
}

/// The 1/5/15-minute load averages of /proc/loadavg, in the shape
/// `sysctl -n vm.loadavg` prints them (`{ 1.00 2.00 3.00 }`), so the
/// scripts read both.
fn proc_loadavg(text: &str) -> String {
    let f: Vec<&str> = text.split_whitespace().take(3).collect();
    if f.len() == 3 && f.iter().all(|x| x.parse::<f64>().is_ok()) {
        format!("{{ {} {} {} }}", f[0], f[1], f[2])
    } else {
        String::new()
    }
}

/// Every record must read back: a full scan counts them, and a sample of
/// point reads checks each value's id and checksum (`load_value`). Returns
/// the rows counted and the point reads made.
fn read_back(
    store: &dyn Store,
    records: u64,
    value_size: usize,
    seq: bool,
) -> Result<(u64, u64), String> {
    let rows = store.scan(b"", records as usize + 1) as u64;
    if rows != records {
        return Err(format!("scan found {rows} rows, not {records}"));
    }
    let samples = records.min(1000);
    for i in 0..samples {
        let id = i * records / samples;
        let k = if seq { make_seq_key(id) } else { make_key(id) };
        match store.get(&k) {
            Some(v) if v.len() == value_size && value_matches(id, &v) => {}
            Some(_) => return Err(format!("record {id} read back a wrong value")),
            None => return Err(format!("record {id} is missing")),
        }
    }
    Ok((rows, samples))
}

/// A failed read-back fails the run.
fn verified(wl: &str, r: Result<(u64, u64), String>) -> (u64, u64) {
    match r {
        Ok(v) => v,
        Err(e) => panic!("{wl}: {e}"),
    }
}

/// One `fillseq` or `fillrandom` run: load every record once into a fresh
/// database, flush and wait for compaction, measure, then read it all back.
fn one_fill(args: &Args, wl: &str, run_index: usize) {
    let seq = wl == "fillseq";
    assert!(args.value_size >= 12, "{wl} needs --value-size 12 or more");
    let path = args.dir.join(format!("{}-{}", args.engine, wl));
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).unwrap();
    let user_bytes = args.records * (20 + args.value_size) as u64;
    let proc0 = process_disk_written();
    let dev0 = device_disk_written();
    let store = open_store(&args.engine, &path, args);
    eprintln!(
        "[{} {}] run {}: {} records x {} B on {} threads",
        args.engine, wl, run_index, args.records, args.value_size, args.threads
    );
    let os0 = os_reading();
    let cpu0 = cpu_snapshot();
    let (load_d, load_h, clients) = load(store.as_ref(), args, seq);
    let cpu1 = cpu_snapshot();
    let os1 = os_reading();
    let written_at_load_end = store.bytes_written();
    let t = Instant::now();
    store.settle();
    let settle_d = t.elapsed();
    let written = store.bytes_written();
    let disk = dir_bytes(&path);
    // Write the page cache back, so the OS counters include every byte the
    // engine wrote and has not deleted since.
    unsafe { libc::sync() };
    let proc1 = process_disk_written();
    let dev1 = device_disk_written();

    let (rows, samples) = verified(
        wl,
        read_back(store.as_ref(), args.records, args.value_size, seq),
    );

    let delta = |a: Option<u64>, b: Option<u64>| Some(b?.saturating_sub(a?));
    let amp = |w: Option<u64>| w.map(|w| w as f64 / user_bytes as f64);
    let proc_written = delta(proc0, proc1);
    let dev_written = delta(dev0, dev1);
    let writes_per_sec = ops_per_sec(args.records, load_d);
    eprintln!(
        "[{} {}] {:.0} writes/s, write amp {} (OS: process {}, device {}), space amp {:.2}",
        args.engine,
        wl,
        writes_per_sec,
        amp(written).map_or("n/a".into(), |a| format!("{a:.2}")),
        amp(proc_written).map_or("n/a".into(), |a| format!("{a:.2}")),
        amp(dev_written).map_or("n/a".into(), |a| format!("{a:.2}")),
        disk as f64 / user_bytes as f64
    );
    let mut rec = json!({
        "engine": args.engine,
        "workload": wl,
        "run_index": run_index,
        "records": args.records,
        "threads": args.threads,
        "value_size": args.value_size,
        "key_size": 20,
        "seed": args.seed,
        "commit": std::env::var("BENCH_COMMIT").ok(),
        "machine": machine(),
        "rocksdb_stats": rocksdb_stats_field(args),
        "sync": args.sync,
        "settings": {
            "wal": if args.sync {
                "on, written with write(2) and fsynced once per write group"
            } else {
                "on, written with write(2) per write group, no fsync"
            },
            "compression": "none",
            "memtable_mib": args.memtable_mib,
            "cache_mib": args.cache_mib,
            "compaction_threads": (args.engine == "lsm").then_some(args.compaction_threads),
            "compaction_pick": (args.engine == "lsm").then_some(args.compaction_pick.as_str()),
            "align_outputs": (args.engine == "lsm").then_some(args.align_outputs),
            "score_less_in_flight": (args.engine == "lsm").then(|| lsm_options(args).score_less_in_flight),
            "rocksdb": (args.engine == "rocksdb").then_some(ROCKSDB_VERSION),
            "rocksdb_tuning": (args.engine == "rocksdb").then_some(args.rocksdb_tuning.as_str()),
            "compaction": if args.no_compaction { "off" } else { "on" },
            "stall_limits": if args.no_compaction || args.lift_stall_limits { "lifted" } else { "default" },
        },
        "user_bytes": user_bytes,
        "load": {
            "cpu": cpu0.zip(cpu1).map(|(a, b)| cpu_between(&a, &b, &clients)),
            "secs": load_d.as_secs_f64(),
            "writes_per_sec": writes_per_sec,
            "latency": hist_json(&load_h.all),
            "engine_bytes_written": written_at_load_end,
            "write_amplification": amp(written_at_load_end),
        },
        "settle_secs": settle_d.as_secs_f64(),
        "engine_bytes_written": written,
        "write_amplification": amp(written),
        "process_disk_bytes_written": proc_written,
        "process_write_amplification": amp(proc_written),
        "device_bytes_written": dev_written,
        "device_write_amplification": amp(dev_written),
        "disk_bytes": disk,
        "space_amplification": disk as f64 / user_bytes as f64,
        "verified": { "rows": rows, "point_reads": samples },
    });
    rec["engine_stats"] = store.extra();
    rec["os"] = os_block("load", (os0, os1));
    append_json(&args.json, &rec);
    drop(store);
    if !args.keep {
        let _ = std::fs::remove_dir_all(&path);
    }
}

/// The run phase's figures read again after a settle, with the engine's
/// statistics then (for this engine, its levels).
fn settled_figures(
    store: &dyn Store,
    path: &Path,
    proc0: Option<u64>,
    logical_live: u64,
    logical_written: u64,
    secs: f64,
) -> Value {
    let written = store.bytes_written();
    let disk = dir_bytes(path);
    let proc_written = process_written_since(proc0);
    json!({
        "settle_secs": secs,
        "disk_bytes": disk,
        "space_amplification": disk as f64 / logical_live as f64,
        "bytes_written_total": written,
        "write_amplification": written.map(|w| w as f64 / logical_written as f64),
        "process_bytes_written_total": proc_written,
        "process_write_amplification": proc_written.map(|w| w as f64 / logical_written as f64),
        "dir_files": dir_files(path),
        "engine_stats": store.extra(),
    })
}

/// Where a run's database is: `<dir>/<engine>-<workload>`.
fn db_path(args: &Args, wl: &str) -> PathBuf {
    args.dir.join(format!("{}-{}", args.engine, wl))
}

/// Why an `--existing` run of `engine` cannot start at `path`, if no loaded
/// database is there. The directory alone decides, before anything is
/// opened: a database of this engine has a `MANIFEST`, one of RocksDB a
/// `CURRENT` file. RocksDB is opened with `create_if_missing`, so without
/// the check a run on a missing or empty directory would measure an empty
/// database and say nothing. None for an engine name the bench does not
/// know, which is refused where the engine is opened.
fn existing_missing(engine: &str, path: &Path) -> Option<String> {
    let (marker, note) = match engine {
        "lsm" => ("MANIFEST", String::new()),
        "rocksdb" => ("CURRENT", " (no CURRENT file)".to_string()),
        _ => return None,
    };
    if path.join(marker).exists() {
        return None;
    }
    Some(format!(
        "--existing: no loaded database at {}{note}",
        path.display()
    ))
}

/// `existing_missing` for a run of `wl` as the arguments place it, if it
/// is an `--existing` run at all. A fill never is: it loads afresh.
fn existing_misuse(args: &Args, wl: &str) -> Option<String> {
    if !args.existing || wl.starts_with("fill") {
        return None;
    }
    existing_missing(&args.engine, &db_path(args, wl))
}

/// Why `--rocksdb-tuning` or `--lift-stall-limits` does not fit the run: only
/// a fill's row records them, and only RocksDB has the first.
fn tuning_misuse(args: &Args, workloads: &[&str]) -> Option<String> {
    let tuned = args.rocksdb_tuning != "off";
    if tuned && args.engine != "rocksdb" {
        return Some("--rocksdb-tuning is for --engine rocksdb".into());
    }
    let flag = match (tuned, args.lift_stall_limits) {
        (true, _) => "--rocksdb-tuning",
        (_, true) => "--lift-stall-limits",
        _ => return None,
    };
    let wl = workloads.iter().find(|w| !w.starts_with("fill"))?;
    Some(format!("{flag} is for fillseq and fillrandom, not {wl}"))
}

fn one_workload(args: &Args, wl: &str, run_index: usize) {
    if wl.starts_with("fill") {
        assert!(
            wl == "fillseq" || wl == "fillrandom",
            "unknown workload {wl}"
        );
        return one_fill(args, wl, run_index);
    }
    let path = db_path(args, wl);
    if args.existing {
        // `main` has asked already and exited with 2; this is for a caller
        // that did not.
        if let Some(why) = existing_missing(&args.engine, &path) {
            panic!("{why}");
        }
    } else {
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
    }
    let logical_record = (20 + args.value_size) as u64;
    let proc0 = process_disk_written();
    let store = open_store(&args.engine, &path, args);
    if args.existing {
        return run_existing(args, wl, run_index, &path, store, proc0, logical_record);
    }

    eprintln!(
        "[{} {}] run {} load {} records x {} B on {} threads",
        args.engine, wl, run_index, args.records, args.value_size, args.threads
    );
    let (load_d, load_h, order_prep_secs, load_os) = load_phase(store.as_ref(), args);
    // The row's measured phase: the load, unless a scan or a run follows.
    let mut os_window = ("load", load_os);
    let load_written = store.bytes_written();
    eprintln!(
        "[{} {}] load: {:.1}s, {:.0} ops/s, p99 {:.1} us, {} key order",
        args.engine,
        wl,
        load_d.as_secs_f64(),
        ops_per_sec(args.records, load_d),
        pct(&load_h.all, 0.99),
        args.load_order
    );

    let settle_t = Instant::now();
    if !args.no_settle {
        store.settle();
    }
    let l0_emptied = args.settle_l0_empty && store.empty_l0();
    let settle_d = settle_t.elapsed();
    eprintln!(
        "[{} {}] settle: {:.1}s, l0_empty {}",
        args.engine,
        wl,
        settle_d.as_secs_f64(),
        l0_emptied
    );
    // The tree's shape when the run phase starts (levels, file counts).
    let stats_after_settle = store.extra();
    let disk_after_load = dir_bytes(&path);

    let mut rec = json!({
        "engine": args.engine,
        "workload": wl,
        "run_index": run_index,
        "records": args.records,
        "ops": args.run_secs.is_none().then_some(args.ops),
        "run_secs": args.run_secs,
        "threads": args.threads,
        "value_size": args.value_size,
        "key_size": 20,
        "seed": args.seed,
        "commit": std::env::var("BENCH_COMMIT").ok(),
        "settled": !args.no_settle,
        "settle_l0_empty": l0_emptied,
        "sync": args.sync,
        "block_cache_shards": (args.engine == "lsm").then_some(args.block_cache_shards),
        "cache_stats": cfg!(feature = "cache-stats"),
        "compaction_threads": (args.engine == "lsm").then_some(args.compaction_threads),
        "compaction_pick": (args.engine == "lsm").then_some(args.compaction_pick.as_str()),
        "align_outputs": (args.engine == "lsm").then_some(args.align_outputs),
        "score_less_in_flight": (args.engine == "lsm").then(|| lsm_options(args).score_less_in_flight),
        "rocksdb_stats": rocksdb_stats_field(args),
        "memtable_mib": args.memtable_mib,
        "cache_mib": args.cache_mib,
        "machine": machine(),
        "load": {
            "order": args.load_order,
            "order_prep_secs": order_prep_secs,
            "secs": load_d.as_secs_f64(),
            "ops_per_sec": ops_per_sec(args.records, load_d),
            "latency": hist_json(&load_h.all),
            "bytes_written": load_written,
            "write_amplification": load_written.map(|w| w as f64 / (args.records * logical_record) as f64),
            "settle_secs": settle_d.as_secs_f64(),
            "engine_stats_after_settle": stats_after_settle,
            "disk_bytes_after_settle": disk_after_load,
            "space_amplification_after_settle": disk_after_load as f64 / (args.records * logical_record) as f64,
        },
    });

    match wl {
        "load" => {}
        "scan1m" => {
            // Full ordered scan of all records, three times.
            let mut secs = Vec::new();
            let os0 = os_reading();
            for _ in 0..3 {
                let t = Instant::now();
                let n = store.scan(b"user", args.records as usize);
                assert_eq!(n as u64, args.records, "scan returned {n} rows");
                secs.push(t.elapsed().as_secs_f64());
            }
            os_window = ("scan", (os0, os_reading()));
            eprintln!(
                "[{} scan1m] {} rows: {:?} s",
                args.engine, args.records, secs
            );
            rec["scan"] = json!({ "rows": args.records, "secs": secs });
        }
        _ => {
            let sp = spec(wl);
            // The run phase starts here, after the settle line: profilers
            // key their windows on this line.
            eprintln!(
                "[{} {}] run: start, {} on {} threads",
                args.engine,
                wl,
                bound_text(args),
                args.threads
            );
            store.reset_cache_stats();
            let out = run(store.as_ref(), args, sp);
            let (run_d, run_h, inserted) = (out.elapsed, &out.hists, out.inserted);
            os_window = ("run", out.os_window);
            let cache_stats = store.cache_stats();
            let total_written = store.bytes_written();
            let disk = dir_bytes(&path);
            let proc_written = process_written_since(proc0);
            let logical_live = (args.records + inserted) * logical_record;
            let logical_written = (args.records
                + run_h.per_op[1].len()
                + run_h.per_op[2].len()
                + run_h.per_op[4].len()
                + out.warmup_writes)
                * logical_record;
            let per_op = per_op_json(run_h);
            eprintln!(
                "[{} {}] run: {:.1}s, {:.0} ops/s, p50 {:.1} us, p99 {:.1} us, p99.9 {:.1} us, space amp {:.2}, write amp {}",
                args.engine,
                wl,
                run_d.as_secs_f64(),
                ops_per_sec(out.ops, run_d),
                pct(&run_h.all, 0.5),
                pct(&run_h.all, 0.99),
                pct(&run_h.all, 0.999),
                disk as f64 / logical_live as f64,
                total_written.map(|w| format!("{:.2}", w as f64 / logical_written as f64)).unwrap_or("n/a".into())
            );
            let files = dir_files(&path);
            rec["run"] = json!({
                "spec": format!("{sp:?}"),
                "secs": run_d.as_secs_f64(),
                "ops": out.ops,
                "ops_per_sec": ops_per_sec(out.ops, run_d),
                "warmup_secs": args.warmup_secs,
                "warmup_ops": out.warmup_ops,
                "latency": hist_json(&run_h.all),
                "per_op": per_op,
                "inserted": inserted,
                "disk_bytes": disk,
                "logical_live_bytes": logical_live,
                "space_amplification": disk as f64 / logical_live as f64,
                "bytes_written_total": total_written,
                "logical_bytes_written_total": logical_written,
                "write_amplification": total_written.map(|w| w as f64 / logical_written as f64),
                "process_bytes_written_total": proc_written,
                "process_write_amplification": proc_written.map(|w| w as f64 / logical_written as f64),
                "dir_files": files,
            });
            if let Some(c) = cache_stats {
                rec["run"]["cache_stats"] = c;
            }
            if let Some((cpu, wait)) = run_h.sched {
                rec["run"]["client_sched"] = json!({ "cpu_ns": cpu, "runqueue_wait_ns": wait });
            }
            if args.settle_after_run {
                rec["engine_stats"] = store.extra();
                let t = Instant::now();
                store.settle();
                let secs = t.elapsed().as_secs_f64();
                rec["run"]["after_settle"] = settled_figures(
                    store.as_ref(),
                    &path,
                    proc0,
                    logical_live,
                    logical_written,
                    secs,
                );
            }
        }
    }
    if rec.get("engine_stats").is_none() {
        rec["engine_stats"] = store.extra();
    }
    rec["os"] = os_block(os_window.0, os_window.1);
    append_json(&args.json, &rec);
    drop(store);
    if !args.keep {
        let _ = std::fs::remove_dir_all(&path);
    }
}

/// The run phase on a database already loaded and settled (`--existing`):
/// the same run and settle as `one_workload`, with no load in this process,
/// so write amplification counts the run's writes only.
fn run_existing(
    args: &Args,
    wl: &str,
    run_index: usize,
    path: &Path,
    store: Box<dyn Store>,
    proc0: Option<u64>,
    logical_record: u64,
) {
    assert!(
        !wl.starts_with("fill") && wl != "load" && wl != "scan1m",
        "--existing runs a YCSB workload, not {wl}"
    );
    let sp = spec(wl);
    let stats_before = store.extra();
    eprintln!(
        "[{} {}] run: start (existing database), {} on {} threads",
        args.engine,
        wl,
        bound_text(args),
        args.threads
    );
    let out = run(store.as_ref(), args, sp);
    let (run_d, run_h, inserted) = (out.elapsed, &out.hists, out.inserted);
    let total_written = store.bytes_written();
    let disk = dir_bytes(path);
    let proc_written = process_written_since(proc0);
    let logical_live = (args.records + inserted) * logical_record;
    let logical_written =
        (run_h.per_op[1].len() + run_h.per_op[2].len() + run_h.per_op[4].len() + out.warmup_writes)
            * logical_record;
    eprintln!(
        "[{} {}] run: {:.1}s, {:.0} ops/s, p50 {:.1} us, p99 {:.1} us, write amp {}",
        args.engine,
        wl,
        run_d.as_secs_f64(),
        ops_per_sec(out.ops, run_d),
        pct(&run_h.all, 0.5),
        pct(&run_h.all, 0.99),
        total_written
            .map(|w| format!("{:.2}", w as f64 / logical_written as f64))
            .unwrap_or("n/a".into())
    );
    let files = dir_files(path);
    let mut rec = json!({
        "engine": args.engine,
        "workload": wl,
        "run_index": run_index,
        "records": args.records,
        "ops": args.run_secs.is_none().then_some(args.ops),
        "run_secs": args.run_secs,
        "threads": args.threads,
        "value_size": args.value_size,
        "key_size": 20,
        "seed": args.seed,
        "commit": std::env::var("BENCH_COMMIT").ok(),
        "existing": true,
        "sync": args.sync,
        "compaction_threads": (args.engine == "lsm").then_some(args.compaction_threads),
        "compaction_pick": (args.engine == "lsm").then_some(args.compaction_pick.as_str()),
        "align_outputs": (args.engine == "lsm").then_some(args.align_outputs),
        "score_less_in_flight": (args.engine == "lsm").then(|| lsm_options(args).score_less_in_flight),
        "machine": machine(),
        "load": null,
        "engine_stats_at_open": stats_before,
        "run": {
            "spec": format!("{sp:?}"),
            "secs": run_d.as_secs_f64(),
            "ops": out.ops,
            "ops_per_sec": ops_per_sec(out.ops, run_d),
            "warmup_secs": args.warmup_secs,
            "warmup_ops": out.warmup_ops,
            "latency": hist_json(&run_h.all),
            "per_op": per_op_json(run_h),
            "inserted": inserted,
            "disk_bytes": disk,
            "logical_live_bytes": logical_live,
            "space_amplification": disk as f64 / logical_live as f64,
            "bytes_written_total": total_written,
            "logical_bytes_written_total": logical_written,
            "write_amplification": total_written.map(|w| w as f64 / logical_written as f64),
            "process_bytes_written_total": proc_written,
            "process_write_amplification": proc_written.map(|w| w as f64 / logical_written as f64),
            "dir_files": files,
        },
    });
    // The settings a fresh row names, set here because the macro above is
    // at the compiler's expansion limit.
    rec["rocksdb_stats"] = json!(rocksdb_stats_field(args));
    rec["memtable_mib"] = json!(args.memtable_mib);
    rec["cache_mib"] = json!(args.cache_mib);
    if args.settle_after_run {
        rec["engine_stats"] = store.extra();
        let t = Instant::now();
        store.settle();
        let secs = t.elapsed().as_secs_f64();
        rec["run"]["after_settle"] = settled_figures(
            store.as_ref(),
            path,
            proc0,
            logical_live,
            logical_written,
            secs,
        );
    } else {
        rec["engine_stats"] = store.extra();
    }
    rec["os"] = os_block("run", out.os_window);
    append_json(&args.json, &rec);
    drop(store);
    if !args.keep {
        let _ = std::fs::remove_dir_all(path);
    }
}

/// The first workload `--no-compaction` does not apply to, if it was given.
fn no_compaction_misuse<'a>(args: &Args, workloads: &[&'a str]) -> Option<&'a str> {
    if !args.no_compaction {
        return None;
    }
    workloads
        .iter()
        .copied()
        .find(|w| !matches!(*w, "fillseq" | "fillrandom"))
}

/// Why `--load-order sorted` cannot be honoured, if it was given where no
/// hashed-key load phase runs.
fn load_order_misuse(args: &Args, workloads: &[&str]) -> Option<String> {
    if args.load_order != "sorted" {
        return None;
    }
    if args.existing {
        return Some("--load-order sorted: an --existing run loads nothing".into());
    }
    let fill = workloads.iter().find(|w| w.starts_with("fill"))?;
    Some(format!(
        "--load-order sorted is for the load phase of load, a to f and scan1m, not {fill}"
    ))
}

fn main() {
    let args = Args::parse();
    let workloads: Vec<&str> = match args.workload.as_str() {
        "all" => vec!["a", "b", "c", "d", "e", "f"],
        w => w.split(',').collect(),
    };
    if let Some(wl) = no_compaction_misuse(&args, &workloads) {
        eprintln!("--no-compaction is for fillseq and fillrandom, not {wl}");
        std::process::exit(2);
    }
    if let Some(why) = load_order_misuse(&args, &workloads) {
        eprintln!("{why}");
        std::process::exit(2);
    }
    if let Some(why) = tuning_misuse(&args, &workloads) {
        eprintln!("{why}");
        std::process::exit(2);
    }
    // Every --existing database is looked for before the first run, and
    // again before its own (a run without --keep removes its directory).
    let refuse_missing = |wl: &str| {
        if let Some(why) = existing_misuse(&args, wl) {
            eprintln!("{why}");
            std::process::exit(2);
        }
    };
    for wl in &workloads {
        refuse_missing(wl);
    }
    for r in 0..args.runs {
        for wl in &workloads {
            refuse_missing(wl);
            one_workload(&args, wl, r);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every latency percentile in the README comes from these histograms
    /// (README, "Reading the table"): a percentile above 0 is the upper edge
    /// of its bucket, for this engine and RocksDB alike, and a bucket is
    /// 1 ns wide below 2,048 ns and at most 1/1024 of its lower edge above.
    /// So a ratio of two percentiles can read up to 1/1024 low or high.
    #[test]
    fn percentiles_are_the_upper_edge_of_a_bucket_at_most_a_1024th_wide() {
        let mut h = Hists::new();
        // 8,697 ns falls in the bucket 8,696..=8,703 (8 ns wide above 8,192).
        h.record(Op::Read, 8_697);
        for x in [&h.all, &h.per_op[0]] {
            assert_eq!(x.value_at_quantile(0.99), 8_703);
            assert_eq!(x.lowest_equivalent(8_697), 8_696);
            assert_eq!(pct(x, 0.99), 8.703);
            assert_eq!(pct(x, 0.5), 8.703);
        }
        let x = &h.all;
        for v in (0..36)
            .map(|k| 1u64 << k)
            .flat_map(|p| [p, p + 1, p * 3 / 2, 2 * p - 1])
        {
            let (lo, hi) = (x.lowest_equivalent(v), x.highest_equivalent(v));
            assert!(lo <= v && v <= hi, "{v}");
            let width = hi - lo + 1;
            if v < 2_048 {
                assert_eq!(width, 1, "{v}");
            } else {
                assert!(width * 1024 <= lo, "{v}: {lo}..={hi}");
            }
        }
    }

    #[test]
    fn the_machine_is_read_from_proc_on_linux() {
        let cpuinfo = "processor\t: 0\nvendor_id\t: AuthenticAMD\n\
                       model name\t: AMD EPYC 7763 64-Core Processor\n\
                       processor\t: 1\nmodel name\t: another\n";
        assert_eq!(cpuinfo_model(cpuinfo), "AMD EPYC 7763 64-Core Processor");
        assert_eq!(cpuinfo_model("processor\t: 0\nBogoMIPS\t: 50.00\n"), "");

        let meminfo = "MemTotal:       16373292 kB\nMemFree:         1000 kB\n";
        assert_eq!(meminfo_total_bytes(meminfo), Some(16_373_292 * 1024));
        assert_eq!(meminfo_total_bytes("MemFree: 1000 kB\n"), None);
        assert_eq!(meminfo_total_bytes("MemTotal: lots\n"), None);

        assert_eq!(
            proc_loadavg("4.76 3.25 1.55 9/412 20311\n"),
            "{ 4.76 3.25 1.55 }"
        );
        assert_eq!(proc_loadavg(""), "");
        assert_eq!(proc_loadavg("a b c d"), "");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_linux_run_records_its_machine() {
        let m = machine();
        assert!(m["ncpu"].as_str().unwrap().parse::<u32>().unwrap() >= 1);
        assert!(m["mem_bytes"].as_str().unwrap().parse::<u64>().unwrap() > 1 << 28);
        let load = m["loadavg"].as_str().unwrap();
        assert_eq!(
            load.trim_matches(|c| c == '{' || c == '}' || c == ' ')
                .split(' ')
                .count(),
            3
        );
        assert!(m["os"].as_str().unwrap().starts_with("Linux"));
    }

    /// Files per level from RocksDB's `rocksdb.levelstats` text.
    #[cfg(feature = "rocksdb-bench")]
    fn level_files(store: &dyn Store) -> Vec<u64> {
        let s = store.extra();
        let levels = s["levelstats"].as_str().unwrap().to_string();
        levels
            .lines()
            .filter_map(|l| {
                let f: Vec<&str> = l.split_whitespace().collect();
                f.first()?.parse::<u32>().ok()?;
                f.get(1)?.parse().ok()
            })
            .collect()
    }

    /// RocksDB's empty-L0 step on a tree whose L0 is known: three flushes
    /// below the L0 trigger (4) leave exactly three L0 files and nothing
    /// else, with no timing involved. The step must move them into L1, and
    /// leave the trigger at 4 for the run phase.
    #[cfg(feature = "rocksdb-bench")]
    #[test]
    fn rocksdb_empty_l0_moves_known_l0_files_into_l1() {
        let dir = tempfile::tempdir().unwrap();
        let args = Args::parse_from(["ycsb", "--engine", "rocksdb", "--rocksdb-stats", "off"]);
        let store = open_store("rocksdb", dir.path(), &args);
        for i in 0..3u8 {
            store.put(&[b'k', i], &[i; 100]);
            store.settle();
        }
        let before = level_files(&*store);
        assert_eq!(before[0], 3, "{before:?}");
        assert!(before[1..].iter().all(|&n| n == 0), "{before:?}");
        assert!(store.empty_l0());
        let after = level_files(&*store);
        assert_eq!(after[0], 0, "{after:?}");
        assert!(after[1] >= 1, "{after:?}");
        // Into L1 only: no level below it gained files.
        assert!(after[2..].iter().all(|&n| n == 0), "{after:?}");
        for i in 0..3u8 {
            assert_eq!(store.get(&[b'k', i]), Some(vec![i; 100]));
        }
        // The trigger is back at 4: three more flushes stay in L0.
        for i in 3..6u8 {
            store.put(&[b'k', i], &[i; 100]);
            store.settle();
        }
        let later = level_files(&*store);
        assert_eq!(later[0], 3, "{later:?}");
    }

    #[cfg(feature = "rocksdb-bench")]
    #[test]
    fn rocksdb_counts_its_own_bytes_with_statistics_at_any_level() {
        for (level, counted) in [("on", true), ("counters", true), ("off", false)] {
            let dir =
                std::env::temp_dir().join(format!("ycsb-rdb-stats-{level}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let args = Args::parse_from(["ycsb", "--engine", "rocksdb", "--rocksdb-stats", level]);
            let store = open_store("rocksdb", &dir, &args);
            store.put(b"k", &[7u8; 100]);
            store.settle();
            let written = store.bytes_written();
            assert_eq!(written.is_some(), counted, "{level}: {written:?}");
            if counted {
                assert!(written.unwrap() >= 100, "{level}: {written:?}");
            }
            drop(store);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[cfg(feature = "rocksdb-bench")]
    #[test]
    fn the_counters_level_keeps_byte_counters_and_drops_histograms() {
        for (level, histograms) in [("on", true), ("counters", false)] {
            let dir = tempfile::tempdir().unwrap();
            let args = Args::parse_from(["ycsb", "--engine", "rocksdb", "--rocksdb-stats", level]);
            let store = open_store("rocksdb", dir.path(), &args);
            store.put(b"k", &[7u8; 100]);
            for _ in 0..10 {
                assert!(store.get(b"k").is_some());
            }
            store.settle();
            let e = store.extra();
            let gets = e["rocksdb.db.get.micros"].as_u64();
            assert_eq!(gets.map(|n| n > 0), Some(histograms), "{level}: {e}");
            assert!(
                e["rocksdb.flush.write.bytes"].as_u64().unwrap() > 0,
                "{level}: {e}"
            );
        }
    }

    #[test]
    fn a_row_records_the_rocksdb_statistics_level_and_null_for_this_engine() {
        let r = Args::parse_from(["ycsb", "--engine", "rocksdb", "--rocksdb-stats", "off"]);
        assert_eq!(rocksdb_stats_field(&r), Some("off"));
        let r = Args::parse_from(["ycsb", "--engine", "rocksdb"]);
        assert_eq!(rocksdb_stats_field(&r), Some("on"));
        let l = Args::parse_from(["ycsb", "--engine", "lsm", "--rocksdb-stats", "off"]);
        assert_eq!(rocksdb_stats_field(&l), None);
    }

    /// What RocksDB itself says it runs with under `--rocksdb-tuning`, read
    /// from the OPTIONS file it writes: every setting plan.md's table names,
    /// and for `off` the setup of every run before the flag.
    #[cfg(feature = "rocksdb-bench")]
    #[test]
    fn rocksdb_reports_the_options_each_tuning_names() {
        let common = [
            ("max_background_jobs", "6"),
            ("max_subcompactions", "4"),
            ("enable_pipelined_write", "true"),
            ("bytes_per_sync", "1048576"),
            ("max_open_files", "-1"),
            ("block_size", "16384"),
            ("cache_index_and_filter_blocks", "true"),
            ("pin_l0_filter_and_index_blocks_in_cache", "true"),
            ("optimize_filters_for_memory", "true"),
            ("format_version", "6"),
            ("compaction_pri", "kMinOverlappingRatio"),
        ];
        let off = [
            ("max_background_jobs", "2"),
            ("max_subcompactions", "1"),
            ("enable_pipelined_write", "false"),
            ("bytes_per_sync", "0"),
            ("max_open_files", "1000"),
            ("block_size", "4096"),
            ("cache_index_and_filter_blocks", "false"),
            ("pin_l0_filter_and_index_blocks_in_cache", "false"),
            ("optimize_filters_for_memory", "false"),
            ("format_version", "5"),
            ("compaction_pri", "kMinOverlappingRatio"),
        ];
        // memtables, merged per flush, L0 trigger, L1 bytes, file bytes,
        // levels, style
        let own = [
            (
                "off",
                ["3", "1", "4", "268435456", "67108864", "7"],
                "Level",
            ),
            ("t1", ["6", "1", "4", "268435456", "67108864", "7"], "Level"),
            ("t2", ["6", "2", "2", "268435456", "33554432", "7"], "Level"),
            (
                "t3",
                ["6", "2", "8", "268435456", "67108864", "40"],
                "Universal",
            ),
        ];
        // L0 slowdown, L0 stop, pending compaction's soft and hard limits
        let limits = ["20", "36", "68719476736", "274877906944"];
        let lifted = ["2147483647", "2147483647", "0", "0"];
        let runs = own.into_iter().map(|o| (o, limits));
        for ((tuning, values, style), limits) in runs.chain([(own[1], lifted)]) {
            let dir = tempfile::tempdir().unwrap();
            let mut args = Args::parse_from([
                "ycsb",
                "--engine",
                "rocksdb",
                "--rocksdb-stats",
                "off",
                "--rocksdb-tuning",
                tuning,
            ]);
            args.lift_stall_limits = limits == lifted;
            let store = open_store("rocksdb", dir.path(), &args);
            for i in 0..200u8 {
                store.put(&[b'k', i], &[i; 100]);
            }
            store.settle();
            for i in 0..200u8 {
                assert_eq!(store.get(&[b'k', i]), Some(vec![i; 100]), "{tuning}");
            }
            // The newest one, by its number.
            let options = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|e| e.unwrap().path())
                .filter(|p| {
                    let name = p.file_name().unwrap().to_str().unwrap();
                    name.starts_with("OPTIONS-") && !name.ends_with(".dbtmp")
                })
                .max()
                .unwrap();
            let text = std::fs::read_to_string(options).unwrap();
            let says = |k: &str| -> Vec<String> {
                text.lines()
                    .filter_map(|l| l.trim().strip_prefix(k)?.strip_prefix('='))
                    .map(str::to_string)
                    .collect()
            };
            let names = [
                "max_write_buffer_number",
                "min_write_buffer_number_to_merge",
                "level0_file_num_compaction_trigger",
                "max_bytes_for_level_base",
                "target_file_size_base",
                "num_levels",
            ];
            let shared = if tuning == "off" { off } else { common };
            let style = format!("kCompactionStyle{style}");
            let want = names.into_iter().zip(values).chain(shared).chain([
                ("compaction_style", style.as_str()),
                (
                    "level_compaction_dynamic_level_bytes",
                    if matches!(tuning, "t1" | "t2") {
                        "true"
                    } else {
                        "false"
                    },
                ),
                ("write_buffer_size", "67108864"),
                ("level0_slowdown_writes_trigger", limits[0]),
                ("level0_stop_writes_trigger", limits[1]),
                ("soft_pending_compaction_bytes_limit", limits[2]),
                ("hard_pending_compaction_bytes_limit", limits[3]),
                ("compression", "kNoCompression"),
            ]);
            for (k, v) in want {
                assert_eq!(says(k), [v], "{tuning}: {k}");
            }
            for l in says("compression_per_level") {
                assert!(
                    l.split(':').all(|c| c.is_empty() || c == "kNoCompression"),
                    "{tuning}: {l}"
                );
            }
        }
    }

    #[cfg(feature = "rocksdb-bench")]
    #[test]
    #[should_panic(expected = "--rocksdb-stats must be on, counters or off")]
    fn an_unknown_rocksdb_statistics_level_is_refused() {
        let dir = std::env::temp_dir().join(format!("ycsb-rdb-stats-bad-{}", std::process::id()));
        let args = Args::parse_from(["ycsb", "--rocksdb-stats", "most"]);
        let _ = open_store("rocksdb", &dir, &args);
    }

    #[test]
    fn dir_files_counts_files_and_bytes_by_extension_in_subdirectories_too() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("000001.sst"), [0u8; 10]).unwrap();
        std::fs::write(dir.path().join("000002.sst"), [0u8; 5]).unwrap();
        std::fs::write(dir.path().join("000003.log"), [0u8; 7]).unwrap();
        std::fs::write(dir.path().join("MANIFEST"), [0u8; 3]).unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/000004.sst"), [0u8; 1]).unwrap();
        let f = dir_files(dir.path());
        assert_eq!(f["sst"], json!({"files": 3, "bytes": 16}));
        assert_eq!(f["log"], json!({"files": 1, "bytes": 7}));
        assert_eq!(f[""], json!({"files": 1, "bytes": 3}));
        let total: u64 = f
            .as_object()
            .unwrap()
            .values()
            .map(|v| v["bytes"].as_u64().unwrap())
            .sum();
        assert_eq!(total, dir_bytes(dir.path()));
    }

    #[test]
    fn a_stat_line_gives_the_thread_name_and_its_user_plus_system_ticks() {
        // Field 14 (utime) is 700 and field 15 (stime) is 41; the fields
        // around them are different numbers, so an off-by-one shows.
        let line = "4242 (rocksdb:low) S 1 4242 4242 0 -1 4194304 111 222 333 444 700 41 555 666 20 0 9 0 12345 1 2";
        assert_eq!(stat_cpu_ticks(line), Some(("rocksdb:low".into(), 741)));
        // A name with a space and a `)` in it does not shift the fields.
        let odd = "7 (a) b (c) R 1 7 7 0 -1 0 0 0 0 0 5 6 0 0 20 0 1 0 1 1 1";
        assert_eq!(stat_cpu_ticks(odd), Some(("a) b (c".into(), 11)));
        assert_eq!(stat_cpu_ticks("7 (short) R 1 2"), None);
        assert_eq!(stat_cpu_ticks("no name here"), None);
    }

    fn snap(process: u64, threads: &[(u64, &str, u64)]) -> CpuSnapshot {
        CpuSnapshot {
            tick: 0.01,
            process,
            main_tid: 1,
            threads: threads
                .iter()
                .map(|(t, n, c)| (*t, n.to_string(), *c))
                .collect(),
        }
    }

    #[test]
    fn cpu_between_splits_a_load_into_client_and_background_time() {
        // Before: main 5 ticks, a flush thread 10, a compaction thread 20.
        let a = snap(
            100,
            &[
                (1, "ycsb", 5),
                (2, "lsm-flush", 10),
                (3, "lsm-compact-0", 20),
            ],
        );
        // After: the client threads have exited, so only the process total
        // holds their time. Thread 9 started during the load.
        let b = snap(
            1100,
            &[
                (1, "ycsb", 8),
                (2, "lsm-flush", 110),
                (3, "lsm-compact-0", 320),
                (9, "lsm-compact-0", 50),
            ],
        );
        let c = cpu_between(&a, &b, &[]);
        let near = |v: &Value, want: f64| (v.as_f64().unwrap() - want).abs() < 1e-9;
        assert!(near(&c["process_secs"], 10.0), "{c}");
        assert!(near(&c["main_secs"], 0.03), "{c}");
        // 100 + 300 + 50 ticks: the new thread counts from 0.
        assert!(near(&c["background_secs"], 4.5), "{c}");
        assert!(near(&c["client_secs"], 10.0 - 4.5 - 0.03), "{c}");
        assert!(near(&c["background_by_thread"]["lsm-flush"], 1.0), "{c}");
        // Two threads of one name are summed.
        assert!(
            near(&c["background_by_thread"]["lsm-compact-0"], 3.5),
            "{c}"
        );
        assert!(c["background_by_thread"].get("ycsb").is_none(), "{c}");
    }

    /// A client thread that has been joined can still be listed at the
    /// second reading (see `cpu_between`). Its time is client time, and a
    /// background thread that happens to share its name is still background.
    #[test]
    fn a_joined_client_still_listed_at_the_second_reading_is_client_time() {
        let a = snap(100, &[(1, "ycsb", 5), (2, "lsm-flush", 10), (3, "ycsb", 0)]);
        // Clients 7 and 8 ran 380 and 390 ticks. 8 is gone from the list;
        // 7 is still on it, under the name it took from the main thread.
        // Thread 3 is not a client, whatever its name.
        let b = snap(
            993,
            &[
                (1, "ycsb", 8),
                (2, "lsm-flush", 110),
                (3, "ycsb", 20),
                (7, "ycsb", 380),
            ],
        );
        let near = |v: &Value, want: f64| (v.as_f64().unwrap() - want).abs() < 1e-9;
        let c = cpu_between(&a, &b, &[7, 8]);
        assert!(near(&c["process_secs"], 8.93), "{c}");
        assert!(near(&c["main_secs"], 0.03), "{c}");
        assert!(near(&c["background_secs"], 1.2), "{c}");
        assert!(near(&c["client_secs"], 3.8 + 3.9), "{c}");
        assert!(near(&c["background_by_thread"]["lsm-flush"], 1.0), "{c}");
        assert!(near(&c["background_by_thread"]["ycsb"], 0.2), "{c}");
        assert_eq!(c["client_threads"], 2, "{c}");
        // Told of no clients, the same readings count thread 7 as
        // background: the 3.8 s moves from one side to the other.
        let c = cpu_between(&a, &b, &[]);
        assert!(near(&c["background_secs"], 5.0), "{c}");
        assert!(near(&c["client_secs"], 3.9), "{c}");
    }

    /// A listing that leaves a thread out is made up for by the next one,
    /// and the reading stops as soon as two in a row agree.
    #[test]
    fn a_thread_one_listing_leaves_out_is_still_in_the_settled_listing() {
        let lists = |seq: &[&[u64]]| {
            let mut calls = 0;
            let got = settled_tids(|| {
                calls += 1;
                seq.get(calls - 1).map(|l| l.to_vec())
            });
            (got, calls)
        };
        // Thread 5 is alive throughout and missing from the first listing.
        assert_eq!(
            lists(&[&[1, 9], &[1, 5, 9], &[1, 5, 9], &[7]]),
            (Some(vec![1, 5, 9]), 3)
        );
        // Missing from the second: the first listing's ids are kept, and
        // thread 9, gone by then, stays in for its `stat` read to drop.
        assert_eq!(
            lists(&[&[1, 5, 9], &[1], &[1, 5], &[1, 5], &[7]]),
            (Some(vec![1, 5, 9]), 4)
        );
        // Nothing changing: two listings.
        assert_eq!(lists(&[&[1, 2], &[1, 2], &[7]]), (Some(vec![1, 2]), 2));
        // Never settling: five listings, everything seen.
        assert_eq!(
            lists(&[&[1], &[2], &[3], &[4], &[5], &[6]]),
            (Some(vec![1, 2, 3, 4, 5]), 5)
        );
        // A listing that cannot be read is no reading.
        assert_eq!(lists(&[&[1]]), (None, 2));
    }

    /// A reading goes through the settled listing: a thread the first
    /// listing leaves out is still in the reading. The listings are made
    /// up (the main thread, then the main thread and this one), so this
    /// does not depend on when other threads exit.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_reading_has_a_thread_its_first_listing_left_out() {
        let main = std::process::id() as u64;
        let me = current_tid().unwrap();
        assert_ne!(main, me, "a test runs on its own thread");
        let mut calls = 0;
        let r = cpu_snapshot_from(|| {
            calls += 1;
            Some(if calls == 1 {
                vec![main]
            } else {
                vec![main, me]
            })
        })
        .unwrap();
        let tids: Vec<u64> = r.threads.iter().map(|t| t.0).collect();
        let mut want = vec![main, me];
        want.sort_unstable();
        assert_eq!(tids, want);
        assert_eq!(calls, 3, "listed until two listings agreed");
    }

    /// A thread that is alive throughout is in every reading taken while
    /// threads started before it exit. (The exits are of earlier threads
    /// on purpose: a draft test lost a live thread from a reading in 4 of
    /// 95 runs, with other tests' threads, all older than it, exiting.)
    #[cfg(target_os = "linux")]
    #[test]
    fn a_live_thread_is_in_every_reading_while_earlier_threads_exit() {
        use std::sync::atomic::AtomicBool;
        let (mut readings, mut missing) = (0u32, 0u32);
        for _round in 0..200 {
            let go = Arc::new(AtomicBool::new(false));
            // Started before the watched thread; they exit one after
            // another, 100 us apart, while the readings are taken.
            let early: Vec<_> = (0..8u64)
                .map(|i| {
                    let go = go.clone();
                    std::thread::spawn(move || {
                        while !go.load(Ordering::Relaxed) {
                            std::thread::yield_now();
                        }
                        std::thread::sleep(Duration::from_micros(100 * i));
                    })
                })
                .collect();
            let stop = Arc::new(AtomicBool::new(false));
            let (tid_tx, tid_rx) = std::sync::mpsc::channel();
            let s2 = stop.clone();
            let watched = std::thread::spawn(move || {
                tid_tx.send(current_tid().unwrap()).unwrap();
                while !s2.load(Ordering::Relaxed) {
                    std::thread::park_timeout(Duration::from_millis(5));
                }
            });
            let tid = tid_rx.recv().unwrap();
            go.store(true, Ordering::Relaxed);
            let t0 = Instant::now();
            while t0.elapsed() < Duration::from_millis(2) {
                readings += 1;
                let r = cpu_snapshot().unwrap();
                if !r.threads.iter().any(|t| t.0 == tid) {
                    missing += 1;
                }
            }
            for e in early {
                e.join().unwrap();
            }
            stop.store(true, Ordering::Relaxed);
            watched.thread().unpark();
            watched.join().unwrap();
        }
        assert_eq!(
            missing, 0,
            "readings without the live thread, of {readings}"
        );
    }

    /// On Linux the readings are real: a thread that burns CPU and is still
    /// alive is background time, and one that burns CPU and exits is only
    /// in the process total, which is how the client threads are counted.
    /// The joined thread may or may not still be listed at the second
    /// reading; its id keeps it client time either way.
    ///
    /// Both burners work to a CPU-time target read from the thread's own
    /// clock, not for a stretch of wall time: on a busy machine a thread
    /// that spins for 0.4 s of wall time can get less than the 0.2 s of
    /// CPU the floors ask for (0.17 and 0.18 s were seen), and then the
    /// test fails with nothing wrong in the split.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_live_thread_is_background_and_an_exited_one_is_client_time() {
        const BURN: Duration = Duration::from_millis(400);
        // A machine that cannot give a thread 0.4 s of CPU in this long
        // fails the test; it does not hang it.
        const LIMIT: Duration = Duration::from_secs(60);
        /// CPU time the calling thread has used.
        fn thread_cpu() -> Duration {
            let mut ts = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
            assert_eq!(rc, 0);
            Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
        }
        /// A short stretch of work, well under a millisecond.
        fn spin() {
            let mut x = 0u64;
            for _ in 0..20_000 {
                x = std::hint::black_box(x.wrapping_mul(31).wrapping_add(7));
            }
        }
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // The live burner's CPU time so far, in nanoseconds, as it reports it.
        let used = Arc::new(AtomicU64::new(0));
        let (s2, u2) = (stop.clone(), used.clone());
        let live = std::thread::Builder::new()
            .name("bg-burner".into())
            .spawn(move || {
                while !s2.load(Ordering::Relaxed) {
                    spin();
                    u2.store(thread_cpu().as_nanos() as u64, Ordering::Relaxed);
                }
            })
            .unwrap();
        let a = cpu_snapshot().unwrap();
        // Read after the first reading: the burner had used at most this
        // much, give or take one `spin`, when the reading was taken.
        let live_at_a = used.load(Ordering::Relaxed);
        let client = std::thread::spawn(|| {
            let (t0, wall) = (thread_cpu(), Instant::now());
            while thread_cpu() - t0 < BURN {
                assert!(wall.elapsed() < LIMIT, "the client got too little CPU");
                spin();
            }
            current_tid().unwrap()
        })
        .join()
        .unwrap();
        // The second reading waits until the live burner has used its
        // share too, however long the machine takes to give it.
        let wall = Instant::now();
        while used.load(Ordering::Relaxed) < live_at_a + BURN.as_nanos() as u64 {
            assert!(wall.elapsed() < LIMIT, "the live burner got too little CPU");
            std::thread::sleep(Duration::from_millis(1));
        }
        let b = cpu_snapshot().unwrap();
        stop.store(true, Ordering::Relaxed);
        live.join().unwrap();
        let c = cpu_between(&a, &b, &[client]);
        // Each used 0.4 s of CPU between the readings; other tests' threads
        // can only add.
        assert!(
            c["background_by_thread"]["bg-burner"].as_f64().unwrap() >= 0.2,
            "{c}"
        );
        assert!(c["client_secs"].as_f64().unwrap() >= 0.2, "{c}");
        assert!(c["process_secs"].as_f64().unwrap() >= 0.5, "{c}");
        assert_eq!(c["client_threads"], 1, "{c}");
    }

    /// The id a thread reads for itself names its own entry in
    /// `/proc/self/task`, which is what `cpu_between` matches a client on.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_threads_id_names_its_own_entry_in_the_task_list() {
        let (tid, name) = std::thread::Builder::new()
            .name("tid-probe".into())
            .spawn(|| {
                let tid = current_tid().unwrap();
                let stat = std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")).unwrap();
                (tid, stat_cpu_ticks(&stat).unwrap().0)
            })
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(name, "tid-probe");
        assert_ne!(tid, std::process::id() as u64);
    }

    /// One small fill, its row read back.
    fn fill_row(engine: &str, extra: &[&str]) -> Value {
        fill_rows(engine, "40000", extra)
    }

    /// A fill of `records` records of 100 B with 1 MiB memtables, its row
    /// read back.
    fn fill_rows(engine: &str, records: &str, extra: &[&str]) -> Value {
        let dir = tempfile::tempdir().unwrap();
        let json = dir.path().join("rows.jsonl");
        let d = dir.path().join("d");
        let mut a = vec![
            "ycsb",
            "--engine",
            engine,
            "--records",
            records,
            "--threads",
            "2",
            "--value-size",
            "100",
            "--memtable-mib",
            "1",
            "--rocksdb-stats",
            "off",
        ];
        a.extend(extra);
        a.extend([
            "--dir",
            d.to_str().unwrap(),
            "--json",
            json.to_str().unwrap(),
        ]);
        one_workload(&Args::parse_from(&a), "fillrandom", 0);
        serde_json::from_str(
            std::fs::read_to_string(&json)
                .unwrap()
                .lines()
                .next()
                .unwrap(),
        )
        .unwrap()
    }

    /// 40,000 records through a 1 MiB memtable are several flushes, more
    /// than the L0 trigger of 4. With compaction on, the settle compacts
    /// them; with `--no-compaction` every flush is still an L0 file and
    /// nothing was compacted or moved.
    #[test]
    fn no_compaction_leaves_this_engine_with_its_flushes_in_l0() {
        let files = |r: &Value| -> Vec<u64> {
            r["engine_stats"]["levels"]
                .as_array()
                .unwrap()
                .iter()
                .map(|l| l[0].as_u64().unwrap())
                .collect()
        };
        let on = fill_row("lsm", &[]);
        let s = &on["engine_stats"];
        assert!(s["flushes"].as_u64().unwrap() > 4, "{s}");
        assert!(s["compactions"].as_u64().unwrap() >= 1, "{s}");
        assert!(
            files(&on)[0] < 4 && files(&on)[1..].iter().sum::<u64>() >= 1,
            "{s}"
        );
        assert_eq!(on["settings"]["compaction"], "on");
        assert_eq!(on["settings"]["stall_limits"], "default");
        let lifted = fill_row("lsm", &["--lift-stall-limits"]);
        assert_eq!(lifted["settings"]["stall_limits"], "lifted");
        assert_eq!(lifted["settings"]["compaction"], "on");
        assert!(lifted["engine_stats"]["compactions"].as_u64().unwrap() > 0);

        let off = fill_row("lsm", &["--no-compaction"]);
        let s = &off["engine_stats"];
        let flushes = s["flushes"].as_u64().unwrap();
        assert!(flushes > 4, "{s}");
        assert_eq!(s["compactions"], 0, "{s}");
        assert_eq!(s["trivial_moves"], 0, "{s}");
        // `stalls` is not checked: it also counts a writer waiting for a
        // flush when too many memtables are unflushed, which the flag
        // leaves on and a 1 MiB memtable makes likely.
        assert_eq!(files(&off)[0], flushes, "{s}");
        assert_eq!(files(&off)[1..].iter().sum::<u64>(), 0, "{s}");
        assert_eq!(off["settings"]["compaction"], "off");
        // The read-back ran on the L0-only tree.
        assert_eq!(off["verified"]["rows"], 40000);
        // The CPU split is there on Linux and null elsewhere, and it was
        // given the load's client threads (`fill_rows` runs 2).
        assert_eq!(
            off["load"]["cpu"].is_object(),
            cfg!(target_os = "linux"),
            "{off}"
        );
        if cfg!(target_os = "linux") {
            assert_eq!(off["load"]["cpu"]["client_threads"], 2, "{off}");
            assert_eq!(on["load"]["cpu"]["client_threads"], 2, "{on}");
        }
    }

    /// RocksDB's flush jobs: the L0 row's Comp(cnt) in its compaction
    /// table, where flushes are counted as compactions into L0.
    #[cfg(feature = "rocksdb-bench")]
    fn l0_flush_jobs(r: &Value) -> u64 {
        let cf = r["engine_stats"]["cfstats"].as_str().unwrap();
        let header = cf
            .lines()
            .find(|l| l.starts_with("Level ") && l.contains("Comp(cnt)"))
            .unwrap();
        let col = header
            .split_whitespace()
            .position(|h| h == "Comp(cnt)")
            .unwrap();
        let row = cf
            .lines()
            .find(|l| l.trim_start().starts_with("L0 "))
            .unwrap();
        // The Size column is two fields ("4.85 MB"), the header's one.
        row.split_whitespace()
            .nth(col + 1)
            .unwrap()
            .parse()
            .unwrap()
    }

    #[cfg(feature = "rocksdb-bench")]
    #[test]
    fn no_compaction_leaves_rocksdb_with_its_flushes_in_l0() {
        let files = |r: &Value| -> Vec<u64> {
            r["engine_stats"]["levelstats"]
                .as_str()
                .unwrap()
                .lines()
                .filter_map(|l| {
                    let f: Vec<&str> = l.split_whitespace().collect();
                    f.first()?.parse::<u32>().ok()?;
                    f.get(1)?.parse().ok()
                })
                .collect()
        };
        // With compaction off, writes stop only when 3 immutable memtables
        // wait (max_write_buffer_number 3, RocksDB 8.10), and one flush job
        // takes every one waiting: at most 3 per L0 file. 150,000 records
        // left 22 or 23 files in 150 runs on a runner, and each file holds
        // at least one memtable, so the fill makes at least 22 (a count set
        // by the bytes written, not timing). Even if every job took 3, L0
        // holds at least 8 files, above the trigger of 4: the fill reaches
        // the point where compaction on would have run by construction, not
        // by timing. (40,000 records left 5 to 7 files, and 4 once:
        // results/l0-probe/2026-12-23/.)
        let records = "150000";
        let on = fill_rows("rocksdb", records, &[]);
        assert!(
            files(&on)[0] < 4 && files(&on)[1..].iter().sum::<u64>() >= 1,
            "{on}"
        );
        let off = fill_rows("rocksdb", records, &["--no-compaction"]);
        let flush_jobs = l0_flush_jobs(&off);
        // Every flush job left its file in L0, and nothing moved deeper.
        assert_eq!(files(&off)[0], flush_jobs, "{off}");
        assert!(files(&off)[0] > 4, "{off}");
        assert_eq!(files(&off)[1..].iter().sum::<u64>(), 0, "{off}");
        assert_eq!(off["verified"]["rows"], 150000);
        // RocksDB's own stall and compaction tables are in the row with
        // statistics off.
        let s = &off["engine_stats"];
        assert!(
            s["dbstats"].as_str().unwrap().contains("Cumulative stall"),
            "{s}"
        );
        assert!(
            s["cfstats"].as_str().unwrap().contains("Compaction Stats"),
            "{s}"
        );
    }

    #[test]
    fn the_default_pick_is_the_engines() {
        let d = lsm_options(&Args::parse_from(["ycsb"]));
        assert_eq!(d.compaction_pick, lsm::Options::default().compaction_pick);
        assert_eq!(d.compaction_pick, lsm::db::CompactionPick::MinOverlap);
        assert_eq!(
            d.compaction_threads,
            lsm::Options::default().compaction_threads
        );
        assert_eq!(
            lsm_options(&Args::parse_from(["ycsb", "--compaction-pick", "rr"])).compaction_pick,
            lsm::db::CompactionPick::RoundRobin
        );
    }

    #[test]
    fn score_less_in_flight_reaches_the_engine_options() {
        assert!(lsm_options(&Args::parse_from(["ycsb"])).score_less_in_flight);
        assert_eq!(
            lsm_options(&Args::parse_from(["ycsb"])).score_less_in_flight,
            lsm::Options::default().score_less_in_flight,
            "ycsb's default is the engine's"
        );
        assert!(
            lsm_options(&Args::parse_from(["ycsb", "--score-less-in-flight"])).score_less_in_flight
        );
        assert!(
            !lsm_options(&Args::parse_from(["ycsb", "--no-score-less-in-flight"]))
                .score_less_in_flight
        );
        assert!(Args::try_parse_from([
            "ycsb",
            "--score-less-in-flight",
            "--no-score-less-in-flight"
        ])
        .is_err());
    }

    /// `--existing`: a database loaded and settled once (`--workload load
    /// --keep`), copied, then run on. The row has no load, records the
    /// option the engine ran with, and counts only the run's writes: the
    /// engine's flushed user bytes start at open, so they are the run's.
    #[test]
    fn a_run_on_an_existing_database_counts_the_run_only() {
        let d = tempfile::tempdir().unwrap();
        let base = |extra: &[&str], json: &Path| {
            let mut a: Vec<String> = [
                "ycsb",
                "--engine",
                "lsm",
                "--records",
                "20000",
                "--threads",
                "2",
                "--value-size",
                "100",
                "--memtable-mib",
                "1",
                "--ops",
                "20000",
                "--seed",
                "3",
                "--dir",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect();
            a.push(d.path().to_str().unwrap().into());
            a.push("--json".into());
            a.push(json.to_str().unwrap().into());
            a.extend(extra.iter().map(|s| s.to_string()));
            Args::parse_from(&a)
        };
        let loaded = d.path().join("lsm-load");
        one_workload(&base(&["--keep"], &d.path().join("load.json")), "load", 0);
        assert!(loaded.join("MANIFEST").exists());
        let work = d.path().join("lsm-a");
        std::fs::create_dir_all(&work).unwrap();
        for e in std::fs::read_dir(&loaded).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_file() {
                std::fs::copy(e.path(), work.join(e.file_name())).unwrap();
            }
        }
        let json = d.path().join("run.json");
        let args = base(
            &[
                "--existing",
                "--settle-after-run",
                "--score-less-in-flight",
                "--trace-picks",
            ],
            &json,
        );
        one_workload(&args, "a", 0);
        let r: Value = serde_json::from_str(
            std::fs::read_to_string(&json)
                .unwrap()
                .lines()
                .next()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(r["existing"], true);
        assert!(r["load"].is_null(), "{}", r["load"]);
        assert_eq!(r["score_less_in_flight"], true);
        // Workload A: half the 20,000 operations are updates of 120 bytes.
        let logical = r["run"]["logical_bytes_written_total"].as_u64().unwrap();
        assert!(logical < 20_000 * 120, "{logical}: the load counted");
        assert!(logical > 5_000 * 120, "{logical}");
        // The engine's counters began at open: what it took from clients
        // is the run's writes, not the 20,000 loaded records.
        let user = r["run"]["after_settle"]["engine_stats"]["user_bytes"]
            .as_u64()
            .unwrap();
        assert!(user < 20_000 * 120, "{user}");
        assert!(r["run"]["after_settle"]["engine_stats"]["picks"].is_array());
    }

    /// The first row of a JSON-lines file.
    fn first_row(json: &Path) -> Value {
        let text = std::fs::read_to_string(json).unwrap();
        serde_json::from_str(text.lines().next().unwrap()).unwrap()
    }

    /// The arguments of a small run of this engine under `d` (20,000
    /// records of 100 B, 2 threads, 1 MiB memtables), then `extra`, its row
    /// written to `json`. No `--ops`, so `extra` can bound the run by time.
    fn small(d: &Path, json: &Path, extra: &[&str]) -> Args {
        small_for("lsm", d, json, extra)
    }

    /// `small` for either engine.
    fn small_for(engine: &str, d: &Path, json: &Path, extra: &[&str]) -> Args {
        let mut a = vec![
            "ycsb",
            "--engine",
            engine,
            "--records",
            "20000",
            "--threads",
            "2",
            "--value-size",
            "100",
            "--memtable-mib",
            "1",
            "--seed",
            "3",
            "--dir",
            d.to_str().unwrap(),
            "--json",
            json.to_str().unwrap(),
        ];
        a.extend(extra);
        Args::try_parse_from(&a).unwrap()
    }

    /// A database loaded and settled under `d` by `--workload load --keep`
    /// with `load_extra`, then copied to where an `--existing` run of `wl`
    /// opens it. Returns the load's row.
    fn loaded_for(d: &Path, wl: &str, load_extra: &[&str]) -> Value {
        loaded_for_engine("lsm", d, wl, load_extra)
    }

    /// `loaded_for` for either engine.
    fn loaded_for_engine(engine: &str, d: &Path, wl: &str, load_extra: &[&str]) -> Value {
        let json = d.join("load.json");
        let mut extra = vec!["--keep"];
        extra.extend(load_extra);
        one_workload(&small_for(engine, d, &json, &extra), "load", 0);
        let from = d.join(format!("{engine}-load"));
        let to = d.join(format!("{engine}-{wl}"));
        // The copy must pass for a loaded database of its engine.
        assert_eq!(existing_missing(engine, &from), None);
        std::fs::create_dir_all(&to).unwrap();
        for e in std::fs::read_dir(&from).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_file() {
                std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
            }
        }
        first_row(&json)
    }

    /// Two figures that were computed the same way and went through JSON.
    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-9 * b.abs()
    }

    #[test]
    fn ops_and_run_secs_together_are_refused_and_a_warmup_needs_a_timed_run() {
        let parse = |extra: &[&str]| {
            let mut a = vec!["ycsb"];
            a.extend(extra);
            Args::try_parse_from(a)
        };
        assert!(parse(&["--run-secs", "3"]).is_ok());
        assert!(parse(&["--run-secs", "3", "--warmup-secs", "2"]).is_ok());
        assert!(parse(&["--ops", "5", "--run-secs", "3"]).is_err());
        assert!(parse(&["--warmup-secs", "2"]).is_err());
        assert!(parse(&["--ops", "5", "--warmup-secs", "2"]).is_err());
        assert!(parse(&["--run-secs", "0"]).is_err());
        // Neither flag: the run is bounded by --ops, as before.
        assert_eq!(RunBound::of(&parse(&[]).unwrap()), RunBound::Ops(1_000_000));
        assert_eq!(
            RunBound::of(&parse(&["--ops", "5"]).unwrap()),
            RunBound::Ops(5)
        );
        assert_eq!(
            RunBound::of(&parse(&["--run-secs", "3", "--warmup-secs", "2"]).unwrap()),
            RunBound::Timed {
                warmup: Duration::from_secs(2),
                measure: Duration::from_secs(3)
            }
        );
        assert_eq!(
            RunBound::of(&parse(&["--run-secs", "3"]).unwrap()),
            RunBound::Timed {
                warmup: Duration::ZERO,
                measure: Duration::from_secs(3)
            }
        );
    }

    /// A `Fake` that counts its reads too.
    #[derive(Default)]
    struct Counted {
        fake: Fake,
        gets: AtomicU64,
    }

    impl Store for Counted {
        fn put(&self, k: &[u8], v: &[u8]) {
            self.fake.put(k, v)
        }
        fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
            self.gets.fetch_add(1, Ordering::Relaxed);
            self.fake.get(k)
        }
        fn scan(&self, start: &[u8], n: usize) -> usize {
            self.fake.scan(start, n)
        }
        fn settle(&self) {}
        fn bytes_written(&self) -> Option<u64> {
            None
        }
        fn extra(&self) -> Value {
            Value::Null
        }
    }

    /// Every operation of a run is counted once: a warmup operation in the
    /// warmup's counts and in no histogram, a measured one in the
    /// histograms. The store's own counts of its reads and writes say so
    /// whatever the machine's speed; only "at least one operation in half a
    /// second" leans on time.
    #[test]
    fn a_run_counts_each_operation_in_its_warmup_or_in_its_window() {
        let args = Args::try_parse_from([
            "ycsb",
            "--records",
            "1000",
            "--threads",
            "2",
            "--value-size",
            "40",
        ])
        .unwrap();
        let check = |wl: &str, bound: RunBound| {
            let store = Counted::default();
            let called = Instant::now();
            let out = run_bounded(&store, &args, spec(wl), bound);
            let wall = called.elapsed();
            // The window lies inside the call and starts after the warmup,
            // so a window with the warmup counted into it would not fit.
            if let RunBound::Timed { warmup, .. } = bound {
                assert!(
                    out.elapsed + warmup <= wall,
                    "{wl} {bound:?}: {:?} of {wall:?}",
                    out.elapsed
                );
            }
            let gets = store.gets.load(Ordering::Relaxed);
            let puts = store.fake.arrivals.lock().len() as u64;
            let count = |o: Op| out.hists.per_op[OPS.iter().position(|x| *x == o).unwrap()].len();
            // Workloads A and D: an operation is one read or one write.
            assert_eq!(gets + puts, out.ops + out.warmup_ops, "{wl} {bound:?}");
            assert_eq!(out.hists.all.len(), out.ops, "{wl} {bound:?}");
            assert_eq!(
                count(Op::Read) + count(Op::Update) + count(Op::Insert),
                out.ops,
                "{wl} {bound:?}"
            );
            assert_eq!(
                puts,
                count(Op::Update) + count(Op::Insert) + out.warmup_writes,
                "{wl} {bound:?}"
            );
            assert!(out.warmup_writes <= out.warmup_ops, "{wl} {bound:?}");
            if wl == "d" {
                // Every write of D is an insert, the warmup's included.
                assert_eq!(out.inserted, puts, "{bound:?}");
            } else {
                assert_eq!(out.inserted, 0, "{bound:?}");
            }
            out
        };
        let ms = Duration::from_millis;
        for wl in ["a", "d"] {
            let timed = check(
                wl,
                RunBound::Timed {
                    warmup: ms(500),
                    measure: ms(500),
                },
            );
            assert!(timed.ops > 0, "{wl}");
            assert!(timed.warmup_ops > 0, "{wl}");
            // The window does not end before its time is up.
            assert!(timed.elapsed >= ms(500), "{wl}: {:?}", timed.elapsed);

            let cold = check(
                wl,
                RunBound::Timed {
                    warmup: Duration::ZERO,
                    measure: ms(300),
                },
            );
            assert!(cold.ops > 0, "{wl}");
            assert_eq!((cold.warmup_ops, cold.warmup_writes), (0, 0), "{wl}");
            assert!(cold.elapsed >= ms(300), "{wl}: {:?}", cold.elapsed);

            // Bounded by operations: exactly that many, the odd one too.
            let counted = check(wl, RunBound::Ops(5001));
            assert_eq!((counted.ops, counted.warmup_ops), (5001, 0), "{wl}");
        }
    }

    /// A store whose first read takes 800 ms, and which notes when its
    /// cache counts are zeroed.
    #[derive(Default)]
    struct SlowFirst {
        inner: Counted,
        resets: parking_lot::Mutex<Vec<Instant>>,
    }

    impl Store for SlowFirst {
        fn put(&self, k: &[u8], v: &[u8]) {
            self.inner.put(k, v)
        }
        fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
            let r = self.inner.get(k);
            if self.inner.gets.load(Ordering::Relaxed) == 1 {
                std::thread::sleep(Duration::from_millis(800));
            }
            r
        }
        fn scan(&self, start: &[u8], n: usize) -> usize {
            self.inner.scan(start, n)
        }
        fn settle(&self) {}
        fn bytes_written(&self) -> Option<u64> {
            None
        }
        fn extra(&self) -> Value {
            Value::Null
        }
        fn reset_cache_stats(&self) {
            self.resets.lock().push(Instant::now());
        }
    }

    /// One client thread whose first read starts in the warmup and returns
    /// 300 ms into the window: it is the warmup's, in no histogram. The
    /// cache counts are zeroed once, when the warmup ends, and not at all
    /// by a run that has none.
    #[test]
    fn an_operation_belongs_to_the_phase_it_starts_in() {
        let args = Args::try_parse_from(["ycsb", "--records", "1000", "--threads", "1"]).unwrap();
        let ms = Duration::from_millis;
        let store = SlowFirst::default();
        let called = Instant::now();
        let timed = RunBound::Timed {
            warmup: ms(500),
            measure: ms(600),
        };
        let out = run_bounded(&store, &args, spec("c"), timed);
        assert_eq!(out.warmup_ops, 1);
        assert_eq!(out.hists.all.len(), out.ops);
        assert_eq!(store.inner.gets.load(Ordering::Relaxed), out.ops + 1);
        {
            let resets = store.resets.lock();
            assert_eq!(resets.len(), 1);
            let at = resets[0] - called;
            assert!(at >= ms(500), "{at:?}");
        }
        let cold = RunBound::Timed {
            warmup: Duration::ZERO,
            measure: ms(50),
        };
        for bound in [cold, RunBound::Ops(3)] {
            let store = SlowFirst::default();
            let out = run_bounded(&store, &args, spec("c"), bound);
            assert_eq!(out.warmup_ops, 0, "{bound:?}");
            assert!(store.resets.lock().is_empty(), "{bound:?}");
        }
    }

    /// `--run-secs 1 --warmup-secs 1` on a fresh load. Nothing here is a
    /// rate: the window is a second, and a hosted runner can be several
    /// times slower than a laptop.
    #[test]
    fn a_timed_run_reports_the_operations_of_its_measured_window() {
        let d = tempfile::tempdir().unwrap();
        let json = d.path().join("run.json");
        let args = small(d.path(), &json, &["--run-secs", "1", "--warmup-secs", "1"]);
        one_workload(&args, "a", 0);
        let r = first_row(&json);
        let run = &r["run"];
        let ops = run["ops"].as_u64().unwrap();
        assert!(ops > 0, "{run}");
        assert_eq!(run["warmup_secs"], 1, "{run}");
        let warmup_ops = run["warmup_ops"].as_u64().unwrap();
        assert!(warmup_ops > 0, "{run}");
        // The histograms hold the measured window and nothing else.
        assert_eq!(run["latency"]["count"], ops, "{run}");
        let count = |op: &str| run["per_op"][op]["count"].as_u64().unwrap();
        assert_eq!(count("read") + count("update"), ops, "{run}");
        // The window does not end early, and the rate is the measured
        // operations over the window as it ended.
        let secs = run["secs"].as_f64().unwrap();
        assert!(secs >= 1.0, "{run}");
        assert!(
            close(run["ops_per_sec"].as_f64().unwrap(), ops as f64 / secs),
            "{run}"
        );
        // No number of operations was asked for.
        assert!(r["ops"].is_null(), "{}", r["ops"]);
        assert_eq!(r["run_secs"], 1);
        // What the warmup wrote is in the logical total, as it is in every
        // count of bytes written: the total is the load's, the warmup's and
        // the window's writes at 120 B each, which is what the engine took
        // from its clients.
        let logical = run["logical_bytes_written_total"].as_u64().unwrap();
        assert_eq!(logical, r["engine_stats"]["user_bytes"].as_u64().unwrap());
        let warmup_bytes = logical - (20_000 + count("update")) * 120;
        assert!(
            warmup_bytes > 0 && warmup_bytes % 120 == 0,
            "{warmup_bytes}"
        );
        assert!(warmup_bytes <= warmup_ops * 120, "{warmup_bytes} {run}");
    }

    #[test]
    fn a_run_bounded_by_operations_reports_them_and_no_warmup() {
        let d = tempfile::tempdir().unwrap();
        let json = d.path().join("run.json");
        one_workload(&small(d.path(), &json, &["--ops", "3001"]), "a", 0);
        let r = first_row(&json);
        let run = &r["run"];
        assert_eq!(r["ops"], 3001);
        assert!(r["run_secs"].is_null(), "{}", r["run_secs"]);
        assert_eq!(run["ops"], 3001, "{run}");
        assert_eq!(run["warmup_secs"], 0, "{run}");
        assert_eq!(run["warmup_ops"], 0, "{run}");
        assert_eq!(run["latency"]["count"], 3001, "{run}");
        let secs = run["secs"].as_f64().unwrap();
        assert!(
            close(run["ops_per_sec"].as_f64().unwrap(), 3001.0 / secs),
            "{run}"
        );
        let logical = run["logical_bytes_written_total"].as_u64().unwrap();
        assert_eq!(logical, r["engine_stats"]["user_bytes"].as_u64().unwrap());
    }

    /// The same window on an `--existing` database: the run's row counts
    /// the warmup's writes and the window's, and no load.
    #[test]
    fn a_timed_run_on_an_existing_database_reports_its_window_too() {
        let d = tempfile::tempdir().unwrap();
        loaded_for(d.path(), "b", &[]);
        let json = d.path().join("run.json");
        let extra = ["--existing", "--run-secs", "1", "--warmup-secs", "1"];
        one_workload(&small(d.path(), &json, &extra), "b", 0);
        let r = first_row(&json);
        let run = &r["run"];
        assert_eq!(r["existing"], true);
        assert!(r["ops"].is_null(), "{}", r["ops"]);
        assert_eq!(r["run_secs"], 1);
        let ops = run["ops"].as_u64().unwrap();
        assert!(ops > 0, "{run}");
        assert_eq!(run["warmup_secs"], 1, "{run}");
        assert!(run["warmup_ops"].as_u64().unwrap() > 0, "{run}");
        let secs = run["secs"].as_f64().unwrap();
        assert!(secs >= 1.0, "{run}");
        assert!(
            close(run["ops_per_sec"].as_f64().unwrap(), ops as f64 / secs),
            "{run}"
        );
        let logical = run["logical_bytes_written_total"].as_u64().unwrap();
        // The engine's count began at open, so no load is in either.
        assert_eq!(logical, r["engine_stats"]["user_bytes"].as_u64().unwrap());
        // The window's operations, and only they, have a latency.
        assert_eq!(run["latency"]["count"], ops, "{run}");
        assert!(run["latency"]["p99_us"].as_f64().unwrap() > 0.0, "{run}");
    }

    /// Whether a percentile of a row (microseconds) is the upper edge of
    /// its histogram bucket, as `pct` reports every percentile.
    fn is_upper_edge(us: &Value) -> bool {
        let ns = (us.as_f64().unwrap() * 1000.0).round() as u64;
        ns > 0 && Hists::new().all.highest_equivalent(ns) == ns
    }

    /// An `--existing` row has what a fresh-load row has for its run: the
    /// latency of every operation, of each kind of operation, and the
    /// directory's files.
    #[test]
    fn a_run_on_an_existing_database_has_its_latencies_and_its_files() {
        let d = tempfile::tempdir().unwrap();
        loaded_for(d.path(), "a", &[]);
        let json = d.path().join("run.json");
        let extra = ["--existing", "--ops", "20001"];
        one_workload(&small(d.path(), &json, &extra), "a", 0);
        let r = first_row(&json);
        let run = &r["run"];
        assert_eq!(r["existing"], true);
        assert_eq!(run["latency"]["count"], 20001, "{run}");
        let per_op = run["per_op"].as_object().unwrap();
        // Workload A reads and updates, and nothing else.
        assert_eq!(
            per_op.keys().collect::<Vec<_>>(),
            ["read", "update"],
            "{run}"
        );
        let count = |op: &str| per_op[op]["count"].as_u64().unwrap();
        assert_eq!(count("read") + count("update"), 20001, "{run}");
        assert!(count("read") > 5000 && count("update") > 5000, "{run}");
        // Each percentile is a bucket's upper edge, as in every other row.
        for h in [&run["latency"], &per_op["read"], &per_op["update"]] {
            for p in ["p50_us", "p90_us", "p99_us", "p999_us"] {
                assert!(is_upper_edge(&h[p]), "{p}: {h}");
            }
            assert!(
                h["p50_us"].as_f64().unwrap() <= h["p99_us"].as_f64().unwrap(),
                "{h}"
            );
        }
        assert!(
            run["dir_files"]["sst"]["files"].as_u64().unwrap() >= 1,
            "{run}"
        );
        // The fields the row had before are still there.
        assert!(run["write_amplification"].is_number(), "{run}");
        assert!(r["load"].is_null());
    }

    /// `--workload load --load-order sorted --keep`: the row says which
    /// order the load wrote in, the default order says so too, and the
    /// sorted load's database holds every record with its own value.
    #[test]
    fn a_load_records_its_order_and_a_sorted_load_holds_every_record() {
        let d = tempfile::tempdir().unwrap();
        let row = loaded_for(d.path(), "c", &["--load-order", "sorted"]);
        assert_eq!(row["workload"], "load");
        assert_eq!(row["load"]["order"], "sorted", "{}", row["load"]);
        assert!(
            row["load"]["order_prep_secs"].as_f64().unwrap() >= 0.0,
            "{}",
            row["load"]
        );
        assert_eq!(row["load"]["latency"]["count"], 20000);
        // The kept database, opened again: 20,000 rows, and the sampled
        // records read back by their hashed keys with their own values.
        let json = d.path().join("unused.json");
        let args = small(d.path(), &json, &[]);
        let store = open_store("lsm", &d.path().join("lsm-load"), &args);
        assert_eq!(read_back(&*store, 20000, 100, false), Ok((20000, 1000)));
        drop(store);
        // An --existing run opens the copy as it opens any loaded database.
        let run_json = d.path().join("run.json");
        let extra = ["--existing", "--ops", "2000"];
        one_workload(&small(d.path(), &run_json, &extra), "c", 0);
        assert_eq!(first_row(&run_json)["run"]["ops"], 2000);

        // The default: the order every load before the flag had.
        let d = tempfile::tempdir().unwrap();
        let row = loaded_for(d.path(), "c", &[]);
        assert_eq!(row["load"]["order"], "random", "{}", row["load"]);
        assert!(row["load"]["order_prep_secs"].is_null(), "{}", row["load"]);
        // A run's row records its load's order as well.
        let json = d.path().join("a.json");
        one_workload(&small(d.path(), &json, &["--ops", "100"]), "a", 0);
        assert_eq!(first_row(&json)["load"]["order"], "random");
    }

    #[test]
    fn a_load_order_is_random_or_sorted_and_sorted_is_for_a_load_phase() {
        let parse = |extra: &[&str]| {
            let mut a = vec!["ycsb"];
            a.extend(extra);
            Args::try_parse_from(a)
        };
        assert_eq!(parse(&[]).unwrap().load_order, "random");
        assert_eq!(
            parse(&["--load-order", "random"]).unwrap().load_order,
            "random"
        );
        let sorted = parse(&["--load-order", "sorted"]).unwrap();
        assert_eq!(sorted.load_order, "sorted");
        assert!(parse(&["--load-order", "backwards"]).is_err());

        // Every workload with a hashed-key load phase takes it.
        let hashed = ["load", "a", "b", "c", "d", "e", "f", "scan1m"];
        assert_eq!(load_order_misuse(&sorted, &hashed), None);
        // A fill's order is its name, and an --existing run loads nothing.
        let fill = load_order_misuse(&sorted, &["load", "fillrandom"]).unwrap();
        assert!(fill.contains("fillrandom"), "{fill}");
        assert!(load_order_misuse(&sorted, &["fillseq"]).is_some());
        let existing = parse(&["--load-order", "sorted", "--existing"]).unwrap();
        let why = load_order_misuse(&existing, &["a"]).unwrap();
        assert!(why.contains("--existing"), "{why}");
        // The default order is never refused.
        let default = parse(&["--existing"]).unwrap();
        assert_eq!(load_order_misuse(&default, &["a", "fillseq"]), None);
    }

    /// The sorted load with a store that keeps the order of arrival.
    #[test]
    fn a_sorted_load_writes_the_hashed_keys_in_ascending_key_order() {
        let n = 80_000u64;
        let args = |threads: &str| {
            Args::try_parse_from([
                "ycsb",
                "--records",
                "80000",
                "--threads",
                threads,
                "--value-size",
                "40",
            ])
            .unwrap()
        };
        // The list: every id once, each beside its key's hash, and the
        // keys strictly ascending as the engines compare them (bytes).
        let list = sorted_ids(n);
        assert_eq!(list.len() as u64, n);
        let ids: std::collections::BTreeSet<u64> = list.iter().map(|e| e.1).collect();
        assert_eq!(ids.len() as u64, n);
        assert_eq!(ids.last(), Some(&(n - 1)));
        assert!(list.iter().all(|&(h, id)| h == fnv64(id)));
        assert!(list.windows(2).all(|w| make_key(w[0].1) < make_key(w[1].1)));

        // One thread: the keys arrive in exactly that order.
        let one = Fake::default();
        let (_, h, _) = load_in(&one, &args("1"), LoadPlan::Sorted(&list));
        assert_eq!(h.all.len(), n);
        let expected: Vec<Vec<u8>> = list.iter().map(|e| make_key(e.1).to_vec()).collect();
        assert!(*one.arrivals.lock() == expected);

        // The flag picks the order: the load phase with `--load-order
        // sorted` writes exactly the list's order on one thread, and with
        // the default it does not.
        let flagged = |order: &str| {
            let mut a = args("1");
            a.load_order = order.into();
            let f = Fake::default();
            let (_, h, prep, _) = load_phase(&f, &a);
            assert_eq!(h.all.len(), n, "{order}");
            (f, prep)
        };
        let (f, prep) = flagged("sorted");
        assert!(*f.arrivals.lock() == expected);
        assert!(prep.is_some());
        let (f, prep) = flagged("random");
        assert!(late_arrivals(&f) * 2 > n as usize);
        assert_eq!(prep, None);

        // Eight threads: the same keys as the default load writes, each
        // with its own record's value.
        let sorted = Fake::default();
        let (_, h, clients) = load_in(&sorted, &args("8"), LoadPlan::Sorted(&list));
        assert_eq!(h.all.len(), n);
        client_ids_are_the_load_threads(&clients, 8);
        let random = Fake::default();
        load(&random, &args("8"), false);
        assert!(sorted.map.lock().keys().eq(random.map.lock().keys()));
        assert_eq!(sorted.arrivals.lock().len() as u64, n);
        assert_eq!(read_back(&sorted, n, 40, false), Ok((n, 1000)));
        // They arrive nearly in key order: a writer that took its place
        // and then waited is behind by about the writes in flight, as in
        // fillseq, and not by the tens of thousands a random order gives.
        let place = |k: &[u8]| {
            let h = u64::from_str_radix(std::str::from_utf8(&k[4..]).unwrap(), 16).unwrap();
            list.binary_search_by_key(&h, |e| e.0).unwrap() as u64
        };
        let lag_p99 = |f: &Fake| {
            let mut max = 0u64;
            let mut lags: Vec<u64> = f
                .arrivals
                .lock()
                .iter()
                .map(|k| {
                    let p = place(k);
                    max = max.max(p);
                    max - p
                })
                .collect();
            lags.sort_unstable();
            lags[lags.len() * 99 / 100]
        };
        let (s, r) = (lag_p99(&sorted), lag_p99(&random));
        assert!(
            s <= 1000,
            "sorted: 99% of keys arrive within {s} places of the largest"
        );
        assert!(r > 10_000, "random: {r}");
    }

    /// The `os` block of a row whose measured phase is `phase`: on Linux
    /// the process's cgroup, the storage bytes and page faults of the
    /// phase, and the process's totals; elsewhere the same fields, null,
    /// and `supported` false.
    fn check_os_block(row: &Value, phase: &str) {
        let os = &row["os"];
        let keys = |v: &Value| -> Vec<String> { v.as_object().unwrap().keys().cloned().collect() };
        let sorted = |mut k: Vec<String>| {
            k.sort();
            k
        };
        assert_eq!(
            sorted(keys(os)),
            [
                "cgroup",
                "io_total",
                "platform",
                "ru_majflt",
                "ru_maxrss_kib",
                "ru_minflt",
                "supported",
                "window"
            ],
            "{os}"
        );
        assert_eq!(
            sorted(keys(&os["cgroup"])),
            ["memory_max", "memory_swap_max", "path"],
            "{os}"
        );
        assert_eq!(
            sorted(keys(&os["window"])),
            [
                "phase",
                "read_bytes",
                "ru_majflt",
                "ru_minflt",
                "write_bytes"
            ],
            "{os}"
        );
        assert_eq!(
            sorted(keys(&os["io_total"])),
            ["read_bytes", "write_bytes"],
            "{os}"
        );
        assert_eq!(os["window"]["phase"], phase, "{os}");
        assert_eq!(os["platform"], std::env::consts::OS, "{os}");
        let counters = [
            &os["window"]["read_bytes"],
            &os["window"]["write_bytes"],
            &os["window"]["ru_majflt"],
            &os["window"]["ru_minflt"],
            &os["io_total"]["read_bytes"],
            &os["io_total"]["write_bytes"],
            &os["ru_maxrss_kib"],
            &os["ru_majflt"],
            &os["ru_minflt"],
        ];
        if cfg!(target_os = "linux") {
            assert_eq!(os["supported"], true, "{os}");
            assert!(
                os["cgroup"]["path"].as_str().unwrap().starts_with('/'),
                "{os}"
            );
            // A byte count, "max" for no limit, or null where the cgroup
            // has no such file (the root).
            for k in ["memory_max", "memory_swap_max"] {
                let v = &os["cgroup"][k];
                assert!(v.is_u64() || v == "max" || v.is_null(), "{os}");
            }
            assert!(counters.iter().all(|c| c.is_u64()), "{os}");
            // This process is larger than 1 MiB and has faulted pages in.
            assert!(os["ru_maxrss_kib"].as_u64().unwrap() > 1024, "{os}");
            assert!(os["ru_minflt"].as_u64().unwrap() > 0, "{os}");
        } else {
            assert_eq!(os["supported"], false, "{os}");
            assert!(counters.iter().all(|c| c.is_null()), "{os}");
            assert!(
                os["cgroup"]
                    .as_object()
                    .unwrap()
                    .values()
                    .all(|v| v.is_null()),
                "{os}"
            );
        }
    }

    #[test]
    fn the_cgroup_and_io_files_are_read_as_linux_writes_them() {
        assert_eq!(
            cgroup_v2_path("0::/user.slice/user-1001.slice/run-u7.scope\n"),
            Some("/user.slice/user-1001.slice/run-u7.scope")
        );
        // Version 1 hierarchies beside the version 2 one.
        let hybrid = "12:memory:/user.slice\n1:name=systemd:/a.scope\n0::/b.scope\n";
        assert_eq!(cgroup_v2_path(hybrid), Some("/b.scope"));
        assert_eq!(cgroup_v2_path("0::/\n"), Some("/"));
        assert_eq!(cgroup_v2_path("12:memory:/user.slice\n"), None);
        assert_eq!(cgroup_v2_path("10::/not-the-v2-line\n"), None);
        assert_eq!(cgroup_v2_path(""), None);

        assert_eq!(
            cgroup_file("/a/b.scope", "memory.max"),
            Path::new("/sys/fs/cgroup/a/b.scope/memory.max")
        );
        assert_eq!(
            cgroup_file("/", "memory.swap.max"),
            Path::new("/sys/fs/cgroup/memory.swap.max")
        );

        assert_eq!(cgroup_limit("1073741824\n"), json!(1_073_741_824u64));
        assert_eq!(cgroup_limit("0\n"), json!(0));
        assert_eq!(cgroup_limit("max\n"), json!("max"));
        assert_eq!(cgroup_limit("lots\n"), Value::Null);
        assert_eq!(cgroup_limit(""), Value::Null);

        // The two fields sit among others, one of them a longer name that
        // ends the same way.
        let io = "rchar: 4292\nwchar: 99\nsyscr: 13\nsyscw: 2\nread_bytes: 8192\n\
                  write_bytes: 4096\ncancelled_write_bytes: 77\n";
        assert_eq!(proc_io_bytes(io), Some((8192, 4096)));
        assert_eq!(proc_io_bytes("rchar: 1\nwchar: 2\n"), None);
        assert_eq!(proc_io_bytes("read_bytes: 5\n"), None);
        assert_eq!(proc_io_bytes("read_bytes: 5\nwrite_bytes: many\n"), None);
    }

    #[test]
    fn the_os_block_is_the_difference_of_two_readings_and_null_without_them() {
        let a = OsReading {
            io: Some((100, 1000)),
            ru: Some((5000, 7, 300)),
        };
        let b = OsReading {
            io: Some((164, 5096)),
            ru: Some((9000, 9, 450)),
        };
        let now = OsReading {
            io: Some((200, 6000)),
            ru: Some((9500, 10, 500)),
        };
        let cgroup = json!({ "path": "/x.scope", "memory_max": 1 << 30, "memory_swap_max": 0 });
        assert_eq!(
            os_block_from(true, cgroup.clone(), "run", (a, b), now),
            json!({
                "platform": std::env::consts::OS,
                "supported": true,
                "cgroup": cgroup,
                "window": {
                    "phase": "run",
                    "read_bytes": 64,
                    "write_bytes": 4096,
                    "ru_majflt": 2,
                    "ru_minflt": 150,
                },
                "io_total": { "read_bytes": 200, "write_bytes": 6000 },
                "ru_maxrss_kib": 9500,
                "ru_majflt": 10,
                "ru_minflt": 500,
            })
        );
        // A missing reading makes its differences null, not zero and not
        // the other reading.
        let none = OsReading::default();
        for window in [(none, b), (a, none), (none, none)] {
            let os = os_block_from(false, Value::Null, "load", window, none);
            assert_eq!(
                os,
                json!({
                    "platform": std::env::consts::OS,
                    "supported": false,
                    "cgroup": null,
                    "window": {
                        "phase": "load",
                        "read_bytes": null,
                        "write_bytes": null,
                        "ru_majflt": null,
                        "ru_minflt": null,
                    },
                    "io_total": { "read_bytes": null, "write_bytes": null },
                    "ru_maxrss_kib": null,
                    "ru_majflt": null,
                    "ru_minflt": null,
                })
            );
        }
    }

    #[test]
    fn a_reading_has_the_processes_counters_on_linux_and_nothing_elsewhere() {
        // getrusage itself answers wherever this builds: a peak size above
        // 1,024 in either unit (KiB on Linux, bytes on macOS), and faults.
        let (maxrss, _, minflt) = rusage_self().unwrap();
        assert!(maxrss > 1024, "{maxrss}");
        assert!(minflt > 0);
        let r = os_reading();
        if cfg!(target_os = "linux") {
            assert!(r.io.is_some(), "{r:?}");
            assert!(r.ru.unwrap().0 > 1024, "{r:?}");
            let later = os_reading();
            assert!(later.io.unwrap().1 >= r.io.unwrap().1, "{r:?} {later:?}");
            assert!(later.ru.unwrap().2 >= r.ru.unwrap().2, "{r:?} {later:?}");
        } else {
            assert_eq!(r, OsReading::default());
        }
    }

    /// When a run takes its two readings, seen through a reading that
    /// reports the writes the store has had so far as its `write_bytes`.
    #[test]
    fn a_runs_os_window_opens_after_the_warmup_and_closes_after_the_last_operation() {
        let args = Args::try_parse_from([
            "ycsb",
            "--records",
            "1000",
            "--threads",
            "2",
            "--value-size",
            "40",
        ])
        .unwrap();
        let window = |bound: RunBound| {
            let store = Counted::default();
            let puts = || store.fake.arrivals.lock().len() as u64;
            let reading = || OsReading {
                io: Some((0, puts())),
                ru: None,
            };
            let out = run_with(&store, &args, spec("a"), bound, &reading);
            let (a, b) = out.os_window;
            // Closed after the last operation: every write is in.
            assert_eq!(b.io, Some((0, puts())), "{bound:?}");
            (a.io.unwrap().1, out)
        };
        let ms = Duration::from_millis;
        // No warmup: opened before any operation.
        assert_eq!(window(RunBound::Ops(5001)).0, 0);
        let cold = RunBound::Timed {
            warmup: Duration::ZERO,
            measure: ms(300),
        };
        assert_eq!(window(cold).0, 0);
        // A warmup: opened at its end. A thread has at most one warmup
        // operation still to finish then (the one it started before the
        // end), so all but two of the warmup's writes are before the
        // opening, however late the opening is.
        let warm = RunBound::Timed {
            warmup: ms(500),
            measure: ms(300),
        };
        let (at_open, out) = window(warm);
        assert!(out.warmup_writes > 2, "{}", out.warmup_writes);
        assert!(
            at_open + 2 >= out.warmup_writes,
            "{at_open} {}",
            out.warmup_writes
        );
    }

    /// Every kind of row has the block, over its own measured phase.
    #[test]
    fn every_row_has_an_os_block_over_its_measured_phase() {
        let d = tempfile::tempdir().unwrap();
        let json = d.path().join("a.json");
        one_workload(&small(d.path(), &json, &["--ops", "2000"]), "a", 0);
        check_os_block(&first_row(&json), "run");

        let json = d.path().join("scan.json");
        one_workload(&small(d.path(), &json, &[]), "scan1m", 0);
        check_os_block(&first_row(&json), "scan");

        check_os_block(&loaded_for(d.path(), "b", &[]), "load");
        let json = d.path().join("b.json");
        let extra = ["--existing", "--run-secs", "1", "--warmup-secs", "1"];
        one_workload(&small(d.path(), &json, &extra), "b", 0);
        check_os_block(&first_row(&json), "run");

        let fill = fill_row("lsm", &[]);
        check_os_block(&fill, "load");
        if cfg!(target_os = "linux") {
            // The load wrote every record to the log at least: 40,000
            // records of 120 B. Linux counts a write when its page is
            // dirtied, so the load's window holds them.
            let written = fill["os"]["window"]["write_bytes"].as_u64().unwrap();
            assert!(written >= 40_000 * 120, "{}", fill["os"]);
        }
    }

    /// The arguments of an `--existing` run of workload A for `engine`
    /// under `d`.
    fn existing_args(engine: &str, d: &Path) -> Args {
        let dir = d.to_str().unwrap();
        let a = [
            "ycsb",
            "--engine",
            engine,
            "--existing",
            "--records",
            "1000",
            "--ops",
            "10",
            "--threads",
            "1",
            "--dir",
            dir,
        ];
        Args::try_parse_from(a).unwrap()
    }

    /// RocksDB opens with `create_if_missing`, so an `--existing` run must
    /// refuse a directory with no database in it before anything is
    /// opened, with the feature or without. Here the directory is there
    /// and empty.
    #[test]
    #[should_panic(expected = "--existing: no loaded database at")]
    fn an_existing_run_of_rocksdb_refuses_a_directory_with_no_database() {
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(d.path().join("rocksdb-a")).unwrap();
        one_workload(&existing_args("rocksdb", d.path()), "a", 0);
    }

    /// This engine's refusal, as it was: the same words, and no directory
    /// is made.
    #[test]
    #[should_panic(expected = "--existing: no loaded database at")]
    fn an_existing_run_of_this_engine_refuses_a_missing_database() {
        let d = tempfile::tempdir().unwrap();
        one_workload(&existing_args("lsm", d.path()), "a", 0);
    }

    /// The check reads the directory and opens nothing, so it is the same
    /// with the RocksDB feature and without it.
    #[test]
    fn an_existing_run_needs_its_engines_database_in_the_directory() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("db");
        let shown = path.display().to_string();
        for (engine, marker, other) in [
            ("lsm", "MANIFEST", "CURRENT"),
            ("rocksdb", "CURRENT", "MANIFEST"),
        ] {
            let _ = std::fs::remove_dir_all(&path);
            // No directory, an empty one, and one holding only the other
            // engine's file: no database of this engine.
            let missing = existing_missing(engine, &path).unwrap();
            assert!(
                missing.starts_with(&format!("--existing: no loaded database at {shown}")),
                "{missing}"
            );
            std::fs::create_dir_all(&path).unwrap();
            assert_eq!(existing_missing(engine, &path), Some(missing.clone()));
            std::fs::write(path.join(other), b"x").unwrap();
            assert_eq!(existing_missing(engine, &path), Some(missing.clone()));
            assert!(!path.join(marker).exists(), "the check made {marker}");
            // The engine's own file: a database was loaded here.
            std::fs::write(path.join(marker), b"x").unwrap();
            assert_eq!(existing_missing(engine, &path), None, "{engine}");
        }
        // This engine's message is the one it always gave; RocksDB's names
        // the file it looked for.
        let gone = d.path().join("gone");
        assert_eq!(
            existing_missing("lsm", &gone).unwrap(),
            format!("--existing: no loaded database at {}", gone.display())
        );
        assert_eq!(
            existing_missing("rocksdb", &gone).unwrap(),
            format!(
                "--existing: no loaded database at {} (no CURRENT file)",
                gone.display()
            )
        );
        // An engine the bench does not know is refused where it is opened.
        assert_eq!(existing_missing("other", &gone), None);

        // What `main` asks before each run: the workload's own directory,
        // only with --existing, and never for a fill, which loads afresh.
        for engine in ["lsm", "rocksdb"] {
            let args = existing_args(engine, d.path());
            let at = d.path().join(format!("{engine}-a"));
            assert_eq!(db_path(&args, "a"), at);
            assert_eq!(
                existing_misuse(&args, "a"),
                existing_missing(engine, &at),
                "{engine}"
            );
            assert!(existing_misuse(&args, "a").is_some(), "{engine}");
            assert_eq!(existing_misuse(&args, "fillseq"), None, "{engine}");
            let mut fresh = args.clone();
            fresh.existing = false;
            assert_eq!(existing_misuse(&fresh, "a"), None, "{engine}");
        }
    }

    /// A row of an `--existing` run names the settings a fresh row names:
    /// RocksDB's statistics level (null for this engine, as in a fresh
    /// row) and the memtable and block cache sizes, which both kinds of
    /// row record for both engines.
    #[test]
    fn an_existing_row_records_the_settings_a_fresh_row_does() {
        let d = tempfile::tempdir().unwrap();
        loaded_for(d.path(), "a", &[]);
        let json = d.path().join("run.json");
        let extra = ["--existing", "--ops", "2000", "--cache-mib", "8"];
        one_workload(&small(d.path(), &json, &extra), "a", 0);
        let existing = first_row(&json);
        let json = d.path().join("fresh.json");
        one_workload(&small(d.path(), &json, &["--ops", "100"]), "a", 0);
        let fresh = first_row(&json);
        for (r, cache_mib) in [(&existing, 8), (&fresh, 256)] {
            // The key is there, and null for this engine.
            assert_eq!(r.get("rocksdb_stats"), Some(&Value::Null), "{r}");
            assert_eq!(r["memtable_mib"], 1, "{r}");
            assert_eq!(r["cache_mib"], cache_mib, "{r}");
        }
        assert_eq!(existing["existing"], true);
        assert!(fresh.get("existing").is_none());
    }

    /// The same for RocksDB, where the level is a value: a database
    /// loaded and kept, copied, and run on with `--existing`.
    #[cfg(feature = "rocksdb-bench")]
    #[test]
    fn a_rocksdb_row_of_an_existing_run_records_its_statistics_level() {
        for level in ["off", "on"] {
            let d = tempfile::tempdir().unwrap();
            let stats = ["--rocksdb-stats", level];
            loaded_for_engine("rocksdb", d.path(), "a", &stats);
            let json = d.path().join("run.json");
            let extra = ["--existing", "--ops", "2000", "--rocksdb-stats", level];
            one_workload(&small_for("rocksdb", d.path(), &json, &extra), "a", 0);
            let r = first_row(&json);
            assert_eq!(r["existing"], true, "{level}");
            assert_eq!(r["rocksdb_stats"], level, "{r}");
            assert_eq!(r["memtable_mib"], 1, "{r}");
            assert_eq!(r["cache_mib"], 256, "{r}");
            assert_eq!(r["run"]["ops"], 2000, "{r}");
        }
    }

    #[test]
    fn a_rocksdb_tuning_is_refused_where_no_row_would_record_it() {
        let parse =
            |e: &str, t: &str| Args::parse_from(["ycsb", "--engine", e, "--rocksdb-tuning", t]);
        let t2 = parse("rocksdb", "t2");
        assert_eq!(tuning_misuse(&t2, &["fillseq", "fillrandom"]), None);
        assert_eq!(
            tuning_misuse(&t2, &["fillrandom", "a"]).unwrap(),
            "--rocksdb-tuning is for fillseq and fillrandom, not a"
        );
        assert_eq!(
            tuning_misuse(&parse("lsm", "t2"), &["fillrandom"]).unwrap(),
            "--rocksdb-tuning is for --engine rocksdb"
        );
        assert_eq!(tuning_misuse(&parse("lsm", "off"), &["a"]), None);
        assert_eq!(Args::parse_from(["ycsb"]).rocksdb_tuning, "off");
        let lifted = Args::parse_from(["ycsb", "--lift-stall-limits"]);
        assert_eq!(tuning_misuse(&lifted, &["fillrandom"]), None);
        assert_eq!(
            tuning_misuse(&lifted, &["a"]).unwrap(),
            "--lift-stall-limits is for fillseq and fillrandom, not a"
        );
    }

    /// `--lift-stall-limits` takes this engine's two L0 triggers away and
    /// leaves compaction itself alone.
    #[test]
    fn lifted_stall_limits_leave_compaction_on() {
        let (d, l) = (
            lsm_options(&Args::parse_from(["ycsb"])),
            lsm_options(&Args::parse_from(["ycsb", "--lift-stall-limits"])),
        );
        assert_eq!((d.l0_slowdown_trigger, d.l0_stop_trigger), (20, 36));
        assert_eq!(
            (l.l0_slowdown_trigger, l.l0_stop_trigger),
            (usize::MAX, usize::MAX)
        );
        assert_eq!(l.l0_compaction_trigger, d.l0_compaction_trigger);
        assert!(!l.disable_auto_compaction);
    }

    #[test]
    fn sync_is_off_by_default_and_the_flag_makes_every_group_fsync() {
        assert_eq!(
            lsm_options(&Args::parse_from(["ycsb"])).sync,
            lsm::SyncPolicy::Never
        );
        assert_eq!(
            lsm_options(&Args::parse_from(["ycsb", "--sync"])).sync,
            lsm::SyncPolicy::Always
        );
    }

    /// The fill test above never makes 20 L0 files, so the slowdown and the
    /// stop are checked on the options themselves.
    #[test]
    fn no_compaction_turns_off_the_l0_slowdown_and_stop_too() {
        let d = lsm::Options::default();
        let on = lsm_options(&Args::parse_from(["ycsb"]));
        assert_eq!(
            (
                on.l0_compaction_trigger,
                on.l0_slowdown_trigger,
                on.l0_stop_trigger
            ),
            (
                d.l0_compaction_trigger,
                d.l0_slowdown_trigger,
                d.l0_stop_trigger
            )
        );
        assert_eq!(
            (
                d.l0_compaction_trigger,
                d.l0_slowdown_trigger,
                d.l0_stop_trigger
            ),
            (4, 20, 36)
        );
        let off = lsm_options(&Args::parse_from(["ycsb", "--no-compaction"]));
        assert_eq!(
            (
                off.l0_compaction_trigger,
                off.l0_slowdown_trigger,
                off.l0_stop_trigger
            ),
            (usize::MAX, usize::MAX, usize::MAX)
        );
        // Nothing else moves with the flag.
        assert_eq!(off.memtable_size, on.memtable_size);
        assert_eq!(off.max_immutable_memtables, on.max_immutable_memtables);
    }

    #[test]
    fn no_compaction_is_refused_for_a_workload_that_is_not_a_fill() {
        let on = Args::parse_from(["ycsb", "--no-compaction"]);
        assert_eq!(no_compaction_misuse(&on, &["fillseq", "fillrandom"]), None);
        assert_eq!(no_compaction_misuse(&on, &["fillrandom", "a"]), Some("a"));
        let off = Args::parse_from(["ycsb"]);
        assert_eq!(no_compaction_misuse(&off, &["a"]), None);
    }

    #[test]
    fn a_run_settled_after_measuring_keeps_the_end_of_run_figures_and_adds_the_settled_ones() {
        let dir = tempfile::tempdir().unwrap();
        let json = dir.path().join("rows.jsonl");
        let common = [
            "ycsb",
            "--engine",
            "lsm",
            "--records",
            "3000",
            "--ops",
            "3000",
            "--threads",
            "2",
            "--value-size",
            "100",
            "--memtable-mib",
            "1",
        ];
        let mut with = common.to_vec();
        with.extend(["--settle-after-run", "--dir"]);
        let d = dir.path().join("w");
        let j = json.to_str().unwrap();
        with.extend([d.to_str().unwrap(), "--json", j]);
        one_workload(&Args::parse_from(&with), "a", 0);
        let mut without = common.to_vec();
        without.extend(["--dir", d.to_str().unwrap(), "--json", j]);
        one_workload(&Args::parse_from(&without), "a", 1);
        let rows: Vec<Value> = std::fs::read_to_string(&json)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let (r, plain) = (&rows[0]["run"], &rows[1]["run"]);
        let s = &r["after_settle"];
        assert!(r["dir_files"]["sst"]["files"].as_u64().unwrap() >= 1, "{r}");
        assert!(s["dir_files"]["sst"]["bytes"].as_u64().is_some(), "{s}");
        // Settling flushes, so the engine's count can only grow.
        assert!(
            s["bytes_written_total"].as_u64().unwrap()
                >= r["bytes_written_total"].as_u64().unwrap(),
            "{s} {r}"
        );
        assert!(s["engine_stats"]["levels"].is_array(), "{s}");
        assert!(rows[0]["engine_stats"]["levels"].is_array());
        assert!(plain.get("after_settle").is_none(), "{plain}");
        assert!(plain["dir_files"].is_object(), "{plain}");
    }

    #[test]
    fn sequential_keys_sort_in_id_order() {
        let ids = [0u64, 1, 15, 16, 255, 256, 1 << 32, u64::MAX];
        for w in ids.windows(2) {
            assert!(
                make_seq_key(w[0]) < make_seq_key(w[1]),
                "{} vs {}",
                w[0],
                w[1]
            );
        }
        assert_eq!(&make_seq_key(0x1f), b"user000000000000001f");
        // src/bin/membench.rs copies the key functions and pins the same.
        assert_eq!(&make_key(0), b"usera8c7f832281a39c5");
        assert_eq!(&make_key(12345), b"usere71eb185e2edcc4c");
    }

    /// An in-memory store whose reads can be made to go wrong.
    #[derive(Default)]
    struct Fake {
        map: parking_lot::Mutex<std::collections::BTreeMap<Vec<u8>, Vec<u8>>>,
        arrivals: parking_lot::Mutex<Vec<Vec<u8>>>,
    }

    impl Store for Fake {
        fn put(&self, k: &[u8], v: &[u8]) {
            let mut map = self.map.lock();
            self.arrivals.lock().push(k.to_vec());
            map.insert(k.to_vec(), v.to_vec());
        }
        fn get(&self, k: &[u8]) -> Option<Vec<u8>> {
            self.map.lock().get(k).cloned()
        }
        fn scan(&self, start: &[u8], n: usize) -> usize {
            self.map.lock().range(start.to_vec()..).take(n).count()
        }
        fn settle(&self) {}
        fn bytes_written(&self) -> Option<u64> {
            None
        }
        fn extra(&self) -> Value {
            Value::Null
        }
    }

    fn filled(records: u64, seq: bool) -> Fake {
        let f = Fake::default();
        let mut rng = StdRng::seed_from_u64(3);
        let mut v = vec![0u8; 40];
        for id in 0..records {
            load_value(&mut rng, id, &mut v);
            let k = if seq { make_seq_key(id) } else { make_key(id) };
            f.put(&k, &v);
        }
        f
    }

    #[test]
    fn read_back_passes_an_intact_store_and_fails_a_wrong_one() {
        for seq in [false, true] {
            let key = |id| if seq { make_seq_key(id) } else { make_key(id) };
            assert_eq!(
                read_back(&filled(2000, seq), 2000, 40, seq),
                Ok((2000, 1000))
            );

            let lost = filled(2000, seq);
            lost.map.lock().remove(&key(1998).to_vec());
            assert!(read_back(&lost, 2000, 40, seq)
                .unwrap_err()
                .contains("scan found 1999"));

            let extra = filled(2000, seq);
            extra.put(b"user~", &[0u8; 40]);
            assert!(read_back(&extra, 2000, 40, seq)
                .unwrap_err()
                .contains("scan found 2001"));

            // Record 2's value swapped for record 4's (both are sampled):
            // the count is right and the length is right.
            let swapped = filled(2000, seq);
            let four = swapped.get(&key(4)).unwrap();
            swapped.put(&key(2), &four);
            assert!(read_back(&swapped, 2000, 40, seq)
                .unwrap_err()
                .contains("record 2 read back a wrong value"));

            let flipped = filled(2000, seq);
            let mut v = flipped.get(&key(6)).unwrap();
            v[30] ^= 0x40;
            flipped.put(&key(6), &v);
            assert!(read_back(&flipped, 2000, 40, seq)
                .unwrap_err()
                .contains("record 6 read back a wrong value"));

            // A missing sampled key, with an extra row keeping the count.
            let moved = filled(2000, seq);
            let v = moved.map.lock().remove(&key(8).to_vec()).unwrap();
            moved.put(b"user~", &v);
            assert!(read_back(&moved, 2000, 40, seq)
                .unwrap_err()
                .contains("record 8 is missing"));

            assert!(read_back(&filled(2000, seq), 2000, 41, seq)
                .unwrap_err()
                .contains("record 0 read back a wrong value"));
        }
    }

    /// Arrivals below the largest key already written.
    fn late_arrivals(f: &Fake) -> usize {
        let mut max: Option<Vec<u8>> = None;
        let mut late = 0;
        for k in f.arrivals.lock().iter() {
            if max.as_ref().is_some_and(|m| k < m) {
                late += 1;
            } else {
                max = Some(k.clone());
            }
        }
        late
    }

    /// A load reports one id per client thread, each a different thread
    /// and none the caller's, where the platform has thread ids to read
    /// (Linux); elsewhere it reports none.
    fn client_ids_are_the_load_threads(clients: &[u64], threads: usize) {
        let Some(me) = current_tid() else {
            assert!(clients.is_empty(), "{clients:?}");
            return;
        };
        let distinct: std::collections::BTreeSet<u64> = clients.iter().copied().collect();
        assert_eq!(
            (clients.len(), distinct.len()),
            (threads, threads),
            "{clients:?}"
        );
        assert!(!distinct.contains(&me), "{clients:?} holds the caller {me}");
    }

    #[test]
    fn fillseq_keys_reach_the_store_nearly_in_order_and_fillrandom_keys_do_not() {
        let n = 80_000u64;
        let args = Args::parse_from([
            "ycsb",
            "--records",
            "80000",
            "--threads",
            "8",
            "--value-size",
            "40",
        ]);
        let seq = Fake::default();
        let (_, _, clients) = load(&seq, &args, true);
        assert_eq!(seq.map.lock().len() as u64, n);
        client_ids_are_the_load_threads(&clients, 8);
        // A writer that took its id and then waited (for the store's lock,
        // or the CPU) arrives behind ids taken after it, but only by about
        // the number of writes in flight. Contiguous ranges per thread would
        // put most keys tens of thousands of ids behind.
        let mut max = 0u64;
        let mut lags: Vec<u64> = seq
            .arrivals
            .lock()
            .iter()
            .map(|k| {
                let id = u64::from_str_radix(std::str::from_utf8(&k[4..]).unwrap(), 16).unwrap();
                max = max.max(id);
                max - id
            })
            .collect();
        lags.sort_unstable();
        let p99 = lags[lags.len() * 99 / 100];
        // 84 to 149 on a loaded M4 (Dec 6); contiguous ranges give tens of thousands.
        assert!(
            p99 <= 1000,
            "fillseq: 99% of keys arrive within {p99} ids of the newest"
        );

        let random = Fake::default();
        let (_, _, clients) = load(&random, &args, false);
        assert_eq!(random.map.lock().len() as u64, n);
        client_ids_are_the_load_threads(&clients, 8);
        let late = late_arrivals(&random);
        assert!(
            late * 2 > n as usize,
            "fillrandom: only {late} of {n} arrived late"
        );
    }

    #[test]
    #[should_panic(expected = "fillseq: record 5 is missing")]
    fn a_failed_read_back_fails_the_run() {
        verified("fillseq", Err("record 5 is missing".into()));
    }

    #[test]
    fn a_passed_read_back_returns_its_counts() {
        assert_eq!(verified("fillseq", Ok((7, 3))), (7, 3));
    }

    #[test]
    fn a_loaded_value_is_recognised_and_a_changed_one_is_not() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut v = vec![0u8; 100];
        load_value(&mut rng, 42, &mut v);
        assert!(value_matches(42, &v));
        assert!(!value_matches(43, &v));
        let mut w = v.clone();
        w[50] ^= 1;
        assert!(!value_matches(42, &w));
        let mut other = vec![0u8; 100];
        load_value(&mut rng, 42, &mut other);
        assert_ne!(v, other, "values are random beyond the header");
        assert!(value_matches(42, &other));
    }

    #[test]
    fn the_rocksdb_version_named_in_results_is_the_one_in_cargo_lock() {
        let lock = include_str!("../../Cargo.lock");
        let sys = lock
            .split("[[package]]")
            .find(|p| p.contains("name = \"librocksdb-sys\""))
            .expect("librocksdb-sys in Cargo.lock");
        let version = sys
            .lines()
            .find_map(|l| l.strip_prefix("version = "))
            .unwrap();
        let version = version.trim_matches('"');
        assert!(
            ROCKSDB_VERSION.contains(version),
            "{ROCKSDB_VERSION} vs {version}"
        );
        let rocks = lock
            .split("[[package]]")
            .find(|p| p.contains("name = \"rocksdb\""))
            .expect("rocksdb in Cargo.lock");
        let version = rocks
            .lines()
            .find_map(|l| l.strip_prefix("version = "))
            .unwrap();
        assert!(ROCKSDB_VERSION.contains(&format!("crate {}", version.trim_matches('"'))));
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn the_process_disk_counter_sees_a_synced_write() {
        let dir = tempfile::tempdir().unwrap();
        let before = process_disk_written().expect("counter available");
        let mut f = std::fs::File::create(dir.path().join("f")).unwrap();
        f.write_all(&vec![7u8; 8 << 20]).unwrap();
        f.sync_all().unwrap();
        let after = process_disk_written().unwrap();
        assert!(
            after - before >= 8 << 20,
            "counted {} of 8 MiB",
            after - before
        );
        assert!(device_disk_written().is_some());
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    /// How long the test below waits for the process counter to show a
    /// write.
    const COUNT_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    /// The write the test below waits for. It is large against what macOS's
    /// process counter gains in COUNT_WAIT with no write at all: up to 5.83
    /// MiB in 5 s on the M4 laptop under load with no sync() in the loop
    /// (the verifier, Dec 16), and 0.90 to 7.60 MiB in 12 runs of this test
    /// with the write taken out, which all failed; with the write cut to 2
    /// or 8 MiB it failed 6 of 6 each. With an 8 MiB target and a sync() per
    /// poll, the test passed with no write in 8 of 12 runs.
    const AWAITED: usize = 64 << 20;

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn the_process_count_since_a_reading_includes_an_unsynced_write_and_nothing_before() {
        let dir = tempfile::tempdir().unwrap();
        // Something written before the reading, so a count that ignores
        // the reading is larger than the bytes written since.
        let mut f = std::fs::File::create(dir.path().join("before")).unwrap();
        f.write_all(&vec![1u8; 1 << 20]).unwrap();
        f.sync_all().unwrap();
        let before = process_disk_written();
        assert!(before.unwrap() >= 1 << 20);
        // Not synced: the OS counts it when the process writes it.
        let mut g = std::fs::File::create(dir.path().join("after")).unwrap();
        let chunk = vec![7u8; 1 << 20];
        for _ in 0..AWAITED >> 20 {
            g.write_all(&chunk).unwrap();
        }
        drop(g);
        let first = process_written_since(before).unwrap();
        // macOS can charge a write to the process late (see
        // process_disk_written): this test read 5,763,072 of an 8 MiB write
        // in 2 of 4 runs on the M4 laptop on Dec 16, then passed. So wait for
        // the count, up to COUNT_WAIT, before calling it missing. The loop
        // reads the counter without sync(): on macOS the count rises with no
        // write at all, more with sync() calls (with no write, 0.56 to 1.62
        // MiB after one sync(), and 8 MiB or more in 8 of 12 runs of a 5 s
        // loop of them, under load, Dec 16; perhaps other processes' bytes
        // charged to the caller, not measured). Linux charges the
        // write when the page is dirtied, so the loop does not run there.
        let mut since = first;
        let t = std::time::Instant::now();
        while since < AWAITED as u64 && t.elapsed() < COUNT_WAIT {
            std::thread::sleep(std::time::Duration::from_millis(10));
            since = process_disk_written().unwrap() - before.unwrap();
        }
        assert!(
            since >= AWAITED as u64,
            "counted {since} of {AWAITED} after waiting {:?}",
            t.elapsed()
        );
        // The loop above reads the counter itself; this holds the function
        // under test to the same lower bound (one more sync() adds a little
        // with no write, 0.56 to 1.62 MiB on the M4, small against 64 MiB).
        let last = process_written_since(before).unwrap();
        assert!(
            last >= AWAITED as u64,
            "process_written_since gave {last} of {AWAITED}"
        );
        let after = process_disk_written().unwrap();
        assert!(
            first <= after - before.unwrap(),
            "{first} > {}",
            after - before.unwrap()
        );
    }
}
