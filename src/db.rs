//! The database handle: options, open/recover, write path, read path, and the
//! background flush and compaction threads. Compaction logic itself lives in
//! `compaction.rs`.

use crate::cache::ShardedLru;
use crate::error::{corrupt, Error, Result};
use crate::iterator::{InternalIterator, LevelIter, MergeIterator, TableSource};
use crate::key::{decode_trailer, make_internal_key, seek_key, user_key, Kind, MAX_SEQ};
use crate::memtable::MemTable;
use crate::rt::{self, Cv};
use crate::sstable::reader::BlockCache;
use crate::sstable::{Compression, Table, TableBuilder, TableIter, TableKeyIter};
use crate::version::{
    table_path, wal_path, Bounds, FileMeta, PlainTracker, VersionEdit, VersionSet,
};
use crate::wal::{read_wal, SyncPolicy, WalSlot, WalWriter};
use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AO};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Options {
    /// Rotate the memtable when its approximate size reaches this.
    pub memtable_size: usize,
    /// Writers stall when this many immutable memtables await flushing.
    pub max_immutable_memtables: usize,
    pub l0_compaction_trigger: usize,
    pub l0_slowdown_trigger: usize,
    pub l0_stop_trigger: usize,
    /// Target bytes for L1; level n targets `base * multiplier^(n-1)`.
    pub level_base_size: u64,
    pub level_size_multiplier: u64,
    pub target_file_size: u64,
    pub num_levels: usize,
    pub block_size: usize,
    pub bloom_bits_per_key: usize,
    pub compression: Compression,
    pub block_cache_size: usize,
    /// Shards of the block cache; each holds `block_cache_size / shards`.
    pub block_cache_shards: usize,
    pub max_open_files: usize,
    pub sync: SyncPolicy,
    /// Keys with this prefix belong to every shard: they bypass the bounds
    /// check on reads and writes and are kept by compaction on both sides
    /// of a split. The replicated server uses it for its own markers.
    /// It must not change over a store's life: each table's manifest entry
    /// records its first and last key outside this prefix
    /// (`FileMeta::plain`), and those would be wrong under another one.
    pub bounds_exempt_prefix: Option<Vec<u8>>,
    /// Never compact in the background (`compact_all` still does). For
    /// tests that need data to stay where a split left it.
    pub disable_auto_compaction: bool,
    /// Background compaction threads. With more than one, compactions whose
    /// files and output ranges are disjoint run at the same time.
    pub compaction_threads: usize,
    /// Which file of a level (L1 and deeper) a size-triggered compaction
    /// pushes down.
    pub compaction_pick: CompactionPick,
    /// Score a level by what is left of it once the compactions in flight
    /// out of it finish: its bytes (L0: its file count) less those of its
    /// files already being compacted, as RocksDB does. On by default since
    /// the amp-20 retry (Dec 24). Off, a level counts whole, so with several
    /// threads a level already back under its target can start more
    /// compactions (the pick study, `results/pick-study/`). With one thread
    /// nothing is in flight at a pick, so this changes nothing there.
    pub score_less_in_flight: bool,
    /// Cut a compaction's output files at the boundaries of the files two
    /// levels down (the "grandparents"), as RocksDB's
    /// `level_compaction_dynamic_file_size` (on by default since 7.8)
    /// does: once an output reaches 50% of `target_file_size` (rising 5%
    /// for every grandparent boundary it has crossed, to at most 90%), it
    /// closes at the next grandparent boundary; it also closes before a
    /// key that would add a grandparent file larger than 1/8 of the target
    /// to its overlap, and before its overlap with the grandparents passes
    /// 25 targets (RocksDB's default `max_compaction_bytes`). Pushing such a
    /// file down later rewrites fewer bytes of the level below. Unlike
    /// RocksDB, which lets an output grow past the target to reach a
    /// boundary, the cut at `target_file_size` stays hard: an output only
    /// ever closes earlier. Off: cut at `target_file_size` only.
    pub align_compaction_outputs: bool,
    /// How long a write waiting in the group-commit handoff (a follower
    /// for its result, the next leader for the writer lock) spins,
    /// yielding between checks, before it parks. Zero: park at once.
    /// With [`SyncPolicy::Always`] a follower does not spin, since its
    /// group's fsync outlasts any budget; the next leader still does.
    pub handoff_spin: Duration,
}

/// File choice for a level-n compaction (n >= 1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub enum CompactionPick {
    /// Round-robin through the level by key (LevelDB), except that a file
    /// with nothing under it in the next level goes first: it moves down
    /// without a rewrite.
    RoundRobin,
    /// The file with the fewest overlapping bytes in the next level per
    /// byte of its own (RocksDB's `kMinOverlappingRatio`). The default
    /// since the amp-20 retry (Dec 24): round-robin rewrote 2 to 3 times
    /// the bytes of the next level per byte pushed down.
    #[default]
    MinOverlap,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            memtable_size: 64 << 20,
            max_immutable_memtables: 2,
            l0_compaction_trigger: 4,
            l0_slowdown_trigger: 20,
            l0_stop_trigger: 36,
            level_base_size: 256 << 20,
            level_size_multiplier: 10,
            target_file_size: 64 << 20,
            num_levels: 7,
            block_size: 4096,
            bloom_bits_per_key: 10,
            compression: Compression::None,
            block_cache_size: 256 << 20,
            block_cache_shards: 16,
            max_open_files: 1000,
            sync: SyncPolicy::Never,
            bounds_exempt_prefix: None,
            disable_auto_compaction: false,
            compaction_threads: 1,
            compaction_pick: CompactionPick::MinOverlap,
            score_less_in_flight: true,
            align_compaction_outputs: false,
            handoff_spin: Duration::from_micros(50),
        }
    }
}

impl Options {
    /// Tiny sizes so tests exercise flush and multi-level compaction with a
    /// few thousand keys.
    pub fn small_for_tests() -> Options {
        Options {
            memtable_size: 64 << 10,
            level_base_size: 256 << 10,
            target_file_size: 64 << 10,
            block_size: 1024,
            block_cache_size: 1 << 20,
            max_open_files: 50,
            ..Options::default()
        }
    }
}

/// One output level's compaction counters (see `Stats::by_level`).
#[derive(Default)]
pub struct LevelCounters {
    pub compactions: AtomicU64,
    pub read_input_bytes: AtomicU64,
    pub read_parent_bytes: AtomicU64,
    pub write_bytes: AtomicU64,
    pub moved_bytes: AtomicU64,
}

/// A snapshot of one output level's compaction counters.
#[derive(Clone, Debug, Serialize, Default, PartialEq, Eq)]
pub struct LevelCompactionStats {
    pub compactions: u64,
    pub read_input_bytes: u64,
    pub read_parent_bytes: u64,
    pub write_bytes: u64,
    pub moved_bytes: u64,
}

/// Monotonic counters. All byte counts are what the engine itself wrote.
#[derive(Default)]
pub struct Stats {
    pub user_bytes: AtomicU64,
    pub wal_bytes: AtomicU64,
    pub flush_bytes: AtomicU64,
    pub compaction_read_bytes: AtomicU64,
    pub compaction_write_bytes: AtomicU64,
    pub flushes: AtomicU64,
    pub compactions: AtomicU64,
    /// Files moved down a level without a rewrite (one L0 compaction can
    /// move several).
    pub trivial_moves: AtomicU64,
    /// Per output level (index = the level a compaction writes into; the
    /// last slot also takes any deeper level): compactions that merged,
    /// bytes read from the upper level's inputs, bytes read from the
    /// output level's overlapping files, bytes written, and bytes moved
    /// down without a rewrite. Diagnostic: where compaction's bytes go.
    pub by_level: [LevelCounters; 8],
    pub stalls: AtomicU64,
    pub stall_micros: AtomicU64,
    pub bloom_rejects: AtomicU64,
    pub table_reads: AtomicU64,
    /// Number of WAL writes; writes / group_commits is the mean group size.
    pub group_commits: AtomicU64,
    /// Bytes in the active WAL, kept here so `stats()` never takes the
    /// writer lock (a writer stalled at the L0 stop trigger holds it).
    pub wal_active_bytes: AtomicU64,
    /// Off unless `Db::time_write_path(true)`: then each write group's
    /// serial steps are timed into the `wp_*` counters below.
    pub time_write_path: std::sync::atomic::AtomicBool,
    /// Groups timed.
    pub wp_groups: AtomicU64,
    /// A group leader waiting for the writer lock.
    pub wp_lock_wait_ns: AtomicU64,
    /// Writer lock held: the whole group (stall check, WAL, memtable,
    /// rotation).
    pub wp_group_ns: AtomicU64,
    /// The WAL write inside the group: encoding the records, then the
    /// write itself.
    pub wp_wal_ns: AtomicU64,
    /// Of `wp_wal_ns`, encoding (the rest is the `write` call).
    pub wp_wal_encode_ns: AtomicU64,
    /// The memtable inserts inside the group.
    pub wp_mem_ns: AtomicU64,
    /// The leader handing results to its followers after the lock is
    /// released.
    pub wp_wake_ns: AtomicU64,
    /// A group written outside the writer lock (`SyncPolicy::Never`)
    /// waiting, after its WAL write, for the groups before it to publish.
    /// In that mode `wp_group_ns` is only the reservation, and `wp_wal_ns`
    /// and `wp_mem_ns` are outside the lock.
    pub wp_turn_ns: AtomicU64,
    /// Handoff spins (counted only when the write path is timed): a leader
    /// took the writer lock without blocking, or blocked; a follower's
    /// result came while it spun, or it parked.
    pub hs_leader_spun: AtomicU64,
    pub hs_leader_parked: AtomicU64,
    pub hs_follower_spun: AtomicU64,
    pub hs_follower_parked: AtomicU64,
    /// Off unless `Db::trace_picks(true)`: then every compaction pick is
    /// recorded, with the clock it started from.
    pub(crate) pick_trace: Mutex<Option<(std::time::Instant, Vec<PickRecord>)>>,
}

/// One compaction pick, recorded when `Db::trace_picks` is on. Diagnostic
/// only: what the pick saw when it chose (docs/pick-study.md).
#[derive(Clone, Debug, Serialize, Default)]
pub struct PickRecord {
    /// Milliseconds since tracing was turned on.
    pub t_ms: u64,
    pub level: usize,
    pub out_level: usize,
    /// Moved down unchanged (no parents, movable).
    pub trivial: bool,
    pub inputs: usize,
    pub input_bytes: u64,
    /// Bytes of the output level's files the inputs overlap.
    pub parent_bytes: u64,
    /// `level`'s bytes in the version the pick read (L0: its file count).
    pub level_size: u64,
    /// `level`'s target (L0: the compaction trigger, in files).
    pub level_target: u64,
    /// Bytes of `level` already being compacted out of it by compactions
    /// in flight when this one was picked (L0: files).
    pub level_in_flight: u64,
    /// Compactions in flight when this one was picked.
    pub running: usize,
    /// The engine's score for `level` at the pick (`level_score`): its
    /// size over its target, less `level_in_flight` first when
    /// `Options::score_less_in_flight` is on. A size-triggered pick is made
    /// only at a score of 1.0 or more.
    pub score: f64,
    /// `level >= 1`: the lowest `parent bytes / own bytes` any file of
    /// `level` had in the version the pick read (what a min-overlap pick
    /// that ignored running compactions would take). 0 for L0.
    pub best_overlap_ratio: f64,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct StatsSnapshot {
    pub user_bytes: u64,
    pub wal_bytes: u64,
    pub flush_bytes: u64,
    pub compaction_read_bytes: u64,
    pub compaction_write_bytes: u64,
    pub flushes: u64,
    pub compactions: u64,
    pub trivial_moves: u64,
    pub stalls: u64,
    pub stall_micros: u64,
    pub bloom_rejects: u64,
    pub table_reads: u64,
    pub group_commits: u64,
    /// Write-path timing (zero unless `Db::time_write_path(true)`).
    pub wp_groups: u64,
    pub wp_lock_wait_ns: u64,
    pub wp_group_ns: u64,
    pub wp_wal_ns: u64,
    pub wp_wal_encode_ns: u64,
    pub wp_mem_ns: u64,
    pub wp_wake_ns: u64,
    pub wp_turn_ns: u64,
    /// Handoff spins (zero unless the write path is timed).
    pub hs_leader_spun: u64,
    pub hs_leader_parked: u64,
    pub hs_follower_spun: u64,
    pub hs_follower_parked: u64,
    /// (wal + flush + compaction writes) / user bytes.
    pub write_amplification: f64,
    /// Per level: (file count, bytes).
    pub levels: Vec<(usize, u64)>,
    /// Compaction counters by output level (`Stats::by_level`); entry 0 is
    /// always empty, entry 1 is L0 -> L1.
    pub compaction_by_level: Vec<LevelCompactionStats>,
    /// Every pick since `Db::trace_picks(true)`; empty (and not
    /// serialized) when tracing is off.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub picks: Vec<PickRecord>,
}

/// Table cache + block cache; implements `TableSource` for iterators.
pub struct TableOpener {
    dir: PathBuf,
    tables: ShardedLru<u64, Table>,
    blocks: Arc<BlockCache>,
}

impl TableSource for TableOpener {
    fn open_table(&self, number: u64) -> Result<Arc<Table>> {
        if let Some(t) = self.tables.get(&number) {
            return Ok(t);
        }
        let t = Arc::new(Table::open(
            &table_path(&self.dir, number),
            number,
            Some(self.blocks.clone()),
        )?);
        self.tables.insert(number, t.clone(), 1);
        Ok(t)
    }
}

struct MemState {
    active: Arc<MemTable>,
    /// Oldest first.
    imm: Vec<Arc<MemTable>>,
}

struct Writer {
    wal: WalWriter,
    last_seq: u64,
}

/// Commit groups that hold sequence numbers and a WAL slot but are not yet
/// published or failed (`DbInner::write_out_of_lock`). Groups write their
/// slots in any order, but each inserts and publishes only when every
/// group before it has published, so `visible_seq` and the memtable never
/// run past a group whose WAL write has not landed.
#[derive(Default)]
struct Flight {
    /// Groups reserved and not yet finished (published or failed).
    groups: AtomicU64,
    /// The base sequence number (one below its first) of the group whose
    /// WAL write failed, or `u64::MAX`. Every later group fails with it,
    /// since its slot sits behind the failed one.
    failed_from: AtomicU64,
    /// That group's slot offset, to cut the log back to; taken by
    /// `DbInner::settle` under the writer lock once no group is in flight.
    failure: Mutex<Option<(u64, u64)>>,
    /// Threads parked in `DbInner::wait_flight`.
    parked: AtomicU64,
    gate: Mutex<()>,
    cv: Cv,
}

/// A commit group that holds sequence numbers `base + 1 ..= base + n` and
/// a WAL slot, reserved under the writer lock (`DbInner::reserve_group`).
struct Reserved {
    base: u64,
    n: u64,
    slot: WalSlot,
    /// The memtable that was active at the reservation, whose log holds the
    /// slot: the group inserts there even if it has rotated since.
    mem: Arc<MemTable>,
}

/// One queued write. Writers that arrive while another group is being
/// committed park here; the group leader writes all of them with one WAL
/// `write(2)` (group commit) and wakes them with the result.
struct Pending {
    /// `(kind, key, value)`; a batch gets consecutive sequence numbers and
    /// becomes visible to readers all at once.
    ops: Vec<(Kind, Vec<u8>, Vec<u8>)>,
    /// For each op, where its key goes in the memtable that was active
    /// when this write queued (`MemTable::hint`); empty if none were made.
    hints: Vec<crate::memtable::Hint>,
    done: Mutex<Option<Result<()>>>,
    cv: Cv,
    /// Set by the leader after it has stored the result in `done`, for a
    /// follower that is spinning rather than parked.
    ready: AtomicBool,
}

/// A write of more ops than this queues without hints: its searches would
/// run one after another on the writer's thread, and the leader's own
/// in-step search does better.
const HINTED_OPS: usize = 4;

fn clone_result(r: &Result<()>) -> Result<()> {
    match r {
        Ok(()) => Ok(()),
        Err(Error::Io(e)) => Err(Error::Io(std::io::Error::new(e.kind(), e.to_string()))),
        Err(Error::Corruption(s)) => Err(Error::Corruption(s.clone())),
        Err(Error::Locked) => Err(Error::Locked),
        Err(Error::Closed) => Err(Error::Closed),
        Err(Error::InvalidArgument(s)) => Err(Error::InvalidArgument(s.clone())),
        Err(Error::Conflict) => Err(Error::Conflict),
    }
}

#[derive(Default)]
struct BgState {
    shutdown: bool,
    compactions_running: usize,
    error: Option<String>,
}

pub(crate) struct DbInner {
    pub(crate) opts: Options,
    pub(crate) dir: PathBuf,
    _lock: rt::FileLock,
    writer: Mutex<Writer>,
    flight: Flight,
    /// Writers waiting to be committed by the next group leader.
    queue: Mutex<Vec<Arc<Pending>>>,
    mem: RwLock<MemState>,
    pub(crate) versions: VersionSet,
    pub(crate) opener: Arc<TableOpener>,
    bg: Mutex<BgState>,
    /// Signalled when there may be background work.
    bg_cv: Cv,
    /// Signalled when a flush or compaction finished.
    done_cv: Cv,
    pub(crate) stats: Stats,
    /// Highest sequence number whose write group is fully in the memtable.
    /// Readers never look above it, so a batch is all-or-nothing to them.
    visible_seq: AtomicU64,
    /// Live snapshot sequence numbers with reference counts; compaction
    /// keeps every version the oldest of them can still see.
    snapshots: Mutex<BTreeMap<u64, usize>>,
    /// The highest snapshot floor (`smallest_snapshot`) under which an
    /// installed flush or compaction dropped shadowed versions; raised
    /// before the new files become visible. A read that holds no snapshot
    /// checks it after pinning what it reads (`Db::get`).
    pub(crate) drop_floor: AtomicU64,
    /// Serialises transaction validation + write.
    pub(crate) txn_lock: Mutex<()>,
    /// Key range this instance serves (see `Db::split`); cached from the
    /// MANIFEST for the hot paths.
    bounds: RwLock<Bounds>,
    /// Compactions in flight (files and output ranges), so concurrent
    /// picks stay disjoint.
    pub(crate) compacting: Mutex<Vec<crate::compaction::Running>>,
    /// Test-only hooks (empty outside tests); see `race_tests`.
    #[cfg_attr(not(test), allow(dead_code))]
    race: RaceHooks,
}

#[cfg(test)]
type RaceHook = Arc<dyn Fn() + Send + Sync>;

/// Hooks at the edges of the race windows, so that the tests in
/// `race_tests` can put the other side inside a window and show that no
/// wakeup is lost. Empty, and never called, outside tests.
#[derive(Default, Clone)]
pub(crate) struct RaceHooks {
    /// `flush()`, between checking `imm` (under `bg`) and waiting on
    /// `done_cv`.
    #[cfg(test)]
    waiter_window: Option<RaceHook>,
    /// The flush thread, after picking a memtable and before flushing it.
    #[cfg(test)]
    flusher_working: Option<RaceHook>,
    /// The flush thread, after notifying that a memtable is flushed.
    #[cfg(test)]
    flusher_notified: Option<RaceHook>,
    /// The flush thread, between checking `imm` (under `bg`) and waiting
    /// on `bg_cv`.
    #[cfg(test)]
    flusher_window: Option<RaceHook>,
    /// `rotate()`, after notifying the flush thread.
    #[cfg(test)]
    rotated: Option<RaceHook>,
    /// A read without a snapshot, between loading its sequence and
    /// pinning the memtables and files it will read.
    #[cfg(test)]
    read_seq_loaded: Option<RaceHook>,
    /// A commit group written outside the writer lock, after the lock is
    /// released and before its WAL slot is written.
    #[cfg(test)]
    slot_reserved: Option<RaceHook>,
    /// Negative controls switched on for this database alone, as
    /// `RKV_BREAK` switches one on for the process.
    #[cfg(test)]
    breaks: Vec<&'static str>,
}

#[cfg(test)]
fn race_hook(h: &Option<RaceHook>) {
    if let Some(f) = h {
        f()
    }
}

pub struct Db {
    inner: Arc<DbInner>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

/// Present in a directory while `backup::restore` is writing it; `Db::open`
/// refuses a directory that has it.
pub const RESTORE_MARKER: &str = "RESTORING";

impl Db {
    pub fn open(path: impl AsRef<Path>, opts: Options) -> Result<Db> {
        Self::open_with(path, opts, RaceHooks::default())
    }

    fn open_with(path: impl AsRef<Path>, opts: Options, race: RaceHooks) -> Result<Db> {
        let dir = path.as_ref().to_path_buf();
        // A restore writes this marker before its first file and removes it
        // after its last (`backup::restore`). Refuse before touching the
        // directory: opening would treat it as a database with tables
        // missing, or as a new empty one, and delete what was copied.
        if dir.join(RESTORE_MARKER).exists() {
            return corrupt(format!(
                "{}: a restore into this directory did not finish ({} is present); \
                 delete the directory and restore again",
                dir.display(),
                RESTORE_MARKER
            ));
        }
        fs::create_dir_all(&dir)?;
        let Some(lock) = rt::lock_file(&dir.join("LOCK"))? else {
            return Err(Error::Locked);
        };
        let (versions, _existed) = VersionSet::open(&dir, opts.num_levels)?;
        let opener = Arc::new(TableOpener {
            dir: dir.clone(),
            tables: ShardedLru::new(opts.max_open_files, 16),
            blocks: Arc::new(BlockCache::new(
                opts.block_cache_size,
                opts.block_cache_shards,
            )),
        });

        // File numbers handed out before the crash may exist on disk without
        // being in the MANIFEST; never reuse them.
        let on_disk = list_files(&dir, "log")?
            .into_iter()
            .chain(list_files(&dir, "sst")?)
            .max()
            .unwrap_or(0);
        versions.ensure_file_number_above(on_disk);

        // Recover: replay every WAL at or after the manifest's log number.
        let mut edit = VersionEdit::default();
        let mut last_seq = versions.last_sequence();
        let mut wal_numbers: Vec<u64> = list_files(&dir, "log")?
            .into_iter()
            .filter(|n| *n >= versions.log_number())
            .collect();
        wal_numbers.sort_unstable();
        let recovered = Arc::new(MemTable::new(0));
        for n in &wal_numbers {
            let r = read_wal(&wal_path(&dir, *n))?;
            for rec in r.records {
                let ikey = make_internal_key(&rec.key, rec.seq, rec.kind);
                recovered.insert(&ikey, &rec.value, rec.seq);
                last_seq = last_seq.max(rec.seq);
            }
        }
        if !recovered.is_empty() {
            let number = versions.new_file_number();
            // Nothing reads yet, so only the newest version of a key is
            // needed.
            let meta = write_memtable(&dir, &opts, number, &recovered, u64::MAX)?;
            edit.added.push((0, meta));
        }
        let new_log = versions.new_file_number();
        let wal = WalWriter::create(&wal_path(&dir, new_log), opts.sync)?;
        edit.log_number = Some(new_log);
        edit.last_sequence = Some(last_seq);
        versions.log_and_apply(edit)?;

        // Garbage: replayed WALs, tables not in the manifest, temp manifest.
        for n in wal_numbers {
            let _ = fs::remove_file(wal_path(&dir, n));
        }
        for n in list_files(&dir, "log")? {
            if n < versions.log_number() {
                let _ = fs::remove_file(wal_path(&dir, n));
            }
        }
        let live = versions.live_table_numbers();
        for n in list_files(&dir, "sst")? {
            if !live.contains(&n) {
                let _ = fs::remove_file(table_path(&dir, n));
            }
        }
        let _ = fs::remove_file(dir.join("MANIFEST.tmp"));

        let versions_bounds = versions.bounds();
        let inner = Arc::new(DbInner {
            opts,
            dir,
            _lock: lock,
            writer: Mutex::new(Writer { wal, last_seq }),
            flight: Flight {
                failed_from: AtomicU64::new(u64::MAX),
                ..Flight::default()
            },
            queue: Mutex::new(Vec::new()),
            mem: RwLock::new(MemState {
                active: Arc::new(MemTable::new(new_log)),
                imm: Vec::new(),
            }),
            versions,
            opener,
            bg: Mutex::new(BgState::default()),
            bg_cv: Cv::new(),
            done_cv: Cv::new(),
            stats: Stats::default(),
            visible_seq: AtomicU64::new(last_seq),
            snapshots: Mutex::new(BTreeMap::new()),
            drop_floor: AtomicU64::new(0),
            txn_lock: Mutex::new(()),
            bounds: RwLock::new(versions_bounds),
            compacting: Mutex::new(Vec::new()),
            race,
        });
        let flush_thread = {
            let inner = inner.clone();
            rt::spawn("lsm-flush".into(), move || inner.flush_loop())?
        };
        let mut threads = vec![flush_thread];
        for i in 0..inner.opts.compaction_threads.max(1) {
            let inner = inner.clone();
            threads.push(rt::spawn(format!("lsm-compact-{i}"), move || {
                inner.compaction_loop()
            })?);
        }
        Ok(Db {
            inner,
            threads: Mutex::new(threads),
        })
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.inner.write(Kind::Put, key, value)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.inner.write(Kind::Delete, key, &[])
    }

    /// Apply several puts and deletes atomically: one sequence range, visible
    /// to readers all at once, and one batch in the WAL, which recovery
    /// replays whole or not at all (a log cut inside it drops all of it).
    pub fn write_batch(&self, ops: Vec<WriteOp>) -> Result<()> {
        let ops = ops
            .into_iter()
            .map(|op| match op {
                WriteOp::Put(k, v) => (Kind::Put, k, v),
                WriteOp::Delete(k) => (Kind::Delete, k, Vec::new()),
            })
            .collect();
        self.inner.write_ops(ops)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        crate::cache::with_source(crate::cache::Source::Point, || {
            self.inner
                .read_latest(|seq| Ok(self.inner.lookup(key, seq)?.and_then(|(_, v)| v)))
        })
    }

    /// Ordered scan over `[start, end)` of live user keys. `None` = unbounded.
    pub fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<DbIterator> {
        crate::cache::with_source(crate::cache::Source::Scan, || {
            self.inner
                .read_latest(|seq| self.inner.scan_at(start, end, seq))
        })
    }

    /// The block cache's counts (zero without the `cache-stats` feature).
    pub fn block_cache_stats(&self) -> crate::cache::CacheStats {
        self.inner.opener.blocks.stats()
    }

    /// The table cache's counts (zero without the `cache-stats` feature).
    pub fn table_cache_stats(&self) -> crate::cache::CacheStats {
        self.inner.opener.tables.stats()
    }

    /// Zero both caches' counts, e.g. at the start of a timed phase.
    pub fn reset_cache_stats(&self) {
        self.inner.opener.blocks.reset_stats();
        self.inner.opener.tables.reset_stats();
    }

    /// Scan `[start, end)` inside `Options::bounds_exempt_prefix` without
    /// clipping to the bounds: a plain scan never reaches those keys on an
    /// instance whose range starts above them.
    pub fn scan_exempt(&self, start: &[u8], end: &[u8]) -> Result<DbIterator> {
        let p = self.inner.opts.bounds_exempt_prefix.as_deref();
        let inside = |k: &[u8]| p.is_some_and(|p| k.starts_with(p));
        if !inside(start) || !inside(end) {
            return Err(Error::InvalidArgument(
                "scan_exempt range is outside the exempt prefix".into(),
            ));
        }
        self.inner.read_latest(|seq| {
            self.inner
                .scan_range(Some(start.to_vec()), Some(end.to_vec()), seq)
        })
    }

    /// A consistent point-in-time view. Writes after this call are invisible
    /// through it, and compaction keeps the versions it needs until it is
    /// dropped.
    pub fn snapshot(&self) -> Snapshot {
        // Read the sequence under the registry lock: a snapshot is either
        // registered when `oldest_snapshot` looks, or reads a sequence at
        // least as new as the one `oldest_snapshot` reported.
        let mut snaps = self.inner.snapshots.lock();
        let seq = self.inner.visible_seq.load(AO::Acquire);
        *snaps.entry(seq).or_insert(0) += 1;
        drop(snaps);
        Snapshot {
            seq,
            db: self.inner.clone(),
        }
    }

    pub fn get_at(&self, snap: &Snapshot, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.inner.lookup(key, snap.seq)?.and_then(|(_, v)| v))
    }

    pub fn scan_at(
        &self,
        snap: &Snapshot,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<DbIterator> {
        self.inner.scan_at(start, end, snap.seq)
    }

    /// The keys in `[start, end)` as `snap` sees them, in order, without
    /// their values. A value whose data block holds no other entry, in an
    /// uncompressed table, is not read: its key comes from the table's
    /// index, checked against the first bytes of the block (the entry's
    /// lengths and key, not checksummed). A value larger than
    /// `Options::block_size` is in that case when the entry before it
    /// ended a block, as in a run of such values, and not when it follows
    /// a small entry, whose block it then shares. Blocks of several
    /// entries are read as a scan reads them, and so is every block of a
    /// compressed table.
    pub fn scan_keys_at(
        &self,
        snap: &Snapshot,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<DbKeyIterator> {
        let (cs, ce) = self.inner.bounds.read().clip(start, end);
        Ok(DbKeyIterator(
            self.inner.scan_range_with(cs, ce, snap.seq, true)?,
        ))
    }

    /// Smallest sequence any live snapshot (or open transaction) reads
    /// at; the current visible sequence when there is none. Once this is at
    /// or above `s`, every reader sees everything committed through `s`
    /// (the online index build's barrier).
    pub fn oldest_snapshot(&self) -> u64 {
        self.inner.smallest_snapshot()
    }

    /// Sequence of the newest visible write.
    pub fn visible_sequence(&self) -> u64 {
        self.inner.visible_seq.load(AO::Acquire)
    }

    /// Start an optimistic snapshot-isolation transaction.
    pub fn begin(&self) -> crate::txn::Txn<'_> {
        crate::txn::Txn::new(self, crate::txn::TxnOptions::default())
    }

    pub fn begin_with(&self, opts: crate::txn::TxnOptions) -> crate::txn::Txn<'_> {
        crate::txn::Txn::new(self, opts)
    }

    /// Key range this instance serves (unbounded unless it came out of a
    /// split).
    pub fn bounds(&self) -> Bounds {
        self.inner.bounds.read().clone()
    }

    /// Split this shard at `at`: afterwards this instance serves
    /// `[start, at)` and a new engine directory at `new_dir` (to be opened
    /// with `Db::open`) serves `[at, end)`. No data is copied: the live
    /// SSTables are hard-linked into `new_dir` and each side's MANIFEST
    /// carries its bounds; reads clip to them and compaction drops the
    /// other side's keys over time, so the shared files are rewritten apart.
    ///
    /// Writers are blocked for the duration (a flush plus a MANIFEST write
    /// per side).
    pub fn split(&self, at: &[u8], new_dir: &Path) -> Result<()> {
        let b = self.bounds();
        if !b.contains(at) || at == b.start.as_slice() {
            return Err(Error::InvalidArgument(
                "split key must lie strictly inside the shard's bounds".into(),
            ));
        }
        let inner = &self.inner;
        let mut w = rt::lock(&inner.writer);
        inner.settle(&mut w);
        if !inner.mem.read().active.is_empty() {
            inner.rotate(&mut w)?;
        }
        {
            let mut bg = rt::lock(&inner.bg);
            while !inner.mem.read().imm.is_empty() {
                inner.check_bg_error(&bg)?;
                inner.done_cv.wait(&mut bg);
            }
        }
        // Holding this Version keeps every file in it on disk even if a
        // compaction finishes meanwhile (deletion happens on last drop).
        let v = inner.versions.current();
        fs::create_dir_all(new_dir)?;
        for f in v.levels.iter().flatten() {
            let dst = table_path(new_dir, f.meta.number);
            if dst.exists() {
                fs::remove_file(&dst)?;
            }
            fs::hard_link(table_path(&inner.dir, f.meta.number), &dst)?;
        }
        inner.versions.write_manifest_for_split(
            new_dir,
            &v,
            Bounds {
                start: at.to_vec(),
                end: b.end.clone(),
            },
        )?;
        let edit = VersionEdit {
            bounds: Some(Bounds {
                start: b.start.clone(),
                end: at.to_vec(),
            }),
            ..Default::default()
        };
        inner.versions.log_and_apply(edit)?;
        *inner.bounds.write() = inner.versions.bounds();
        drop(w);
        inner.bg_cv.notify_all();
        Ok(())
    }

    /// Start a consistent point-in-time copy of this engine in `dest`
    /// (created; must be empty if it exists). Every memtable is flushed,
    /// then a MANIFEST describing exactly the live tables is written to
    /// `dest`; writers wait only for that. The returned [`Checkpoint`] pins
    /// those tables (compaction cannot delete them while it lives) so the
    /// caller can link or copy them into `dest` at leisure: once every
    /// table is there, `dest` opens with `Db::open` and holds every write
    /// acknowledged before this call, and none started after it returned.
    pub fn checkpoint(&self, dest: &Path) -> Result<Checkpoint> {
        if dest.exists() && fs::read_dir(dest)?.next().is_some() {
            return Err(Error::InvalidArgument(format!(
                "checkpoint destination {} is not empty",
                dest.display()
            )));
        }
        fs::create_dir_all(dest)?;
        let inner = &self.inner;
        let (version, last_sequence) = {
            let mut w = rt::lock(&inner.writer);
            inner.settle(&mut w);
            if !inner.mem.read().active.is_empty() {
                inner.rotate(&mut w)?;
            }
            {
                let mut bg = rt::lock(&inner.bg);
                while !inner.mem.read().imm.is_empty() {
                    inner.check_bg_error(&bg)?;
                    inner.done_cv.wait(&mut bg);
                }
            }
            let v = inner.versions.current();
            inner
                .versions
                .write_manifest_for_split(dest, &v, self.bounds())?;
            (v, w.last_seq)
        };
        let tables = version
            .levels
            .iter()
            .flatten()
            .map(|f| (f.meta.number, f.meta.size))
            .collect();
        Ok(Checkpoint {
            _version: version,
            src: inner.dir.clone(),
            tables,
            last_sequence,
        })
    }

    /// Bytes of live SSTables plus memtables. Right after a split both
    /// halves count the shared hard-linked files in full; bounded
    /// compaction brings each down to its own share.
    pub fn approximate_size(&self) -> u64 {
        let v = self.inner.versions.current();
        let tables: u64 = v.levels.iter().flatten().map(|f| f.meta.size).sum();
        let m = self.inner.mem.read();
        let mem = m.active.approximate_bytes()
            + m.imm.iter().map(|t| t.approximate_bytes()).sum::<usize>();
        tables + mem as u64
    }

    /// A user key near the middle of this instance's data, strictly inside
    /// its bounds, or `None` if there is too little data to split. Uses the
    /// median of the SSTables' smallest keys (no data read); with no
    /// tables yet it scans up to 100k keys of the memtable and takes the
    /// middle one.
    pub fn approximate_split_key(&self) -> Result<Option<Vec<u8>>> {
        let b = self.bounds();
        let ok = |k: &[u8]| b.contains(k) && k != b.start.as_slice();
        let v = self.inner.versions.current();
        let mut keys: Vec<Vec<u8>> = v
            .levels
            .iter()
            .flatten()
            .map(|f| f.meta.smallest_user().to_vec())
            .filter(|k| ok(k) && !self.inner.bounds_exempt(k))
            .collect();
        if keys.len() >= 2 {
            keys.sort();
            return Ok(Some(keys[keys.len() / 2].clone()));
        }
        let mut scanned = Vec::new();
        for kv in self.scan(None, None)?.take(100_000) {
            let (k, _) = kv?;
            if self.inner.bounds_exempt(&k) {
                continue;
            }
            scanned.push(k);
        }
        if scanned.len() < 2 {
            return Ok(None);
        }
        let mid = scanned.swap_remove(scanned.len() / 2);
        Ok(if ok(&mid) { Some(mid) } else { None })
    }

    /// Narrow (or set) this instance's bounds without splitting: used when
    /// a replica rebuilds its engine from a snapshot that carries bounds.
    pub fn set_bounds(&self, bounds: Bounds) -> Result<()> {
        let inner = &self.inner;
        let mut w = rt::lock(&inner.writer);
        inner.settle(&mut w);
        let edit = VersionEdit {
            bounds: Some(bounds),
            ..Default::default()
        };
        inner.versions.log_and_apply(edit)?;
        *inner.bounds.write() = inner.versions.bounds();
        Ok(())
    }

    pub(crate) fn inner_txn_lock(&self) -> parking_lot::MutexGuard<'_, ()> {
        rt::lock(&self.inner.txn_lock)
    }

    /// Sequence number of the newest committed version of `key`, if any
    /// (including tombstones). Used by transaction validation.
    pub(crate) fn latest_seq(&self, key: &[u8]) -> Result<Option<u64>> {
        Ok(self.inner.lookup(key, MAX_SEQ)?.map(|(s, _)| s))
    }

    /// Rotate the active memtable (if non-empty) and wait until every
    /// immutable memtable is on disk as an L0 table.
    pub fn flush(&self) -> Result<()> {
        {
            let mut w = rt::lock(&self.inner.writer);
            self.inner.settle(&mut w);
            if !self.inner.mem.read().active.is_empty() {
                self.inner.rotate(&mut w)?;
            }
        }
        self.wait_flushed()
    }

    fn wait_flushed(&self) -> Result<()> {
        let mut bg = rt::lock(&self.inner.bg);
        while !self.inner.mem.read().imm.is_empty() {
            self.inner.check_bg_error(&bg)?;
            #[cfg(test)]
            race_hook(&self.inner.race.waiter_window);
            self.inner.done_cv.wait(&mut bg);
        }
        Ok(())
    }

    /// Flush, then wait until no compaction is pending or running.
    pub fn compact_all(&self) -> Result<()> {
        if self.inner.opts.disable_auto_compaction {
            // A writer stalled at the L0 stop trigger holds the writer lock
            // that the flush needs, and with background compaction off only
            // this call can drain L0: compact until the lock comes free.
            let inner = &self.inner;
            loop {
                while inner.pick_compaction().is_some() {
                    inner.compact_once()?;
                }
                if let Some(mut w) = inner.writer.try_lock_for(Duration::from_millis(10)) {
                    inner.settle(&mut w);
                    if !inner.mem.read().active.is_empty() {
                        inner.rotate(&mut w)?;
                    }
                    break;
                }
            }
            self.wait_flushed()?;
            while inner.pick_compaction().is_some() {
                inner.compact_once()?;
            }
            return Ok(());
        }
        self.flush()?;
        let mut bg = rt::lock(&self.inner.bg);
        loop {
            self.inner.check_bg_error(&bg)?;
            if bg.compactions_running == 0 && self.inner.pick_compaction().is_none() {
                return Ok(());
            }
            self.inner.bg_cv.notify_all();
            self.inner.done_cv.wait(&mut bg);
        }
    }

    /// `compact_all`, then compact every L0 file into L1 (even below the L0
    /// trigger), then `compact_all` again for any level that grew past its
    /// size. With no writes in between, L0 is empty when this returns. The
    /// benchmark harness uses it so every run starts from the same shape:
    /// after `compact_all` alone, L0 holds anywhere from none to
    /// `l0_compaction_trigger - 1` files, by timing.
    pub fn compact_l0(&self) -> Result<()> {
        loop {
            self.compact_all()?;
            if self.inner.versions.current().levels[0].is_empty() || self.inner.compact_l0_now()? {
                break;
            }
            // A compaction in flight overlapped L0; `compact_all` waits it out.
        }
        self.compact_all()
    }

    /// Check the leveled-tree invariant: in every level below L0, files
    /// are sorted by key and their user-key ranges do not overlap. Tests
    /// call it after concurrent compactions.
    pub fn check_level_invariants(&self) -> Result<()> {
        let v = self.inner.versions.current();
        for (level, files) in v.levels.iter().enumerate().skip(1) {
            for w in files.windows(2) {
                if w[0].meta.largest_user() >= w[1].meta.smallest_user() {
                    return corrupt(format!(
                        "L{level}: table {} ends at or after table {} starts",
                        w[0].meta.number, w[1].meta.number
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn stats(&self) -> StatsSnapshot {
        self.inner.stats_snapshot()
    }

    /// Time each write group's serial steps into the `wp_*` stats. Off by
    /// default; it reads the clock about six times per group.
    pub fn time_write_path(&self, on: bool) {
        self.inner.stats.time_write_path.store(on, AO::Relaxed);
    }

    /// Record every compaction pick into `stats().picks` from now on
    /// (`true`, which also clears earlier records), or stop (`false`).
    /// Off by default. Diagnostic (docs/pick-study.md).
    #[doc(hidden)]
    pub fn trace_picks(&self, on: bool) {
        *self.inner.stats.pick_trace.lock() = on.then(|| (rt::now(), Vec::new()));
    }

    pub fn path(&self) -> &Path {
        &self.inner.dir
    }

    /// Stop background threads. Unflushed data stays in the WAL and is
    /// replayed on the next open.
    pub fn close(self) -> Result<()> {
        self.shutdown();
        Ok(())
    }

    fn shutdown(&self) {
        {
            let mut bg = rt::lock(&self.inner.bg);
            bg.shutdown = true;
        }
        self.inner.bg_cv.notify_all();
        for t in self.threads.lock().drain(..) {
            let _ = rt::join(t);
        }
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn list_files(dir: &Path, ext: &str) -> Result<Vec<u64>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        if let Some(stem) = name.strip_suffix(&format!(".{ext}")) {
            if let Ok(n) = stem.parse::<u64>() {
                out.push(n);
            }
        }
    }
    Ok(out)
}

/// Write a memtable to a new L0 table file and return its metadata.
///
/// A version is left out when a newer version of its key, at or below
/// `floor`, has been written: every reader at `floor` or above sees the
/// newer one. `floor` is `smallest_snapshot()`, as in a compaction, so a
/// key overwritten many times inside one memtable reaches the disk once.
/// Tombstones are kept: an older version may sit in a file below.
pub(crate) fn write_memtable(
    dir: &Path,
    opts: &Options,
    number: u64,
    mem: &Arc<MemTable>,
    floor: u64,
) -> Result<FileMeta> {
    let mut b = TableBuilder::create(
        &table_path(dir, number),
        opts.block_size,
        opts.bloom_bits_per_key,
        opts.compression,
    )?;
    let mut plain = PlainTracker::new(opts.bounds_exempt_prefix.as_deref());
    let mut it = mem.iter();
    it.seek_to_first();
    // The key of the last entry seen, and the sequence of the last version
    // of it written (versions of a key come newest first).
    let mut last_ukey: Vec<u8> = Vec::new();
    let mut written: Option<u64> = None;
    while it.valid() {
        let ikey = it.key();
        let uk = user_key(ikey);
        let Some((seq, _)) = decode_trailer(ikey) else {
            return corrupt("bad key trailer during flush");
        };
        if written.is_none() || uk != last_ukey.as_slice() {
            last_ukey.clear();
            last_ukey.extend_from_slice(uk);
            written = None;
        }
        if written.is_none_or(|s| s > floor) {
            written = Some(seq);
            plain.add(uk);
            b.add(ikey, it.value())?;
        }
        it.next();
    }
    let props = b.finish()?;
    Ok(FileMeta {
        number,
        size: props.file_size,
        smallest: props.smallest,
        largest: props.largest,
        num_entries: props.num_entries,
        plain: plain.finish(),
    })
}

impl DbInner {
    fn check_bg_error(&self, bg: &BgState) -> Result<()> {
        match &bg.error {
            Some(e) => Err(Error::Corruption(format!("background error: {e}"))),
            None => Ok(()),
        }
    }

    pub(crate) fn set_bg_error(&self, e: &Error) {
        let mut bg = rt::lock(&self.bg);
        if bg.error.is_none() {
            bg.error = Some(e.to_string());
        }
    }

    fn write(&self, kind: Kind, key: &[u8], value: &[u8]) -> Result<()> {
        self.write_ops(vec![(kind, key.to_vec(), value.to_vec())])
    }

    /// Whether writers search for their keys' places before they queue.
    /// Off under a simulation, which replays one thread at a time.
    fn hints_on(&self) -> bool {
        !rt::simulated() && !crate::broken("no-insert-hints")
    }

    fn write_ops(&self, ops: Vec<(Kind, Vec<u8>, Vec<u8>)>) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        if ops.iter().any(|(_, k, _)| k.is_empty()) {
            return Err(Error::InvalidArgument("empty key".into()));
        }
        {
            let b = self.bounds.read();
            if ops
                .iter()
                .any(|(_, k, _)| !b.contains(k) && !self.bounds_exempt(k))
            {
                return Err(Error::InvalidArgument(
                    "key outside this shard's bounds".into(),
                ));
            }
        }
        // Find where each key goes now, on this thread, before queueing:
        // the leader that commits this write then links it without a
        // search of its own (`MemTable::insert_many`).
        let hints = if ops.len() <= HINTED_OPS && self.hints_on() {
            let mem = self.mem.read();
            ops.iter().map(|(_, k, _)| mem.active.hint(k)).collect()
        } else {
            Vec::new()
        };
        let me = Arc::new(Pending {
            ops,
            hints,
            done: Mutex::new(None),
            cv: Cv::new(),
            ready: AtomicBool::new(false),
        });
        let leader = {
            let mut q = self.queue.lock();
            q.push(me.clone());
            q.len() == 1
        };
        let spin = self.opts.handoff_spin;
        if !leader {
            // Someone ahead of us will commit this write; wait for the
            // result, spinning first in case it comes soon.
            let spun = rt::spin_until(self.follower_spin(), || me.ready.load(AO::Acquire));
            let mut d = rt::lock(&me.done);
            // The leader stores the result before it sets `ready`.
            assert!(!spun || d.is_some(), "a follower saw ready with no result");
            let parked = d.is_none();
            while d.is_none() {
                me.cv.wait(&mut d);
            }
            if self.stats.time_write_path.load(AO::Relaxed) {
                let c = if parked {
                    &self.stats.hs_follower_parked
                } else {
                    &self.stats.hs_follower_spun
                };
                c.fetch_add(1, AO::Relaxed);
            }
            return d.take().unwrap();
        }
        // Leader: wait for the previous group to finish, then take everyone
        // who queued up meanwhile and commit them together.
        let timed = self.stats.time_write_path.load(AO::Relaxed);
        let t0 = timed.then(rt::now);
        let (mut w, lock_spun) = rt::lock_spin(&self.writer, spin);
        let t1 = timed.then(rt::now);
        let batch: Vec<Arc<Pending>> = std::mem::take(&mut *self.queue.lock());
        let (result, t2) = if self.opts.sync == SyncPolicy::Never {
            // Under the lock only the sequence numbers and the WAL slot;
            // the write and the inserts follow outside it.
            let reserved = self.reserve_group(&mut w, &batch);
            drop(w);
            let t2 = timed.then(rt::now);
            let result = match reserved {
                Ok(g) => self.write_out_of_lock(g, &batch, timed),
                Err(e) => Err(e),
            };
            (result, t2)
        } else {
            // A synced group writes and syncs under the lock, so its sync
            // covers every group before it.
            let result = self.write_group(&mut w, &batch, timed);
            drop(w);
            (result, timed.then(rt::now))
        };
        let t3 = timed.then(rt::now);
        for p in &batch {
            if !Arc::ptr_eq(p, &me) {
                if crate::broken("group-commit-lost-wakeup") {
                    // Negative control: the wake-up goes out before the
                    // result is there. A follower it wakes finds nothing
                    // and parks again, for good.
                    p.cv.notify_one();
                    *rt::lock(&p.done) = Some(clone_result(&result));
                    p.ready.store(true, AO::Release);
                    continue;
                }
                if crate::broken("handoff-ready-before-result") {
                    // Negative control: a spinning follower can see
                    // `ready` before the result is there.
                    p.ready.store(true, AO::Release);
                    *rt::lock(&p.done) = Some(clone_result(&result));
                    p.cv.notify_one();
                    continue;
                }
                *rt::lock(&p.done) = Some(clone_result(&result));
                p.ready.store(true, AO::Release);
                p.cv.notify_one();
            }
        }
        if let (Some(t0), Some(t1), Some(t2), Some(t3)) = (t0, t1, t2, t3) {
            let ns = |d: Duration| d.as_nanos() as u64;
            let s = &self.stats;
            s.wp_groups.fetch_add(1, AO::Relaxed);
            s.wp_lock_wait_ns.fetch_add(ns(t1 - t0), AO::Relaxed);
            s.wp_group_ns.fetch_add(ns(t2 - t1), AO::Relaxed);
            s.wp_wake_ns.fetch_add(ns(rt::elapsed(t3)), AO::Relaxed);
            let c = if lock_spun {
                &s.hs_leader_spun
            } else {
                &s.hs_leader_parked
            };
            c.fetch_add(1, AO::Relaxed);
        }
        result
    }

    /// Whether the negative control `what` is on: for the process
    /// (`RKV_BREAK`), or for this database alone in a test.
    fn nc(&self, what: &str) -> bool {
        #[cfg(test)]
        if self.race.breaks.contains(&what) {
            return true;
        }
        crate::broken(what)
    }

    /// Under the writer lock, for a group written outside it: settle any
    /// failed group, the stall check, sequence numbers, and a WAL slot of
    /// exactly the group's encoded length. The group is then in flight
    /// until `write_out_of_lock` publishes or fails it.
    fn reserve_group(&self, w: &mut Writer, batch: &[Arc<Pending>]) -> Result<Reserved> {
        // Groups before this one may still be in flight: that is the point.
        // Only a failed one makes it wait, so the log is cut back first.
        if self.flight.failed_from.load(AO::SeqCst) != u64::MAX {
            self.settle(w);
        }
        self.maybe_stall()?;
        let base = w.last_seq;
        let n: u64 = batch.iter().map(|p| p.ops.len() as u64).sum();
        if base + n > MAX_SEQ {
            return Err(Error::InvalidArgument(
                "sequence number space exhausted".into(),
            ));
        }
        let len = batch
            .iter()
            .flat_map(|p| p.ops.iter())
            .map(|(_, k, v)| WalWriter::record_len(k.len(), v.len()))
            .sum();
        let slot = w.wal.reserve(len)?;
        self.stats
            .wal_active_bytes
            .store(w.wal.bytes_written(), AO::Relaxed);
        w.last_seq = base + n;
        self.flight.groups.fetch_add(1, AO::SeqCst);
        Ok(Reserved {
            base,
            n,
            slot,
            mem: self.mem.read().active.clone(),
        })
    }

    /// The rest of a reserved group, without the writer lock: encode and
    /// write its WAL slot, beside other groups writing theirs; then, once
    /// every group before it has published, insert into the memtable that
    /// was active when it reserved and publish. A group whose write failed
    /// is never inserted, and neither is any group after it: it fails, and
    /// the log is cut back to the failed slot (`settle`).
    fn write_out_of_lock(&self, g: Reserved, batch: &[Arc<Pending>], timed: bool) -> Result<()> {
        #[cfg(test)]
        race_hook(&self.race.slot_reserved);
        // A crash here leaves a hole in the log at this slot.
        rt::failpoint("wal-slot-reserved");
        let tw = timed.then(rt::now);
        let mut buf = Vec::with_capacity(4096);
        let mut seq = g.base;
        for p in batch {
            for (j, (kind, k, v)) in p.ops.iter().enumerate() {
                seq += 1;
                // All but a write's last record say "more follows".
                WalWriter::encode_into(&mut buf, seq, *kind, k, v, j + 1 < p.ops.len());
            }
        }
        let te = timed.then(rt::now);
        let written = if rt::io_fault("wal") {
            // Nothing reached the log.
            Err(std::io::Error::other("injected WAL write failure"))
        } else {
            g.slot.write(&buf)
        };
        let tm = timed.then(rt::now);
        rt::failpoint("wal-slot-written");
        // This group's turn comes when every group before it has
        // published; it never comes if one of them failed.
        let my_turn = self.nc("publish-out-of-order") || {
            self.wait_flight(|| {
                self.visible_seq.load(AO::SeqCst) == g.base
                    || self.flight.failed_from.load(AO::SeqCst) <= g.base
            });
            self.visible_seq.load(AO::SeqCst) == g.base
        };
        let tt = timed.then(rt::now);
        let result = match (my_turn, written) {
            (true, Ok(())) => {
                let mut bytes = 0usize;
                g.mem.insert_many(
                    batch
                        .iter()
                        .flat_map(|p| p.ops.iter().zip((0..p.ops.len()).map(|i| p.hints.get(i))))
                        .enumerate()
                        .map(|(i, ((kind, k, v), h))| {
                            bytes += k.len() + v.len();
                            (k.as_slice(), g.base + 1 + i as u64, *kind, v.as_slice(), h)
                        }),
                );
                // Publish only after every insert: a reader at
                // `visible_seq` sees a whole group or none of it.
                if self.nc("publish-out-of-order") {
                    self.visible_seq.fetch_max(g.base + g.n, AO::SeqCst);
                } else {
                    self.visible_seq.store(g.base + g.n, AO::SeqCst);
                }
                self.stats.user_bytes.fetch_add(bytes as u64, AO::Relaxed);
                self.stats.group_commits.fetch_add(1, AO::Relaxed);
                Ok(())
            }
            (true, Err(e)) => {
                // Every group before this one published; this one and every
                // group after it fail, and the log is cut back to its slot.
                *rt::lock(&self.flight.failure) = Some((g.base, g.slot.offset()));
                self.flight.failed_from.store(g.base, AO::SeqCst);
                Err(Error::Io(e))
            }
            (false, _) => Err(Error::Io(std::io::Error::other(
                "an earlier write's WAL write failed; this write was not applied",
            ))),
        };
        if let (Some(tw), Some(te), Some(tm), Some(tt)) = (tw, te, tm, tt) {
            let ns = |d: Duration| d.as_nanos() as u64;
            let s = &self.stats;
            s.wp_wal_ns.fetch_add(ns(tm - tw), AO::Relaxed);
            s.wp_wal_encode_ns.fetch_add(ns(te - tw), AO::Relaxed);
            s.wp_turn_ns.fetch_add(ns(tt - tm), AO::Relaxed);
            s.wp_mem_ns.fetch_add(ns(rt::elapsed(tt)), AO::Relaxed);
        }
        let failed = result.is_err() && my_turn;
        self.flight.groups.fetch_sub(1, AO::SeqCst);
        self.wake_flight();
        if failed {
            // Cut the log back now, as a failed write under the lock did,
            // rather than at the next group's reservation.
            let mut w = rt::lock(&self.writer);
            self.settle(&mut w);
        }
        result?;
        if g.mem.approximate_bytes() >= self.opts.memtable_size {
            let mut w = rt::lock(&self.writer);
            self.settle(&mut w);
            let m = self.mem.read().active.clone();
            if Arc::ptr_eq(&m, &g.mem) && m.approximate_bytes() >= self.opts.memtable_size {
                self.rotate(&mut w)?;
            }
        }
        Ok(())
    }

    /// Block until `ready()`, spinning first. `ready` must turn true only
    /// through a store followed by `wake_flight`.
    fn wait_flight(&self, ready: impl Fn() -> bool) {
        if rt::spin_until(self.opts.handoff_spin, &ready) {
            return;
        }
        let f = &self.flight;
        let mut g = rt::lock(&f.gate);
        f.parked.fetch_add(1, AO::SeqCst);
        while !ready() {
            f.cv.wait(&mut g);
        }
        f.parked.fetch_sub(1, AO::SeqCst);
    }

    /// After a store that may make a `wait_flight` condition true: wake
    /// any thread parked there. The store and this load are both SeqCst,
    /// so a waiter that counted itself in after the load sees the store.
    fn wake_flight(&self) {
        let f = &self.flight;
        if f.parked.load(AO::SeqCst) > 0 {
            let _g = rt::lock(&f.gate);
            f.cv.notify_all();
        }
    }

    /// With the writer lock held: wait until no group is in flight, then,
    /// if a group's WAL write failed, cut the log back to its slot and
    /// hand its sequence numbers out again (no group after it inserted
    /// anything). Everything that takes the writer lock to see a settled
    /// database calls this first: rotation, `flush`, `split`, `checkpoint`,
    /// `set_bounds`, and a reservation after a failed group.
    fn settle(&self, w: &mut Writer) {
        if !self.nc("rotate-before-drain") {
            self.wait_flight(|| self.flight.groups.load(AO::SeqCst) == 0);
        }
        if let Some((base, offset)) = rt::lock(&self.flight.failure).take() {
            w.wal.roll_back_to(offset);
            self.stats
                .wal_active_bytes
                .store(w.wal.bytes_written(), AO::Relaxed);
            w.last_seq = base;
            self.flight.failed_from.store(u64::MAX, AO::SeqCst);
        }
    }

    /// A follower's spin budget in the handoff. A synced group holds the
    /// writer lock through its fsync, far longer than the budget, so a
    /// follower would spin it out and park anyway: it parks at once.
    fn follower_spin(&self) -> Duration {
        if crate::broken("sync-follower-spins") {
            // Negative control: synced followers spin as before.
            return self.opts.handoff_spin;
        }
        match self.opts.sync {
            SyncPolicy::Always => Duration::ZERO,
            SyncPolicy::Never => self.opts.handoff_spin,
        }
    }

    /// Commit a group: one WAL write, then memtable inserts in sequence
    /// order. Caller holds the writer lock.
    fn write_group(&self, w: &mut Writer, batch: &[Arc<Pending>], timed: bool) -> Result<()> {
        self.maybe_stall()?;
        let base = w.last_seq;
        let n: u64 = batch.iter().map(|p| p.ops.len() as u64).sum();
        if base + n > MAX_SEQ {
            return Err(Error::InvalidArgument(
                "sequence number space exhausted".into(),
            ));
        }
        let flat = batch.iter().flat_map(|p| p.ops.iter());
        let hints = batch
            .iter()
            .flat_map(|p| (0..p.ops.len()).map(move |i| p.hints.get(i)));
        if rt::io_fault("wal") {
            // Nothing reached the log or the memtable: the group fails whole.
            return Err(Error::Io(std::io::Error::other(
                "injected WAL write failure",
            )));
        }
        let tw = timed.then(rt::now);
        // Each write's records are one batch in the log: all but its last
        // say "more follows", so recovery drops a batch whose tail a torn
        // write lost (`wal.rs`).
        let more = batch
            .iter()
            .flat_map(|p| (0..p.ops.len()).map(move |j| j + 1 < p.ops.len()));
        w.wal.encode_group(
            flat.clone()
                .zip(more)
                .enumerate()
                .map(|(i, ((kind, k, v), more))| {
                    let seq = base + 1 + i as u64;
                    (seq, *kind, k.as_slice(), v.as_slice(), more)
                }),
        );
        let te = timed.then(rt::now);
        w.wal.write_encoded()?;
        rt::failpoint("wal-written-in-lock");
        self.stats
            .wal_active_bytes
            .store(w.wal.bytes_written(), AO::Relaxed);
        let tm = timed.then(rt::now);
        let active = self.mem.read().active.clone();
        let mut bytes = 0usize;
        // One call for the group: its keys search the skiplist in step
        // (`MemTable::insert_many`).
        active.insert_many(flat.zip(hints).enumerate().map(|(i, ((kind, k, v), h))| {
            bytes += k.len() + v.len();
            (k.as_slice(), base + 1 + i as u64, *kind, v.as_slice(), h)
        }));
        if let (Some(tw), Some(te), Some(tm)) = (tw, te, tm) {
            self.stats
                .wp_wal_ns
                .fetch_add((tm - tw).as_nanos() as u64, AO::Relaxed);
            self.stats
                .wp_wal_encode_ns
                .fetch_add((te - tw).as_nanos() as u64, AO::Relaxed);
            self.stats
                .wp_mem_ns
                .fetch_add(rt::elapsed(tm).as_nanos() as u64, AO::Relaxed);
        }
        w.last_seq = base + n;
        // Publish only after every insert: a reader at `visible_seq` sees a
        // whole group or none of it.
        self.visible_seq.store(base + n, AO::Release);
        self.stats.user_bytes.fetch_add(bytes as u64, AO::Relaxed);
        self.stats.group_commits.fetch_add(1, AO::Relaxed);
        if active.approximate_bytes() >= self.opts.memtable_size {
            self.rotate(w)?;
        }
        Ok(())
    }

    /// Back-pressure: block while too many memtables or L0 files are pending,
    /// and add a 1 ms delay once per write when L0 is getting deep.
    fn maybe_stall(&self) -> Result<()> {
        let mut delayed = false;
        loop {
            let imm = self.mem.read().imm.len();
            let l0 = self.versions.l0_count();
            if imm >= self.opts.max_immutable_memtables || l0 >= self.opts.l0_stop_trigger {
                let t = rt::now();
                let mut bg = rt::lock(&self.bg);
                self.check_bg_error(&bg)?;
                self.bg_cv.notify_all();
                self.done_cv.wait_for(&mut bg, Duration::from_millis(10));
                drop(bg);
                self.stats.stalls.fetch_add(1, AO::Relaxed);
                self.stats
                    .stall_micros
                    .fetch_add((rt::now() - t).as_micros() as u64, AO::Relaxed);
                continue;
            }
            if l0 >= self.opts.l0_slowdown_trigger && !delayed {
                delayed = true;
                rt::sleep(Duration::from_millis(1));
                continue;
            }
            return Ok(());
        }
    }

    /// Make the active memtable immutable and start a new WAL. Caller holds
    /// the writer lock.
    fn rotate(&self, w: &mut Writer) -> Result<()> {
        // A log whose failed write could not be cut back may end in that
        // write's remains, whole batches included. A new log would take
        // writes that reuse those batches' sequence numbers, and a crash
        // before the old log is flushed away would replay both. So a
        // poisoned log gets no successor: nothing is written until the
        // database is reopened and recovery has read the old log.
        if w.wal.is_poisoned() {
            return Err(Error::Io(std::io::Error::other(
                "an earlier WAL write failed and could not be undone; reopen the database",
            )));
        }
        let new_log = self.versions.new_file_number();
        let new_wal = WalWriter::create(&wal_path(&self.dir, new_log), self.opts.sync)?;
        let old = std::mem::replace(&mut w.wal, new_wal);
        self.stats
            .wal_bytes
            .fetch_add(old.bytes_written(), AO::Relaxed);
        self.stats.wal_active_bytes.store(0, AO::Relaxed);
        {
            let mut m = self.mem.write();
            let old_mem = std::mem::replace(&mut m.active, Arc::new(MemTable::new(new_log)));
            m.imm.push(old_mem);
        }
        // Notify under `bg`. The flush thread checks `imm` while holding
        // `bg` and then waits; without the lock, this notification could
        // land between its check and its wait and be lost, leaving the
        // memtable unflushed and `flush()` waiting for good.
        {
            // The `lost-wakeup` negative control notifies without the lock,
            // as before the fix, so that the simulation must find the hang.
            let _bg = (!crate::broken("lost-wakeup")).then(|| rt::lock(&self.bg));
            self.bg_cv.notify_all();
        }
        #[cfg(test)]
        race_hook(&self.race.rotated);
        Ok(())
    }

    /// Newest version of `key` at or below `snapshot`: `(seq, Some(value))`
    /// for a put, `(seq, None)` for a tombstone, `None` if no version exists.
    pub(crate) fn lookup(
        &self,
        key: &[u8],
        snapshot: u64,
    ) -> Result<Option<(u64, Option<Vec<u8>>)>> {
        if !self.bounds.read().contains(key) && !self.bounds_exempt(key) {
            return Ok(None);
        }
        let (active, imm) = {
            let m = self.mem.read();
            (m.active.clone(), m.imm.clone())
        };
        if let Some(r) = active.get_with_seq(key, snapshot) {
            return Ok(Some(r));
        }
        for m in imm.iter().rev() {
            if let Some(r) = m.get_with_seq(key, snapshot) {
                return Ok(Some(r));
            }
        }
        let v = self.versions.current();
        let target = make_internal_key(key, snapshot, Kind::Put);
        // L0 files overlap and are newest-first; the first hit is the newest
        // version at or below the snapshot only if no newer L0 file holds
        // one, which the ordering of `levels[0]` (newest first) guarantees
        // for versions above the snapshot too, since those sort before
        // `target` and are skipped by the seek.
        for f in &v.levels[0] {
            if !f.meta.overlaps(Some(key), Some(key)) {
                continue;
            }
            if let Some(r) = self.get_from_table(f.meta.number, key, &target)? {
                return Ok(Some(r));
            }
        }
        for level in 1..v.levels.len() {
            if let Some(f) = v.find_file(level, key) {
                if let Some(r) = self.get_from_table(f.meta.number, key, &target)? {
                    return Ok(Some(r));
                }
            }
        }
        Ok(None)
    }

    /// Run a read that holds no snapshot at the newest visible sequence.
    ///
    /// Such a read loads its sequence and then pins the memtables and
    /// files, in two steps. A flush or compaction that starts after the
    /// first step has a floor above the read's sequence, and may drop the
    /// very version the read should return; if it also installs its files
    /// before the second step, the read would pin files without that
    /// version and answer with an older one, or with nothing. The floor of
    /// every such install is published in `drop_floor` before its files
    /// are visible, so a read that finds it above its own sequence may have
    /// pinned them: it runs again, at a sequence that is now at or above
    /// that floor. A read whose sequence is at or above the floor loses
    /// nothing, because every dropped version had a newer one at or below
    /// the floor.
    fn read_latest<T>(&self, mut read: impl FnMut(u64) -> Result<T>) -> Result<T> {
        loop {
            let seq = self.visible_seq.load(AO::Acquire);
            #[cfg(test)]
            race_hook(&self.race.read_seq_loaded);
            let out = read(seq)?;
            if self.drop_floor.load(AO::Acquire) <= seq {
                return Ok(out);
            }
        }
    }

    /// Publish `floor` before installing files written under it.
    pub(crate) fn raise_drop_floor(&self, floor: u64) {
        self.drop_floor.fetch_max(floor, AO::AcqRel);
    }

    /// Smallest live snapshot sequence, or the current visible sequence when
    /// there is none: compaction may drop any version shadowed by a newer
    /// one at or below this.
    pub(crate) fn smallest_snapshot(&self) -> u64 {
        let snaps = self.snapshots.lock();
        match snaps.keys().next() {
            Some(s) => *s,
            None => self.visible_seq.load(AO::Acquire),
        }
    }

    fn release_snapshot(&self, seq: u64) {
        let mut s = self.snapshots.lock();
        if let Some(n) = s.get_mut(&seq) {
            *n -= 1;
            if *n == 0 {
                s.remove(&seq);
            }
        }
    }

    /// Version of `key` at or below the seek `target` in one table:
    /// `Some((seq, Some(v)))` live, `Some((seq, None))` tombstone, `None`
    /// not in this table.
    fn get_from_table(
        &self,
        number: u64,
        key: &[u8],
        target: &[u8],
    ) -> Result<Option<(u64, Option<Vec<u8>>)>> {
        let t = self.opener.open_table(number)?;
        if !t.may_contain(key) {
            self.stats.bloom_rejects.fetch_add(1, AO::Relaxed);
            return Ok(None);
        }
        self.stats.table_reads.fetch_add(1, AO::Relaxed);
        match t.get(target)? {
            Some((ikey, value)) if user_key(&ikey) == key => match decode_trailer(&ikey) {
                Some((seq, Kind::Put)) => Ok(Some((seq, Some(value)))),
                Some((seq, Kind::Delete)) => Ok(Some((seq, None))),
                None => corrupt(format!("bad key trailer in table {number}")),
            },
            _ => Ok(None),
        }
    }

    fn bounds_exempt(&self, key: &[u8]) -> bool {
        self.opts
            .bounds_exempt_prefix
            .as_deref()
            .is_some_and(|p| key.starts_with(p))
    }

    fn scan_at(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        snapshot: u64,
    ) -> Result<DbIterator> {
        let (cs, ce) = self.bounds.read().clip(start, end);
        self.scan_range(cs, ce, snapshot)
    }

    fn scan_range(
        &self,
        cs: Option<Vec<u8>>,
        ce: Option<Vec<u8>>,
        snapshot: u64,
    ) -> Result<DbIterator> {
        self.scan_range_with(cs, ce, snapshot, false)
    }

    /// `scan_range`; with `keys_only` the tables are walked with
    /// `TableKeyIter` and the iterator's values come back empty.
    fn scan_range_with(
        &self,
        cs: Option<Vec<u8>>,
        ce: Option<Vec<u8>>,
        snapshot: u64,
        keys_only: bool,
    ) -> Result<DbIterator> {
        let (start, end) = (cs.as_deref(), ce.as_deref());
        let (active, imm) = {
            let m = self.mem.read();
            (m.active.clone(), m.imm.clone())
        };
        let v = self.versions.current();
        let mut children: Vec<Box<dyn InternalIterator>> = Vec::new();
        children.push(Box::new(active.iter()));
        for m in imm.iter().rev() {
            children.push(Box::new(m.iter()));
        }
        for f in &v.levels[0] {
            if f.meta.overlaps(start, end) {
                let table = self.opener.open_table(f.meta.number)?;
                children.push(if keys_only {
                    Box::new(table.key_iter())
                } else {
                    Box::new(table.iter())
                });
            }
        }
        for level in 1..v.levels.len() {
            let files = v.overlapping(level, start, end);
            if !files.is_empty() {
                let source = self.opener.clone();
                children.push(if keys_only {
                    Box::new(LevelIter::<TableKeyIter>::new(files, source))
                } else {
                    Box::new(LevelIter::<TableIter>::new(files, source))
                });
            }
        }
        let mut merge = MergeIterator::new(children);
        match start {
            Some(s) => merge.seek(&seek_key(s))?,
            None => merge.seek_to_first()?,
        }
        Ok(DbIterator {
            inner: merge,
            end: end.map(|e| e.to_vec()),
            snapshot,
            last_ukey: None,
            done: false,
            keys_only,
            _version: v,
        })
    }

    pub(crate) fn stats_snapshot(&self) -> StatsSnapshot {
        let s = &self.stats;
        let wal = s.wal_bytes.load(AO::Relaxed) + s.wal_active_bytes.load(AO::Relaxed);
        let user = s.user_bytes.load(AO::Relaxed);
        let flush = s.flush_bytes.load(AO::Relaxed);
        let cw = s.compaction_write_bytes.load(AO::Relaxed);
        let v = self.versions.current();
        StatsSnapshot {
            user_bytes: user,
            wal_bytes: wal,
            flush_bytes: flush,
            compaction_read_bytes: s.compaction_read_bytes.load(AO::Relaxed),
            compaction_write_bytes: cw,
            flushes: s.flushes.load(AO::Relaxed),
            compactions: s.compactions.load(AO::Relaxed),
            trivial_moves: s.trivial_moves.load(AO::Relaxed),
            stalls: s.stalls.load(AO::Relaxed),
            stall_micros: s.stall_micros.load(AO::Relaxed),
            bloom_rejects: s.bloom_rejects.load(AO::Relaxed),
            table_reads: s.table_reads.load(AO::Relaxed),
            group_commits: s.group_commits.load(AO::Relaxed),
            wp_groups: s.wp_groups.load(AO::Relaxed),
            wp_lock_wait_ns: s.wp_lock_wait_ns.load(AO::Relaxed),
            wp_group_ns: s.wp_group_ns.load(AO::Relaxed),
            wp_wal_ns: s.wp_wal_ns.load(AO::Relaxed),
            wp_wal_encode_ns: s.wp_wal_encode_ns.load(AO::Relaxed),
            wp_mem_ns: s.wp_mem_ns.load(AO::Relaxed),
            wp_wake_ns: s.wp_wake_ns.load(AO::Relaxed),
            wp_turn_ns: s.wp_turn_ns.load(AO::Relaxed),
            hs_leader_spun: s.hs_leader_spun.load(AO::Relaxed),
            hs_leader_parked: s.hs_leader_parked.load(AO::Relaxed),
            hs_follower_spun: s.hs_follower_spun.load(AO::Relaxed),
            hs_follower_parked: s.hs_follower_parked.load(AO::Relaxed),
            write_amplification: if user == 0 {
                0.0
            } else {
                (wal + flush + cw) as f64 / user as f64
            },
            levels: (0..v.levels.len())
                .map(|l| (v.levels[l].len(), v.level_bytes(l)))
                .collect(),
            compaction_by_level: s
                .by_level
                .iter()
                .take(v.levels.len().min(s.by_level.len()))
                .map(|c| LevelCompactionStats {
                    compactions: c.compactions.load(AO::Relaxed),
                    read_input_bytes: c.read_input_bytes.load(AO::Relaxed),
                    read_parent_bytes: c.read_parent_bytes.load(AO::Relaxed),
                    write_bytes: c.write_bytes.load(AO::Relaxed),
                    moved_bytes: c.moved_bytes.load(AO::Relaxed),
                })
                .collect(),
            picks: s
                .pick_trace
                .lock()
                .as_ref()
                .map(|(_, p)| p.clone())
                .unwrap_or_default(),
        }
    }

    // ---- background threads -------------------------------------------

    fn flush_loop(self: Arc<Self>) {
        loop {
            let imm = {
                let mut bg = rt::lock(&self.bg);
                loop {
                    if let Some(m) = self.mem.read().imm.first().cloned() {
                        break Some(m);
                    }
                    if bg.shutdown {
                        break None;
                    }
                    #[cfg(test)]
                    race_hook(&self.race.flusher_window);
                    self.bg_cv.wait(&mut bg);
                }
            };
            let Some(imm) = imm else { return };
            #[cfg(test)]
            race_hook(&self.race.flusher_working);
            if let Err(e) = self.flush_memtable(&imm) {
                self.set_bg_error(&e);
                self.done_cv.notify_all();
                rt::sleep(Duration::from_millis(100));
                if rt::lock(&self.bg).shutdown {
                    return;
                }
                continue;
            }
            // Under `bg`, for the same reason as in `rotate`: `flush()`,
            // `checkpoint()` and `split()` check `imm` while holding
            // `bg` and then wait on `done_cv`.
            {
                // The `lost-wakeup` negative control notifies without the lock,
                // as before the fix, so that the simulation must find the hang.
                let _bg = (!crate::broken("lost-wakeup")).then(|| rt::lock(&self.bg));
                self.done_cv.notify_all();
                self.bg_cv.notify_all(); // compaction may now be needed
            }
            #[cfg(test)]
            race_hook(&self.race.flusher_notified);
        }
    }

    fn flush_memtable(&self, imm: &Arc<MemTable>) -> Result<()> {
        // A simulation can fail the flush here, as a full or failing disk
        // would: the error stops later writes (`check_bg_error`).
        if rt::io_fault("flush") {
            return Err(Error::Io(std::io::Error::other("injected flush failure")));
        }
        // Rotation waits for every group in flight (`settle`), so nothing
        // in an immutable memtable is above what readers may see. An entry
        // that is would be a write not yet published, or failed.
        let visible = self.visible_seq.load(AO::SeqCst);
        if imm.max_seq() > visible {
            return corrupt(format!(
                "memtable {} holds sequence {} above the published {visible}",
                imm.log_number,
                imm.max_seq()
            ));
        }
        let number = self.versions.new_file_number();
        let floor = self.smallest_snapshot();
        let meta = write_memtable(&self.dir, &self.opts, number, imm, floor)?;
        self.stats.flush_bytes.fetch_add(meta.size, AO::Relaxed);
        self.stats.flushes.fetch_add(1, AO::Relaxed);
        let mut edit = VersionEdit::default();
        edit.added.push((0, meta));
        edit.last_sequence = Some(imm.max_seq());
        edit.log_number = {
            let m = self.mem.read();
            Some(
                m.imm
                    .iter()
                    .filter(|x| !Arc::ptr_eq(x, imm))
                    .map(|x| x.log_number)
                    .chain(std::iter::once(m.active.log_number))
                    .min()
                    .unwrap(),
            )
        };
        self.raise_drop_floor(floor);
        self.versions.log_and_apply(edit)?;
        self.mem.write().imm.retain(|x| !Arc::ptr_eq(x, imm));
        let _ = fs::remove_file(wal_path(&self.dir, imm.log_number));
        Ok(())
    }

    fn compaction_loop(self: Arc<Self>) {
        crate::cache::set_thread_source(crate::cache::Source::Compaction);
        loop {
            {
                let mut bg = rt::lock(&self.bg);
                loop {
                    if bg.shutdown {
                        return;
                    }
                    if bg.error.is_none()
                        && !self.opts.disable_auto_compaction
                        && self.needs_compaction()
                    {
                        break;
                    }
                    self.bg_cv.wait(&mut bg);
                }
                bg.compactions_running += 1;
            }
            let r = self.compact_once();
            rt::lock(&self.bg).compactions_running -= 1;
            // Another thread may have been waiting for this one's files.
            // These notify outside `bg`, unlike rotate() and the flush
            // thread, and a lost one does no lasting harm: compact_all()
            // waits on `compactions_running`, which changed under `bg`
            // just above; a compaction thread that misses this wakeup is
            // woken by the next flush or rotation; and a stalled writer's
            // wait is timed (10 ms).
            self.bg_cv.notify_all();
            self.done_cv.notify_all();
            if let Err(e) = r {
                self.set_bg_error(&e);
                rt::sleep(Duration::from_millis(100));
            }
        }
    }
}

/// User-facing ordered iterator: newest version per key, tombstones hidden.
/// One operation in a [`Db::write_batch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOp {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

/// A point-in-time view; see [`Db::snapshot`]. Dropping it lets compaction
/// reclaim the versions only it could see.
pub struct Snapshot {
    pub(crate) seq: u64,
    db: Arc<DbInner>,
}

impl Snapshot {
    pub fn sequence(&self) -> u64 {
        self.seq
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.db.release_snapshot(self.seq);
    }
}

pub struct DbIterator {
    inner: MergeIterator,
    end: Option<Vec<u8>>,
    snapshot: u64,
    last_ukey: Option<Vec<u8>>,
    done: bool,
    /// Yield every value as empty: the tables under `inner` do not read
    /// the values they can skip.
    keys_only: bool,
    /// Keeps the files alive for the life of the iterator.
    _version: Arc<crate::version::Version>,
}

/// The keys of a scan; see [`Db::scan_keys_at`].
pub struct DbKeyIterator(DbIterator);

impl Iterator for DbKeyIterator {
    type Item = Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|kv| kv.map(|(k, _)| k))
    }
}

impl DbIterator {
    fn find_next(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        while self.inner.valid() {
            let ikey = self.inner.key();
            let uk = user_key(ikey);
            if let Some(end) = &self.end {
                if uk >= end.as_slice() {
                    return Ok(None);
                }
            }
            let Some((seq, kind)) = decode_trailer(ikey) else {
                return corrupt("bad key trailer during scan");
            };
            if seq > self.snapshot || self.last_ukey.as_deref() == Some(uk) {
                self.inner.next()?;
                continue;
            }
            self.last_ukey = Some(uk.to_vec());
            match kind {
                Kind::Delete => {
                    self.inner.next()?;
                }
                Kind::Put => {
                    let value = if self.keys_only {
                        Vec::new()
                    } else {
                        self.inner.value().to_vec()
                    };
                    let out = (uk.to_vec(), value);
                    self.inner.next()?;
                    return Ok(Some(out));
                }
            }
        }
        Ok(None)
    }
}

impl Iterator for DbIterator {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match crate::cache::with_source(crate::cache::Source::Scan, || self.find_next()) {
            Ok(Some(kv)) => Some(Ok(kv)),
            Ok(None) => {
                self.done = true;
                None
            }
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
        }
    }
}

/// The table files of a [`Db::checkpoint`], kept on disk while this lives.
pub struct Checkpoint {
    _version: Arc<crate::version::Version>,
    src: PathBuf,
    /// `(file number, bytes)` of every table in the checkpoint.
    pub tables: Vec<(u64, u64)>,
    /// Highest sequence number the checkpoint contains.
    pub last_sequence: u64,
}

impl Checkpoint {
    /// Path of table `number` in the source engine directory.
    pub fn source(&self, number: u64) -> PathBuf {
        table_path(&self.src, number)
    }

    /// Path of table `number` inside a checkpoint directory.
    pub fn target(dest: &Path, number: u64) -> PathBuf {
        table_path(dest, number)
    }

    pub fn bytes(&self) -> u64 {
        self.tables.iter().map(|(_, b)| b).sum()
    }

    /// Finish the checkpoint on the same file system by hard-linking every
    /// table (tables are immutable, so a link is a point-in-time copy).
    pub fn link_into(&self, dest: &Path) -> Result<()> {
        for (n, _) in &self.tables {
            fs::hard_link(self.source(*n), Self::target(dest, *n))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod race_tests {
    //! A notification sent without the lock its waiter checks under is
    //! lost if it lands between the waiter's check and its wait. A macOS CI
    //! run hung for 45 minutes in `flush()` that way (Dec 6, run
    //! 47632643868; docs/flakes.md). Each test uses `RaceHooks` to hold one
    //! side inside the other's window, and checks that it got there: the
    //! notifier is held until the waiter has checked, so without the fix
    //! the notification always lands in the window and the waiter hangs.
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::sync::Mutex as StdMutex;

    /// How long a side inside a window waits for the other side's
    /// notification. With the fix the notifier blocks on `bg` meanwhile,
    /// so this always runs out; without it, the notification arrives.
    const WINDOW: Duration = Duration::from_millis(300);

    /// A one-shot signal between the two sides.
    #[derive(Clone)]
    struct Signal(
        Arc<StdMutex<Option<mpsc::Sender<()>>>>,
        Arc<StdMutex<mpsc::Receiver<()>>>,
    );

    impl Signal {
        fn new() -> Signal {
            let (tx, rx) = mpsc::channel();
            Signal(
                Arc::new(StdMutex::new(Some(tx))),
                Arc::new(StdMutex::new(rx)),
            )
        }
        /// Send once; later calls do nothing.
        fn send(&self) {
            if let Some(tx) = self.0.lock().unwrap().take() {
                let _ = tx.send(());
            }
        }
        /// Whether the signal came within `d`.
        fn wait(&self, d: Duration) -> bool {
            self.1.lock().unwrap().recv_timeout(d).is_ok()
        }
    }

    fn hook(f: impl Fn() + Send + Sync + 'static) -> Option<RaceHook> {
        Some(Arc::new(f))
    }

    /// Run `f(db)` on a thread of its own; whether it returned within 5 s.
    fn returns(db: &Arc<Db>, f: impl FnOnce(&Db) -> Result<()> + Send + 'static) -> bool {
        let (tx, rx) = mpsc::channel();
        let d = db.clone();
        std::thread::spawn(move || {
            let _ = tx.send(f(&d));
        });
        matches!(rx.recv_timeout(Duration::from_secs(5)), Ok(Ok(())))
    }

    #[test]
    fn a_flush_finishing_inside_the_waiters_window_still_wakes_it() {
        // The flush thread may not flush until `flush()` has checked
        // `imm` and is inside its window; `flush()` then waits there for
        // the flush thread's notification before it waits on `done_cv`.
        let checked = Signal::new();
        let notified = Signal::new();
        let held = Arc::new(AtomicBool::new(false));
        let race = RaceHooks {
            flusher_working: hook({
                let (checked, held) = (checked.clone(), held.clone());
                move || held.store(checked.wait(Duration::from_secs(5)), Ordering::SeqCst)
            }),
            waiter_window: hook({
                let (checked, notified) = (checked.clone(), notified.clone());
                move || {
                    checked.send();
                    notified.wait(WINDOW);
                }
            }),
            flusher_notified: hook({
                let notified = notified.clone();
                move || notified.send()
            }),
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open_with(dir.path(), Options::default(), race).unwrap());
        db.put(b"k", b"v").unwrap();
        let ok = returns(&db, |d| d.flush());
        assert!(
            held.load(Ordering::SeqCst),
            "the flush thread finished before flush() checked imm: the window was missed"
        );
        if !ok {
            // Threads are stuck holding the engine: do not wait on them.
            std::mem::forget(db);
            std::mem::forget(dir);
            panic!("flush() never returned: its wakeup was lost");
        }
    }

    #[test]
    fn a_rotation_inside_the_flush_threads_window_still_wakes_it() {
        // The flush thread starts idle. Once it has checked `imm` and is
        // inside its window, `flush()` rotates; the flush thread waits
        // there for the rotation's notification before waiting on `bg_cv`.
        let checked = Signal::new();
        let rotated = Signal::new();
        let race = RaceHooks {
            flusher_window: hook({
                let (checked, rotated) = (checked.clone(), rotated.clone());
                move || {
                    checked.send();
                    rotated.wait(WINDOW);
                }
            }),
            rotated: hook({
                let rotated = rotated.clone();
                move || rotated.send()
            }),
            ..Default::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open_with(dir.path(), Options::default(), race).unwrap());
        assert!(
            checked.wait(Duration::from_secs(5)),
            "the flush thread never reached its window"
        );
        db.put(b"k", b"v").unwrap();
        if !returns(&db, |d| d.flush()) {
            std::mem::forget(db);
            std::mem::forget(dir);
            panic!("flush() never returned: the flush thread missed the rotation");
        }
    }
    /// A hook that holds the first read to reach it, after that read has
    /// loaded its sequence: it signals `loaded` and waits for `go`.
    fn hold_first_read(loaded: &Signal, go: &Signal) -> (Arc<AtomicBool>, RaceHooks) {
        let armed = Arc::new(AtomicBool::new(false));
        let race = RaceHooks {
            read_seq_loaded: hook({
                let (armed, loaded, go) = (armed.clone(), loaded.clone(), go.clone());
                move || {
                    if armed.swap(false, Ordering::SeqCst) {
                        loaded.send();
                        go.wait(Duration::from_secs(5));
                    }
                }
            }),
            ..Default::default()
        };
        (armed, race)
    }

    fn entries(db: &Db, level: usize) -> Vec<u64> {
        let v = db.inner.versions.current();
        v.levels[level].iter().map(|f| f.meta.num_entries).collect()
    }

    /// A read loads its sequence, then pins the memtables and files. Here
    /// a key is overwritten and flushed between the two steps: the flush
    /// keeps only the new version, which is above the read's sequence, so
    /// the files the read pins hold nothing it may see. It must notice and
    /// read again, not answer that the key is absent.
    #[test]
    fn a_read_that_pins_after_a_flush_dropped_its_version_reads_again() {
        for scan in [false, true] {
            let (loaded, go) = (Signal::new(), Signal::new());
            let (armed, race) = hold_first_read(&loaded, &go);
            let dir = tempfile::tempdir().unwrap();
            let db = Arc::new(Db::open_with(dir.path(), Options::small_for_tests(), race).unwrap());
            db.put(b"k", b"old").unwrap();
            armed.store(true, Ordering::SeqCst);
            let reader = std::thread::spawn({
                let db = db.clone();
                move || -> Result<Option<Vec<u8>>> {
                    if scan {
                        let mut it = db.scan(None, None)?;
                        Ok(it.next().transpose()?.map(|(_, v)| v))
                    } else {
                        db.get(b"k")
                    }
                }
            });
            assert!(loaded.wait(Duration::from_secs(5)), "the read never ran");
            db.put(b"k", b"new").unwrap();
            db.flush().unwrap();
            assert_eq!(entries(&db, 0), [1], "the flush kept one version");
            go.send();
            let got = reader.join().unwrap().unwrap();
            assert_eq!(got.as_deref(), Some(&b"new"[..]), "scan: {scan}");
        }
    }

    /// The same for a compaction. A snapshot keeps the flush from dropping
    /// anything; once it is released, a compaction merges the two files
    /// and drops the old version under a floor above the read's sequence.
    #[test]
    fn a_read_that_pins_after_a_compaction_dropped_its_version_reads_again() {
        let (loaded, go) = (Signal::new(), Signal::new());
        let (armed, race) = hold_first_read(&loaded, &go);
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            l0_compaction_trigger: 2,
            disable_auto_compaction: true,
            ..Options::small_for_tests()
        };
        let db = Arc::new(Db::open_with(dir.path(), opts, race).unwrap());
        db.put(b"k", b"old").unwrap();
        db.flush().unwrap();
        let snap = db.snapshot();
        armed.store(true, Ordering::SeqCst);
        let reader = std::thread::spawn({
            let db = db.clone();
            move || db.get(b"k")
        });
        assert!(loaded.wait(Duration::from_secs(5)), "the read never ran");
        db.put(b"k", b"new").unwrap();
        db.flush().unwrap();
        assert_eq!(entries(&db, 0), [1, 1]);
        assert_eq!(
            db.inner.drop_floor.load(AO::Acquire),
            snap.sequence(),
            "the flushes ran under the snapshot's floor"
        );
        drop(snap);
        db.compact_all().unwrap();
        assert!(entries(&db, 0).is_empty());
        assert_eq!(entries(&db, 1), [1], "the compaction kept one version");
        go.send();
        let got = reader.join().unwrap().unwrap();
        assert_eq!(got.as_deref(), Some(&b"new"[..]));
    }

    #[test]
    fn the_drop_floor_never_goes_down() {
        // A compaction computes its floor when it starts and publishes it
        // when it installs; a flush that started later can publish a higher
        // one first. The lower one arriving second must not lower the
        // floor, or a read pinned between the two would not read again.
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        db.inner.raise_drop_floor(100);
        db.inner.raise_drop_floor(90);
        assert_eq!(db.inner.drop_floor.load(AO::Acquire), 100);
        db.inner.raise_drop_floor(120);
        assert_eq!(db.inner.drop_floor.load(AO::Acquire), 120);
    }

    /// What a flush writes: one version of a key overwritten in the
    /// memtable, unless a snapshot can still see an older one.
    #[test]
    fn a_flush_writes_only_the_versions_a_reader_can_see() {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            disable_auto_compaction: true,
            ..Options::small_for_tests()
        };
        let db = Db::open(dir.path(), opts).unwrap();
        // No snapshot: three writes of one key and a delete of another
        // reach the disk as one put and one tombstone.
        for v in [&b"1"[..], b"2", b"3"] {
            db.put(b"a", v).unwrap();
        }
        db.put(b"b", b"x").unwrap();
        db.delete(b"b").unwrap();
        db.flush().unwrap();
        assert_eq!(entries(&db, 0), [2]);
        assert_eq!(db.get(b"a").unwrap().as_deref(), Some(&b"3"[..]));
        assert_eq!(db.get(b"b").unwrap(), None);

        // The tombstone is kept even when it is all that is left of a key
        // in its memtable: it hides the put in the file below.
        db.put(b"c", b"below").unwrap();
        db.flush().unwrap();
        db.put(b"c", b"above").unwrap();
        db.delete(b"c").unwrap();
        db.flush().unwrap();
        assert_eq!(entries(&db, 0)[0], 1, "newest file: the tombstone alone");
        assert_eq!(db.get(b"c").unwrap(), None);

        // A snapshot between the writes: the version it sees is kept, the
        // one before it is dropped, and so is nothing after it.
        db.put(b"d", b"1").unwrap();
        db.put(b"d", b"2").unwrap();
        let snap = db.snapshot();
        db.put(b"d", b"3").unwrap();
        db.put(b"d", b"4").unwrap();
        db.flush().unwrap();
        assert_eq!(entries(&db, 0)[0], 3, "4, 3 and 2: not 1");
        assert_eq!(db.get_at(&snap, b"d").unwrap().as_deref(), Some(&b"2"[..]));
        assert_eq!(db.get(b"d").unwrap().as_deref(), Some(&b"4"[..]));
    }

    /// A flushed file records its first and last user key outside the
    /// exempt prefix, which compaction reads after a split to decide
    /// whether the file holds the other side's keys. Only keys the flush
    /// writes count, and a file of exempt keys alone records none.
    #[test]
    fn a_flush_records_the_first_and_last_plain_key_it_writes() {
        use crate::version::PlainKeys;
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            disable_auto_compaction: true,
            bounds_exempt_prefix: Some(b"\x00\x00".to_vec()),
            ..Options::small_for_tests()
        };
        let db = Db::open(dir.path(), opts).unwrap();
        let newest = |db: &Db| db.inner.versions.current().levels[0][0].meta.plain.clone();
        // An exempt key below the plain ones (the prefix sorts first), and
        // the plain keys at both ends overwritten, so the flush drops two
        // versions of each.
        db.put(b"\x00\x00a", b"r").unwrap();
        for v in [&b"1"[..], b"2", b"3"] {
            db.put(b"b", v).unwrap();
        }
        db.put(b"m", b"1").unwrap();
        for v in [&b"1"[..], b"2", b"3"] {
            db.put(b"y", v).unwrap();
        }
        db.flush().unwrap();
        assert_eq!(entries(&db, 0), [4], "one version of each key");
        assert_eq!(newest(&db), PlainKeys::Range(b"b".to_vec(), b"y".to_vec()));

        // Only exempt keys: none recorded, not Unknown.
        db.put(b"\x00\x00b", b"r").unwrap();
        db.put(b"\x00\x00c", b"r").unwrap();
        db.put(b"\x00\x00c", b"s").unwrap();
        db.flush().unwrap();
        assert_eq!(newest(&db), PlainKeys::None);
    }

    /// Recovery flushes what the write-ahead log held: the newest version
    /// of each key is enough, since no reader predates the restart.
    #[test]
    fn recovery_writes_the_newest_version_of_each_key() {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
            for v in [&b"1"[..], b"2", b"3"] {
                db.put(b"a", v).unwrap();
            }
            db.put(b"b", b"x").unwrap();
            // Dropped without a flush: the writes are only in the log.
        }
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        assert_eq!(entries(&db, 0), [2]);
        assert_eq!(db.get(b"a").unwrap().as_deref(), Some(&b"3"[..]));
        assert_eq!(db.get(b"b").unwrap().as_deref(), Some(&b"x"[..]));
    }
}

#[cfg(test)]
mod write_path_timing_tests {
    use super::*;

    fn concurrent_puts(db: &Arc<Db>, threads: usize, each: usize) {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let db = db.clone();
                std::thread::spawn(move || {
                    for i in 0..each {
                        db.put(format!("k{t:02}-{i:06}").as_bytes(), b"value")
                            .unwrap();
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
    }

    fn timed_db(dir: &Path, sync: SyncPolicy) -> Arc<Db> {
        let opts = Options {
            sync,
            ..Options::default()
        };
        let db = Arc::new(Db::open(dir, opts).unwrap());
        db.time_write_path(true);
        db
    }

    /// Small records into a memtable already holding 400,000: each insert
    /// searches a deep skiplist, while encoding the same records for the WAL
    /// copies a few bytes each. The inserts must be timed as the memtable's:
    /// more than 1.5 times the encoding. Measured: 41.6 to 70.4 times in
    /// release builds on a Linux runner and an Apple M4, 3.5 to 4.0 in a debug
    /// build on the M4 (encoding is not optimized there); inserts timed as WAL
    /// leave the memtable timer near zero. The comparison was with the whole
    /// WAL time until one slow `write` on a CI runner made the WAL side 1.8
    /// times the memtable's (docs/flakes.md, 2026-12-19); the encoding is CPU
    /// work on the same records, which no disk can slow.
    #[test]
    fn inserts_into_a_full_memtable_are_memtable_time_not_wal_time() {
        let dir = tempfile::tempdir().unwrap();
        let db = timed_db(dir.path(), SyncPolicy::Never);
        let key = |i: u32| format!("{:08x}", i.wrapping_mul(2_654_435_761)).into_bytes();
        let batch = |from: u32, n: u32| {
            (from..from + n)
                .map(|i| WriteOp::Put(key(i), b"v".to_vec()))
                .collect()
        };
        db.time_write_path(false);
        for b in 0..40 {
            db.write_batch(batch(b * 10_000, 10_000)).unwrap();
        }
        db.time_write_path(true);
        for b in 40..44 {
            db.write_batch(batch(b * 10_000, 10_000)).unwrap();
        }
        let s = db.stats();
        assert_eq!((s.flushes, s.wp_groups), (0, 4), "{s:?}");
        assert!(
            2 * s.wp_mem_ns > 3 * s.wp_wal_encode_ns,
            "memtable inserts timed as WAL? {s:?}"
        );
    }

    /// Every write fsyncs: the `write` call and its sync dwarf encoding one
    /// record and inserting it. Several writers queue behind the sync, so
    /// leaders wait for the writer lock far longer than they take to wake
    /// their followers, and that wait is outside the group: the groups,
    /// serial under the lock, cannot add up to more than the elapsed time.
    #[test]
    fn a_synced_write_is_wal_write_time_and_lock_waits_stay_outside_the_group() {
        let dir = tempfile::tempdir().unwrap();
        let db = timed_db(dir.path(), SyncPolicy::Always);
        let t = std::time::Instant::now();
        concurrent_puts(&db, 4, 100);
        let elapsed = t.elapsed().as_nanos() as u64;
        let s = db.stats();
        let write_call = s.wp_wal_ns - s.wp_wal_encode_ns;
        assert!(write_call > 5 * s.wp_mem_ns, "{s:?}");
        assert!(
            write_call > 5 * s.wp_wal_encode_ns,
            "encoding timed as the write call? {s:?}"
        );
        assert!(
            s.wp_lock_wait_ns > 2 * s.wp_wake_ns,
            "wake timed as the lock wait? {s:?}"
        );
        assert!(
            s.wp_group_ns <= elapsed,
            "the lock wait counted in the group? {s:?} elapsed {elapsed}"
        );
        assert!(
            s.wp_lock_wait_ns + s.wp_group_ns > elapsed,
            "{s:?} elapsed {elapsed}"
        );
    }

    #[test]
    fn timing_is_off_by_default_and_counts_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(dir.path(), Options::default()).unwrap());
        concurrent_puts(&db, 4, 200);
        let s = db.stats();
        assert!(s.group_commits > 0);
        let all = [
            s.wp_groups,
            s.wp_lock_wait_ns,
            s.wp_group_ns,
            s.wp_wal_ns,
            s.wp_wal_encode_ns,
            s.wp_mem_ns,
            s.wp_wake_ns,
        ];
        assert_eq!(all, [0; 7], "{s:?}");
    }

    /// Every group is timed. A synced group's WAL write and inserts are
    /// inside its time under the writer lock; an unsynced group's are
    /// outside it (the lock holds only the reservation), with its wait for
    /// earlier groups timed apart.
    #[test]
    fn timing_counts_every_group_and_its_parts_fit_inside_it() {
        for sync in [SyncPolicy::Always, SyncPolicy::Never] {
            let dir = tempfile::tempdir().unwrap();
            let db = timed_db(dir.path(), sync);
            concurrent_puts(&db, 4, if sync == SyncPolicy::Always { 50 } else { 500 });
            let s = db.stats();
            assert_eq!(s.wp_groups, s.group_commits, "{s:?}");
            assert!(
                s.wp_wal_ns > 0 && s.wp_mem_ns > 0 && s.wp_group_ns > 0,
                "{s:?}"
            );
            assert!(
                s.wp_wal_encode_ns > 0 && s.wp_wal_encode_ns < s.wp_wal_ns,
                "{s:?}"
            );
            match sync {
                SyncPolicy::Always => {
                    assert!(s.wp_wal_ns + s.wp_mem_ns <= s.wp_group_ns, "{s:?}");
                    assert_eq!(s.wp_turn_ns, 0, "{s:?}");
                }
                SyncPolicy::Never => assert!(s.wp_turn_ns > 0, "{s:?}"),
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let db = timed_db(dir.path(), SyncPolicy::Never);
        db.time_write_path(false);
        let before = db.stats().wp_groups;
        concurrent_puts(&db, 2, 50);
        assert_eq!(
            db.stats().wp_groups,
            before,
            "turned off, nothing more is counted"
        );
    }
}

#[cfg(test)]
mod wal_failure_tests {
    use super::*;

    /// One record of a 1-byte key and a 1-byte value.
    const RECORD: u64 = 4 + 4 + 8 + 1 + 4 + 1 + 4 + 1;

    fn log_len(dir: &Path) -> u64 {
        let logs: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "log"))
            .collect();
        assert_eq!(logs.len(), 1, "{logs:?}");
        std::fs::metadata(&logs[0]).unwrap().len()
    }

    fn two_puts() -> Vec<WriteOp> {
        vec![
            WriteOp::Put(b"b".to_vec(), b"2".to_vec()),
            WriteOp::Put(b"c".to_vec(), b"3".to_vec()),
        ]
    }

    fn set_fault(db: &Db, fault: Option<(usize, bool)>) {
        rt::lock(&db.inner.writer).wal.set_fault(fault);
    }

    fn keys(db: &Db) -> Vec<(u8, bool)> {
        b"abcde"
            .iter()
            .map(|k| (*k, db.get(&[*k]).unwrap().is_some()))
            .collect()
    }

    /// A batch's write stops after its first record, and the file is cut
    /// back: the write fails, nothing of it is left, and the database
    /// goes on, through a flush and a reopen.
    #[test]
    fn a_failed_write_that_was_cut_back_leaves_the_db_writable() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::default()).unwrap();
        db.put(b"a", b"1").unwrap();
        let before = log_len(dir.path());
        assert_eq!(before, RECORD);
        set_fault(&db, Some((RECORD as usize, false)));
        assert!(db.write_batch(two_puts()).is_err());
        assert_eq!(log_len(dir.path()), before, "the failed write is cut off");
        set_fault(&db, None);
        db.put(b"d", b"4").unwrap();
        assert_eq!(log_len(dir.path()), before + RECORD);
        let want = vec![
            (b'a', true),
            (b'b', false),
            (b'c', false),
            (b'd', true),
            (b'e', false),
        ];
        assert_eq!(keys(&db), want);
        db.flush().unwrap();
        db.put(b"e", b"5").unwrap();
        drop(db);
        let db = Db::open(dir.path(), Options::default()).unwrap();
        let want = vec![
            (b'a', true),
            (b'b', false),
            (b'c', false),
            (b'd', true),
            (b'e', true),
        ];
        assert_eq!(keys(&db), want);
    }

    /// The cut back fails too. The log now ends in the first record of
    /// the failed batch, so the database takes no write and starts no new
    /// log, by `flush` or otherwise, until it is reopened. The reopen
    /// finds the earlier write and nothing of the failed batch.
    #[test]
    fn a_log_that_could_not_undo_a_failed_write_stops_the_db_until_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::default()).unwrap();
        db.put(b"a", b"1").unwrap();
        set_fault(&db, Some((RECORD as usize, true)));
        assert!(db.write_batch(two_puts()).is_err());
        assert_eq!(
            log_len(dir.path()),
            2 * RECORD,
            "the remains are in the file"
        );
        set_fault(&db, None);
        assert!(db.put(b"d", b"4").is_err());
        let err = db.flush().unwrap_err().to_string();
        assert!(err.contains("reopen the database"), "{err}");
        assert!(db.put(b"e", b"5").is_err());
        assert_eq!(log_len(dir.path()), 2 * RECORD, "one log, nothing added");
        let want = vec![
            (b'a', true),
            (b'b', false),
            (b'c', false),
            (b'd', false),
            (b'e', false),
        ];
        assert_eq!(keys(&db), want);
        drop(db);
        let db = Db::open(dir.path(), Options::default()).unwrap();
        assert_eq!(keys(&db), want);
        db.put(b"e", b"5").unwrap();
        assert_eq!(db.get(b"e").unwrap(), Some(b"5".to_vec()));
    }

    /// Eight writes queue up while the writer is held, so they are one
    /// commit group whatever the machine: one `write(2)` with eight
    /// batches side by side. The log cut at any byte holds each batch
    /// whole or not at all, and every count of whole batches from none to
    /// all is seen, so no flag ties one write to its neighbour's.
    #[test]
    fn every_write_of_one_commit_group_comes_back_whole_or_not_at_all() {
        const WRITERS: usize = 8;
        const KEYS: usize = 3;
        const GROUPS: usize = 3;
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(dir.path(), Options::default()).unwrap());
        for g in 0..GROUPS {
            let before = db.stats().group_commits;
            let held = rt::lock(&db.inner.writer);
            let hs: Vec<_> = (0..WRITERS)
                .map(|t| {
                    let db = db.clone();
                    std::thread::spawn(move || {
                        let ops = (0..KEYS)
                            .map(|k| {
                                let key = format!("g{g}/t{t}/k{k}");
                                WriteOp::Put(key.into_bytes(), vec![b'v'; 9])
                            })
                            .collect();
                        db.write_batch(ops).unwrap();
                    })
                })
                .collect();
            // A writer that died before queueing fails the test here; it
            // does not hang it.
            let t0 = std::time::Instant::now();
            while db.inner.queue.lock().len() < WRITERS {
                assert!(t0.elapsed() < Duration::from_secs(60), "writers queued");
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(held);
            for h in hs {
                h.join().unwrap();
            }
            assert_eq!(db.stats().group_commits - before, 1, "one group");
        }
        let logs: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "log"))
            .collect();
        assert_eq!(logs.len(), 1, "{logs:?}");
        let data = std::fs::read(&logs[0]).unwrap();
        let scratch = tempfile::tempdir().unwrap();
        let p = scratch.path().join("cut.log");
        let mut seen = std::collections::BTreeSet::new();
        for cut in 0..=data.len() {
            std::fs::write(&p, &data[..cut]).unwrap();
            let r = crate::wal::read_wal(&p).unwrap();
            let mut per_batch = std::collections::BTreeMap::new();
            for rec in &r.records {
                // "g0/t3/k1" is of batch "g0/t3".
                *per_batch
                    .entry(rec.key[..rec.key.len() - 3].to_vec())
                    .or_insert(0usize) += 1;
            }
            for (batch, n) in &per_batch {
                let batch = String::from_utf8_lossy(batch);
                assert_eq!(*n, KEYS, "cut {cut}: batch {batch} has {n} records");
            }
            seen.insert(per_batch.len());
        }
        let all: std::collections::BTreeSet<usize> = (0..=GROUPS * WRITERS).collect();
        assert_eq!(seen, all);
    }

    /// The limit that is left: every byte of the batch reached the file,
    /// then the write failed and so did the cut. The caller is told the
    /// write failed and this process never shows it, but a reopen replays
    /// it whole. A failed write's outcome is not known until then.
    #[test]
    fn a_failed_write_left_whole_in_the_log_comes_back_whole_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::default()).unwrap();
        db.put(b"a", b"1").unwrap();
        set_fault(&db, Some((usize::MAX, true)));
        assert!(db.write_batch(two_puts()).is_err());
        set_fault(&db, None);
        let want = vec![
            (b'a', true),
            (b'b', false),
            (b'c', false),
            (b'd', false),
            (b'e', false),
        ];
        assert_eq!(keys(&db), want);
        assert!(db.flush().is_err());
        assert!(db.put(b"d", b"4").is_err());
        drop(db);
        let db = Db::open(dir.path(), Options::default()).unwrap();
        let want = vec![
            (b'a', true),
            (b'b', true),
            (b'c', true),
            (b'd', false),
            (b'e', false),
        ];
        assert_eq!(keys(&db), want);
    }
}

#[cfg(test)]
mod handoff_tests {
    use super::*;

    /// 8 writers put distinct keys through the group-commit handoff with
    /// the write path timed; every write is acknowledged and read back,
    /// and the spin counters cover every group and every write.
    fn many_writers(spin: Duration) -> StatsSnapshot {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            handoff_spin: spin,
            ..Options::default()
        };
        let db = Arc::new(Db::open(dir.path(), opts).unwrap());
        db.time_write_path(true);
        let (writers, each) = (8u64, 2_000u64);
        let hs: Vec<_> = (0..writers)
            .map(|w| {
                let db = db.clone();
                std::thread::spawn(move || {
                    for i in 0..each {
                        db.put(format!("h{w}-{i:05}").as_bytes(), &i.to_le_bytes())
                            .unwrap();
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        for w in 0..writers {
            for i in 0..each {
                assert_eq!(
                    db.get(format!("h{w}-{i:05}").as_bytes()).unwrap(),
                    Some(i.to_le_bytes().to_vec())
                );
            }
        }
        let s = db.stats();
        assert_eq!(s.hs_leader_spun + s.hs_leader_parked, s.group_commits);
        assert_eq!(
            s.hs_leader_spun + s.hs_leader_parked + s.hs_follower_spun + s.hs_follower_parked,
            writers * each
        );
        assert!(s.group_commits < writers * each, "no write shared a group");
        s
    }

    #[test]
    fn handoff_with_no_spin_parks_after_one_check() {
        let s = many_writers(Duration::ZERO);
        // A follower checks once, right after it queues, and then parks.
        assert!(s.hs_follower_parked > 0, "{s:?}");
    }

    #[test]
    fn handoff_with_a_long_spin_never_parks() {
        let s = many_writers(Duration::from_secs(30));
        assert_eq!((s.hs_follower_parked, s.hs_leader_parked), (0, 0), "{s:?}");
        assert!(s.hs_follower_spun > 0);
    }

    #[test]
    fn grandparent_aligned_outputs_are_off_by_default() {
        // The scored amplification runs and every published figure use the
        // plain cut; turning this on needs its own scored A/B.
        assert!(!Options::default().align_compaction_outputs);
    }

    #[test]
    fn handoff_with_the_default_spin() {
        assert_eq!(Options::default().handoff_spin, Duration::from_micros(50));
        many_writers(Options::default().handoff_spin);
    }

    #[test]
    fn a_synced_follower_does_not_spin_and_the_next_leader_still_does() {
        let dir = tempfile::tempdir().unwrap();
        let synced = Db::open(
            dir.path(),
            Options {
                sync: SyncPolicy::Always,
                ..Options::default()
            },
        )
        .unwrap();
        assert_eq!(synced.inner.follower_spin(), Duration::ZERO);
        assert_eq!(synced.inner.opts.handoff_spin, Duration::from_micros(50));
        drop(synced);
        let dir = tempfile::tempdir().unwrap();
        let unsynced = Db::open(dir.path(), Options::default()).unwrap();
        assert_eq!(unsynced.inner.follower_spin(), Duration::from_micros(50));
    }

    /// 8 synced writers with a 30 s budget, long enough that any waiter
    /// allowed to spin would see its turn before the budget ran out.
    /// Followers check once and park; leaders still spin for the writer
    /// lock and never park. Every write is acknowledged.
    #[test]
    fn synced_writers_park_every_follower_and_leaders_still_spin() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            Db::open(
                dir.path(),
                Options {
                    sync: SyncPolicy::Always,
                    handoff_spin: Duration::from_secs(30),
                    ..Options::default()
                },
            )
            .unwrap(),
        );
        db.time_write_path(true);
        let (writers, each) = (8u64, 200u64);
        let hs: Vec<_> = (0..writers)
            .map(|w| {
                let db = db.clone();
                std::thread::spawn(move || {
                    for i in 0..each {
                        db.put(format!("s{w}-{i:04}").as_bytes(), b"v").unwrap();
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        let s = db.stats();
        let followers = s.hs_follower_spun + s.hs_follower_parked;
        assert_eq!(s.hs_leader_spun + s.hs_leader_parked, s.group_commits);
        assert_eq!(s.group_commits + followers, writers * each);
        assert!(followers > 0, "no write shared a group: {s:?}");
        // A follower's one check comes right after it queues, before its
        // group's fsync can be done; nearly all of them park.
        assert!(s.hs_follower_parked * 10 >= followers * 9, "{s:?}");
        assert_eq!(s.hs_leader_parked, 0, "{s:?}");
    }

    #[test]
    fn handoff_counts_nothing_untimed() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::default()).unwrap();
        db.put(b"k", b"v").unwrap();
        let s = db.stats();
        assert_eq!(
            (
                s.hs_leader_spun,
                s.hs_leader_parked,
                s.hs_follower_spun,
                s.hs_follower_parked
            ),
            (0, 0, 0, 0)
        );
    }
}

#[cfg(test)]
mod align_outputs_tests {
    //! `Options::align_compaction_outputs` end to end: an L0 to L1
    //! compaction over an L2 of small files closes its outputs where L2's
    //! files end, and changes only L1's files, never the data.

    use super::*;

    /// Sixteen 4 KiB blocks: an output's estimated size grows a block at a
    /// time, so the 55% and 60% cuts need a target of many blocks.
    const TARGET: u64 = 64 << 10;
    /// L2 is one file per block of `FILE` keys, with `GAP` keys between
    /// blocks that L2 does not hold.
    const FILE: u32 = 300;
    const GAP: u32 = 60;
    const BLOCKS: u32 = 48;
    const KEYS: u32 = BLOCKS * (FILE + GAP);

    type Ranges = Vec<(Vec<u8>, Vec<u8>)>;

    fn key(i: u32) -> Vec<u8> {
        format!("key{i:06}").into_bytes()
    }

    /// A value of about `len` bytes.
    fn value(i: u32, tag: &str, len: usize) -> Vec<u8> {
        format!("{tag}-{i}-{}", "x".repeat(len)).into_bytes()
    }

    fn ranges(v: &crate::version::Version, level: usize) -> Ranges {
        v.levels[level]
            .iter()
            .map(|f| {
                (
                    f.meta.smallest_user().to_vec(),
                    f.meta.largest_user().to_vec(),
                )
            })
            .collect()
    }

    fn opts(align: bool, level_base_size: u64) -> Options {
        Options {
            disable_auto_compaction: true,
            target_file_size: TARGET,
            level_base_size,
            num_levels: 3,
            l0_compaction_trigger: 1,
            align_compaction_outputs: align,
            ..Options::default()
        }
    }

    /// After one L0 to L1 compaction over the L2 described above:
    /// (L1's key ranges, L2's key ranges).
    fn after(align: bool) -> (Ranges, Ranges) {
        let dir = tempfile::tempdir().unwrap();
        // 1. Each block flushed alone and moved down whole: with a one-byte
        // L1 target and three levels, every file ends in L2 unchanged.
        {
            let db = Db::open(dir.path(), opts(align, 1)).unwrap();
            for b in 0..BLOCKS {
                let lo = b * (FILE + GAP);
                for i in lo..lo + FILE {
                    db.put(&key(i), &value(i, "a", 80)).unwrap();
                }
                db.flush().unwrap();
                db.compact_all().unwrap();
            }
            let s = db.stats();
            assert_eq!(s.levels[2].0, BLOCKS as usize, "{:?}", s.levels);
            assert_eq!(s.compaction_write_bytes, 0, "moved, not rewritten: {s:?}");
        }
        // 2. Every key, in two overlapping L0 files (so they merge rather
        // than move), into L1 only. In the new values one L2 file's keys
        // are about 0.65 of the target and a gap about 0.13: the aligned
        // cut closes an output as it leaves an L2 file, at about 0.8 of the
        // target. That is past the 55% or 60% threshold an output that
        // started at the last cut has, and short of both the plain cut at
        // the target and the 90% the threshold climbs to if it is never
        // reset.
        let db = Db::open(dir.path(), opts(align, 1 << 30)).unwrap();
        let l2_before = ranges(&db.inner.versions.current(), 2);
        for parity in 0..2 {
            for i in (0..KEYS).filter(|i| i % 2 == parity) {
                db.put(&key(i), &value(i, "b", 115)).unwrap();
            }
            db.flush().unwrap();
        }
        db.compact_all().unwrap();
        let v = db.inner.versions.current();
        assert!(v.levels[0].is_empty());
        assert_eq!(ranges(&v, 2), l2_before, "L2 is left alone");
        db.check_level_invariants().unwrap();
        for i in 0..KEYS {
            assert_eq!(
                db.get(&key(i)).unwrap(),
                Some(value(i, "b", 115)),
                "key {i}"
            );
        }
        (ranges(&v, 1), l2_before)
    }

    /// L1 files, all but the last, whose last key is the last key of an
    /// L2 file.
    fn ending_on_l2(l1: &Ranges, l2: &Ranges) -> usize {
        l1[..l1.len() - 1]
            .iter()
            .filter(|(_, end)| l2.iter().any(|(_, hi)| hi == end))
            .count()
    }

    #[test]
    fn aligned_outputs_end_where_l2_files_end() {
        let (plain, l2) = after(false);
        let (aligned, aligned_l2) = after(true);
        assert_eq!(l2, aligned_l2, "the same L2 under both arms");
        let (p, a) = (ending_on_l2(&plain, &l2), ending_on_l2(&aligned, &l2));
        // Cuts between adjacent L1 files.
        let (p_cuts, a_cuts) = (plain.len() - 1, aligned.len() - 1);
        let msg = format!(
            "L1 files ending where an L2 file ends: aligned {a} of {a_cuts}, plain {p} of {p_cuts}"
        );
        // With the option on, nearly every output closes as it leaves an
        // L2 file; with it off, few do, by chance.
        assert!(a * 10 >= a_cuts * 9, "{msg}");
        assert!(p * 5 <= p_cuts, "{msg}");
        // Each closes before the target, so there are more of them.
        assert!(aligned.len() > plain.len(), "{msg}");
    }
}

#[cfg(test)]
mod rr_pointer_tests {
    //! Round-robin's compact pointer: a merge from L1 moves it to the end
    //! of the merged file; a trivial move, which round-robin may take out
    //! of turn (amp-20 retry), leaves it where it was.

    use super::*;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    #[test]
    fn a_trivial_move_leaves_the_round_robin_pointer_alone() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(
            dir.path(),
            Options {
                compaction_threads: 1,
                compaction_pick: CompactionPick::RoundRobin,
                disable_auto_compaction: true,
                memtable_size: 32 << 10,
                level_base_size: 128 << 10,
                level_size_multiplier: 4,
                target_file_size: 16 << 10,
                ..Options::small_for_tests()
            },
        )
        .unwrap();
        db.trace_picks(true);
        let inner = &db.inner;
        let mut rng = StdRng::seed_from_u64(3);
        let (mut moves, mut merges) = (0, 0);
        for op in 0..30_000u32 {
            let base = op / 4;
            let k = if rng.gen_bool(0.8) {
                base + rng.gen_range(0..64u32)
            } else {
                rng.gen_range(0..base + 1)
            };
            db.put(
                format!("k{k:07}").as_bytes(),
                format!("{op}-{}", "x".repeat(80)).as_bytes(),
            )
            .unwrap();
            if op % 500 != 499 {
                continue;
            }
            db.flush().unwrap();
            loop {
                let before = inner.versions.compact_pointer(1);
                let n = db.stats().picks.len();
                if !inner.compact_once().unwrap() {
                    break;
                }
                let picks = db.stats().picks;
                assert_eq!(picks.len(), n + 1);
                let p = &picks[n];
                if p.level != 1 {
                    continue;
                }
                let after = inner.versions.compact_pointer(1);
                if p.trivial {
                    moves += 1;
                    assert_eq!(after, before, "a trivial move advanced the pointer: {p:?}");
                } else {
                    merges += 1;
                    assert_ne!(after, before, "a merge left the pointer: {p:?}");
                }
            }
        }
        assert!(moves > 10, "only {moves} trivial moves from L1");
        assert!(merges > 10, "only {merges} merges from L1");
    }
}

/// The WAL written outside the writer lock (`SyncPolicy::Never`): a hole
/// left by a group whose slot is not yet written, a failed slot, a flush
/// while groups are in flight, and the two negative controls that must be
/// caught (`publish-out-of-order`, `rotate-before-drain`).
#[cfg(test)]
mod out_of_lock_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc;

    /// One put of a one-byte key and a one-byte value in the log.
    const REC: u64 = 27;

    #[test]
    fn a_one_byte_put_is_one_record_of_rec_bytes() {
        assert_eq!(WalWriter::record_len(1, 1) as u64, REC);
    }

    fn log_len(dir: &Path) -> u64 {
        let logs: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "log"))
            .collect();
        assert_eq!(logs.len(), 1, "{logs:?}");
        std::fs::metadata(&logs[0]).unwrap().len()
    }

    fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
        let t0 = std::time::Instant::now();
        while !ok() {
            assert!(
                t0.elapsed() < Duration::from_secs(60),
                "waited 60 s for {what}"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Holds the `nth` group (from 0) that reaches `slot_reserved`, after
    /// its reservation and before its WAL write, until released.
    struct Gate {
        reached: mpsc::Receiver<()>,
        release: mpsc::Sender<()>,
    }

    fn gate(nth: usize) -> (RaceHook, Gate) {
        let (reached_tx, reached) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let count = AtomicUsize::new(0);
        let chans = Mutex::new((reached_tx, release_rx));
        let hook: RaceHook = Arc::new(move || {
            if count.fetch_add(1, AO::SeqCst) == nth {
                let c = chans.lock();
                c.0.send(()).unwrap();
                c.1.recv_timeout(Duration::from_secs(60)).expect("released");
            }
        });
        (hook, Gate { reached, release })
    }

    fn open(dir: &Path, hook: RaceHook, breaks: &[&'static str]) -> Arc<Db> {
        let race = RaceHooks {
            slot_reserved: Some(hook),
            breaks: breaks.to_vec(),
            ..RaceHooks::default()
        };
        Arc::new(Db::open_with(dir, Options::default(), race).unwrap())
    }

    fn put_async(db: &Arc<Db>, key: &'static [u8]) -> mpsc::Receiver<Result<()>> {
        let (tx, rx) = mpsc::channel();
        let db = db.clone();
        std::thread::spawn(move || {
            let _ = tx.send(db.put(key, b"1"));
        });
        rx
    }

    /// What a crash leaves: every file but the lock, copied now.
    fn crash_image(dir: &Path) -> tempfile::TempDir {
        let image = tempfile::tempdir().unwrap();
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.file_name().is_some_and(|n| n != "LOCK") && p.is_file() {
                std::fs::copy(&p, image.path().join(p.file_name().unwrap())).unwrap();
            }
        }
        image
    }

    fn has(db: &Db, key: &[u8]) -> bool {
        db.get(key).unwrap().is_some()
    }

    /// Put `a` and hold it after its reservation; put `b`, whose slot
    /// lands behind `a`'s; take a crash image once `b`'s slot is in the
    /// file. `b` must not be acknowledged while `a`'s slot is a hole, and
    /// recovery from the image stops at the hole: neither comes back, and
    /// the put before them does. Returns what went wrong.
    fn hole_case(breaks: &[&'static str]) -> std::result::Result<(), String> {
        let dir = tempfile::tempdir().unwrap();
        let (hook, gate) = gate(1);
        let db = open(dir.path(), hook, breaks);
        db.put(b"p", b"0").unwrap();
        let a = put_async(&db, b"a");
        gate.reached.recv_timeout(Duration::from_secs(60)).unwrap();
        let b = put_async(&db, b"b");
        wait_for("b's slot", || log_len(dir.path()) == 3 * REC);
        let b_early = b.recv_timeout(Duration::from_millis(300)).ok();
        let image = crash_image(dir.path());
        gate.release.send(()).unwrap();
        let mut problems = Vec::new();
        a.recv_timeout(Duration::from_secs(60)).unwrap().unwrap();
        let acked_early = b_early.is_some();
        match b_early {
            Some(r) => {
                r.unwrap();
                problems.push("b was acknowledged while a's slot before it was unwritten");
            }
            None => b.recv_timeout(Duration::from_secs(60)).unwrap().unwrap(),
        }
        assert!(has(&db, b"a") && has(&db, b"b"), "both are in the live db");
        let recovered = Db::open(image.path(), Options::default()).unwrap();
        assert!(has(&recovered, b"p"), "the write before the hole recovers");
        assert!(!has(&recovered, b"a"), "a's slot was a hole");
        if !has(&recovered, b"b") && acked_early {
            problems.push("an acknowledged write was lost in a crash (behind a hole)");
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(problems.join("; "))
        }
    }

    #[test]
    fn a_write_behind_an_unwritten_slot_waits_and_a_crash_loses_only_unacknowledged_writes() {
        hole_case(&[]).unwrap();
    }

    #[test]
    fn publishing_out_of_order_is_caught_as_an_acknowledged_write_lost_behind_a_hole() {
        let e = hole_case(&["publish-out-of-order"]).unwrap_err();
        assert!(e.contains("acknowledged write was lost"), "{e}");
    }

    /// `a`'s slot writes half a record and fails, after `b`'s slot behind
    /// it is written. Both writes fail, the log is cut back to `a`'s slot,
    /// neither key reaches the memtable, a flush, or a reopen, and the
    /// database goes on.
    #[test]
    fn a_failed_slot_and_every_group_behind_it_fail_and_never_reach_a_table() {
        let dir = tempfile::tempdir().unwrap();
        let (hook, gate) = gate(1);
        let db = open(dir.path(), hook, &[]);
        db.put(b"p", b"0").unwrap();
        rt::lock(&db.inner.writer)
            .wal
            .set_fault(Some((REC as usize / 2, false)));
        let a = put_async(&db, b"a");
        gate.reached.recv_timeout(Duration::from_secs(60)).unwrap();
        rt::lock(&db.inner.writer).wal.set_fault(None);
        let b = put_async(&db, b"b");
        wait_for("b's slot", || log_len(dir.path()) == 3 * REC);
        assert!(
            b.recv_timeout(Duration::from_millis(100)).is_err(),
            "b waits"
        );
        gate.release.send(()).unwrap();
        let ea = a
            .recv_timeout(Duration::from_secs(60))
            .unwrap()
            .unwrap_err();
        assert!(ea.to_string().contains("injected short write"), "{ea}");
        let eb = b
            .recv_timeout(Duration::from_secs(60))
            .unwrap()
            .unwrap_err();
        assert!(eb.to_string().contains("earlier write"), "{eb}");
        assert_eq!(log_len(dir.path()), REC, "the log is cut back to a's slot");
        assert!(has(&db, b"p") && !has(&db, b"a") && !has(&db, b"b"));
        db.flush().unwrap();
        assert!(has(&db, b"p") && !has(&db, b"a") && !has(&db, b"b"));
        db.put(b"c", b"3").unwrap();
        drop(db);
        let db = Db::open(dir.path(), Options::default()).unwrap();
        assert!(has(&db, b"p") && has(&db, b"c"));
        assert!(!has(&db, b"a") && !has(&db, b"b"));
        db.put(b"d", b"4").unwrap();
        drop(db);
        let db = Db::open(dir.path(), Options::default()).unwrap();
        assert!(has(&db, b"p") && has(&db, b"c") && has(&db, b"d"));
        assert!(!has(&db, b"a") && !has(&db, b"b"));
    }

    /// The cut back after a failed slot fails too: as under the lock, the
    /// log takes no more writes until a reopen, which finds the write
    /// before the failed one and nothing after it.
    #[test]
    fn a_failed_slot_that_cannot_be_cut_back_stops_writes_until_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path(), Options::default()).unwrap();
        db.put(b"p", b"0").unwrap();
        rt::lock(&db.inner.writer)
            .wal
            .set_fault(Some((REC as usize / 2, true)));
        assert!(db.put(b"a", b"1").is_err());
        rt::lock(&db.inner.writer).wal.set_fault(None);
        let e = db.put(b"b", b"2").unwrap_err().to_string();
        assert!(e.contains("reopen the database"), "{e}");
        assert!(db.flush().is_err());
        drop(db);
        let db = Db::open(dir.path(), Options::default()).unwrap();
        assert!(has(&db, b"p") && !has(&db, b"a") && !has(&db, b"b"));
    }

    /// `flush` while a group is in flight (holding a slot in the active
    /// memtable's log, not yet inserted): it must wait for the group, so
    /// the flushed table holds it and the log it was written to is not
    /// deleted before then. Returns what went wrong.
    fn flush_case(breaks: &[&'static str]) -> std::result::Result<(), String> {
        let dir = tempfile::tempdir().unwrap();
        let (hook, gate) = gate(1);
        let db = open(dir.path(), hook, breaks);
        db.put(b"p", b"0").unwrap();
        let a = put_async(&db, b"a");
        gate.reached.recv_timeout(Duration::from_secs(60)).unwrap();
        let (tx, flushed) = mpsc::channel();
        {
            let db = db.clone();
            std::thread::spawn(move || {
                let _ = tx.send(db.flush());
            });
        }
        let early = flushed.recv_timeout(Duration::from_millis(300)).ok();
        gate.release.send(()).unwrap();
        a.recv_timeout(Duration::from_secs(60)).unwrap().unwrap();
        let mut problems = Vec::new();
        let flush = match early {
            Some(r) => {
                problems.push("flush returned while a write was in flight".to_string());
                r
            }
            None => flushed.recv_timeout(Duration::from_secs(60)).unwrap(),
        };
        if let Err(e) = flush {
            problems.push(format!("flush failed: {e}"));
        }
        if !has(&db, b"a") {
            problems.push("an acknowledged write is missing from the live db".into());
        }
        drop(db);
        let db = Db::open(dir.path(), Options::default()).unwrap();
        if !has(&db, b"a") || !has(&db, b"p") {
            problems.push("an acknowledged write is missing after reopen".into());
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(problems.join("; "))
        }
    }

    #[test]
    fn a_flush_waits_for_groups_in_flight() {
        flush_case(&[]).unwrap();
    }

    #[test]
    fn rotating_before_groups_drain_is_caught_as_a_lost_write() {
        let e = flush_case(&["rotate-before-drain"]).unwrap_err();
        assert!(e.contains("acknowledged write is missing"), "{e}");
    }

    /// A synced log is written and synced under the writer lock, group
    /// after group, so a group's sync covers every group before it: no
    /// synced write takes the out-of-lock path. An unsynced one always
    /// does.
    #[test]
    fn only_unsynced_writes_reserve_slots() {
        for (sync, out) in [(SyncPolicy::Always, false), (SyncPolicy::Never, true)] {
            let dir = tempfile::tempdir().unwrap();
            let slots = Arc::new(AtomicUsize::new(0));
            let s2 = slots.clone();
            let race = RaceHooks {
                slot_reserved: Some(Arc::new(move || {
                    s2.fetch_add(1, AO::SeqCst);
                })),
                ..RaceHooks::default()
            };
            let opts = Options {
                sync,
                ..Options::default()
            };
            let db = Arc::new(Db::open_with(dir.path(), opts, race).unwrap());
            let hs: Vec<_> = (0..4)
                .map(|t| {
                    let db = db.clone();
                    std::thread::spawn(move || {
                        for i in 0..25 {
                            db.put(format!("t{t}-{i}").as_bytes(), b"v").unwrap();
                        }
                    })
                })
                .collect();
            for h in hs {
                h.join().unwrap();
            }
            let groups = db.stats().group_commits as usize;
            let n = slots.load(AO::SeqCst);
            assert_eq!(n, if out { groups } else { 0 }, "{sync:?}");
        }
    }

    /// Eight writers on a small memtable, so it rotates many times while
    /// groups are in flight: every write reads back, before and after a
    /// reopen, and no flush saw an entry above what was published.
    #[test]
    fn rotations_under_concurrent_writers_lose_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            memtable_size: 64 << 10,
            ..Options::default()
        };
        let db = Arc::new(Db::open(dir.path(), opts.clone()).unwrap());
        let (writers, each) = (8u64, 3_000u64);
        let hs: Vec<_> = (0..writers)
            .map(|w| {
                let db = db.clone();
                std::thread::spawn(move || {
                    for i in 0..each {
                        db.put(format!("r{w}-{i:05}").as_bytes(), &i.to_le_bytes())
                            .unwrap();
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        assert!(db.stats().flushes >= 5, "{:?}", db.stats());
        let check = |db: &Db| {
            for w in 0..writers {
                for i in 0..each {
                    assert_eq!(
                        db.get(format!("r{w}-{i:05}").as_bytes()).unwrap(),
                        Some(i.to_le_bytes().to_vec()),
                        "r{w}-{i:05}"
                    );
                }
            }
        };
        check(&db);
        db.flush().unwrap();
        drop(db);
        let db = Db::open(dir.path(), opts).unwrap();
        check(&db);
    }
}
