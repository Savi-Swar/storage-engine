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
use crate::sstable::{Compression, Table, TableBuilder};
use crate::version::{
    table_path, wal_path, Bounds, FileMeta, PlainTracker, VersionEdit, VersionSet,
};
use crate::wal::{read_wal, SyncPolicy, WalWriter};
use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AO};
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
    /// Round-robin through the level by key (LevelDB).
    #[default]
    RoundRobin,
    /// The file with the fewest overlapping bytes in the next level per
    /// byte of its own (RocksDB's `kMinOverlappingRatio`).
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
            compaction_pick: CompactionPick::RoundRobin,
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
    /// Handoff spins (counted only when the write path is timed): a leader
    /// took the writer lock without blocking, or blocked; a follower's
    /// result came while it spun, or it parked.
    pub hs_leader_spun: AtomicU64,
    pub hs_leader_parked: AtomicU64,
    pub hs_follower_spun: AtomicU64,
    pub hs_follower_parked: AtomicU64,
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
    /// Handoff spins (zero unless the write path is timed).
    pub hs_leader_spun: u64,
    pub hs_leader_parked: u64,
    pub hs_follower_spun: u64,
    pub hs_follower_parked: u64,
    /// (wal + flush + compaction writes) / user bytes.
    pub write_amplification: f64,
    /// Per level: (file count, bytes).
    pub levels: Vec<(usize, u64)>,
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

/// A group that is in the WAL (`DbInner::log_group`) but not yet in the
/// memtable.
struct Logged {
    /// The last sequence number before the group's.
    base: u64,
    n: u64,
    active: Arc<MemTable>,
}

/// A logged group whose writers are inserting their own records, each into
/// `active`, possibly all at once. The writer whose inserts finish last
/// publishes the group (`DbInner::finish_insert`).
struct Group {
    base: u64,
    last: u64,
    active: Arc<MemTable>,
    /// Writers of the group whose inserts are not done yet.
    inserting: AtomicUsize,
}

/// What a group's leader hands a follower once the group is logged.
enum Handoff {
    /// Insert your records, numbered from `base + 1`, into the group's
    /// memtable.
    Insert { group: Arc<Group>, base: u64 },
    /// The group failed before any of it reached the log or a memtable.
    Failed(Error),
}

/// One queued write. Writers that arrive while another group is being
/// committed wait here; the group leader writes all of them to the WAL with
/// one `write(2)` (group commit), then hands each its sequence numbers, and
/// each inserts its own records into the memtable.
struct Pending {
    /// `(kind, key, value)`; a batch gets consecutive sequence numbers and
    /// becomes visible to readers all at once.
    ops: Vec<(Kind, Vec<u8>, Vec<u8>)>,
    done: Mutex<Option<Handoff>>,
    cv: Cv,
    /// Set by the leader after it has stored the handoff in `done`, for a
    /// follower that is spinning rather than parked.
    ready: AtomicBool,
}

fn clone_error(e: &Error) -> Error {
    match e {
        Error::Io(e) => Error::Io(std::io::Error::new(e.kind(), e.to_string())),
        Error::Corruption(s) => Error::Corruption(s.clone()),
        Error::Locked => Error::Locked,
        Error::Closed => Error::Closed,
        Error::InvalidArgument(s) => Error::InvalidArgument(s.clone()),
        Error::Conflict => Error::Conflict,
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
    /// Groups insert outside the writer lock, possibly several at once, and
    /// publish here strictly in sequence order (`publish`), so every
    /// sequence at or below it is in the memtable.
    visible_seq: AtomicU64,
    /// What `wait_visible` waits on. A publisher stores the new sequence,
    /// then notifies under `visible_mu`, which a waiter holds from its
    /// check until it is waiting: no wakeup is lost.
    visible_mu: Mutex<()>,
    visible_cv: Cv,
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

impl Db {
    pub fn open(path: impl AsRef<Path>, opts: Options) -> Result<Db> {
        Self::open_with(path, opts, RaceHooks::default())
    }

    fn open_with(path: impl AsRef<Path>, opts: Options, race: RaceHooks) -> Result<Db> {
        let dir = path.as_ref().to_path_buf();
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
            visible_mu: Mutex::new(()),
            visible_cv: Cv::new(),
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

    /// Apply several puts and deletes atomically: one WAL record group, one
    /// sequence range, visible to readers all at once.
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
        // Every logged group's inserts are in before the memtable is looked at.
        inner.wait_visible(w.last_seq);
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
            // Every logged group's inserts are in before the memtable is looked at.
            inner.wait_visible(w.last_seq);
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
        let w = rt::lock(&inner.writer);
        inner.wait_visible(w.last_seq);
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
            self.inner.wait_visible(w.last_seq);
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
        let me = Arc::new(Pending {
            ops,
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
            let handoff = {
                let mut d = rt::lock(&me.done);
                // The leader stores the handoff before it sets `ready`.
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
                d.take().unwrap()
            };
            return match handoff {
                Handoff::Failed(e) => Err(e),
                Handoff::Insert { group, base } => {
                    let timed = self.stats.time_write_path.load(AO::Relaxed);
                    self.insert_own(&group, base, &me.ops, timed);
                    self.finish_insert(&group);
                    self.wait_visible(group.last);
                    Ok(())
                }
            };
        }
        // Leader: wait for the previous group to finish, then take everyone
        // who queued up meanwhile and commit them together.
        let timed = self.stats.time_write_path.load(AO::Relaxed);
        let t0 = timed.then(rt::now);
        let (mut w, lock_spun) = rt::lock_spin(&self.writer, spin);
        let t1 = timed.then(rt::now);
        let batch: Vec<Arc<Pending>> = std::mem::take(&mut *self.queue.lock());
        let staged = self.log_group(&mut w, &batch, timed);
        drop(w);
        let t2 = timed.then(rt::now);
        // Outside the writer lock: the next group can log while this one
        // inserts. Each writer of the group inserts its own records, so the
        // followers get their sequence numbers now, not a result.
        let group = staged.map(|g| {
            Arc::new(Group {
                base: g.base,
                last: g.base + g.n,
                active: g.active,
                inserting: AtomicUsize::new(batch.len()),
            })
        });
        let mut next = group.as_ref().map_or(0, |g| g.base);
        let mut my_base = next;
        for p in &batch {
            let base = next;
            next += p.ops.len() as u64;
            if Arc::ptr_eq(p, &me) {
                my_base = base;
                continue;
            }
            let handoff = || match &group {
                Ok(g) => Handoff::Insert {
                    group: g.clone(),
                    base,
                },
                Err(e) => Handoff::Failed(clone_error(e)),
            };
            if crate::broken("group-commit-lost-wakeup") {
                // Negative control: the wake-up goes out before the
                // handoff is there. A follower it wakes finds nothing and
                // parks again, for good.
                p.cv.notify_one();
                *rt::lock(&p.done) = Some(handoff());
                p.ready.store(true, AO::Release);
                continue;
            }
            if crate::broken("handoff-ready-before-result") {
                // Negative control: a spinning follower can see `ready`
                // before the handoff is there.
                p.ready.store(true, AO::Release);
                *rt::lock(&p.done) = Some(handoff());
                p.cv.notify_one();
                continue;
            }
            *rt::lock(&p.done) = Some(handoff());
            p.ready.store(true, AO::Release);
            p.cv.notify_one();
        }
        let result = match group {
            Err(e) => Err(e),
            Ok(g) => {
                self.insert_own(&g, my_base, &me.ops, timed);
                self.finish_insert(&g);
                self.wait_visible(g.last);
                self.stats.group_commits.fetch_add(1, AO::Relaxed);
                self.maybe_rotate(&g.active)
            }
        };
        let t3 = timed.then(rt::now);
        if let (Some(t0), Some(t1), Some(t2), Some(t3)) = (t0, t1, t2, t3) {
            let ns = |d: Duration| d.as_nanos() as u64;
            let s = &self.stats;
            s.wp_groups.fetch_add(1, AO::Relaxed);
            s.wp_lock_wait_ns.fetch_add(ns(t1 - t0), AO::Relaxed);
            // The writer lock held: the serial part of a write.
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

    /// The serial half of a group commit, under the writer lock: back-
    /// pressure, sequence numbers and one WAL write. Returns what
    /// `insert_group` needs. On an error nothing reached the log and no
    /// sequence number was used: the group fails whole.
    fn log_group(&self, w: &mut Writer, batch: &[Arc<Pending>], timed: bool) -> Result<Logged> {
        self.maybe_stall()?;
        let base = w.last_seq;
        let n: u64 = batch.iter().map(|p| p.ops.len() as u64).sum();
        if base + n > MAX_SEQ {
            return Err(Error::InvalidArgument(
                "sequence number space exhausted".into(),
            ));
        }
        let flat = batch.iter().flat_map(|p| p.ops.iter());
        if rt::io_fault("wal") {
            return Err(Error::Io(std::io::Error::other(
                "injected WAL write failure",
            )));
        }
        let tw = timed.then(rt::now);
        w.wal.encode_batch(
            flat.enumerate()
                .map(|(i, (kind, k, v))| (base + 1 + i as u64, *kind, k.as_slice(), v.as_slice())),
        );
        let te = timed.then(rt::now);
        w.wal.write_encoded()?;
        self.stats
            .wal_active_bytes
            .store(w.wal.bytes_written(), AO::Relaxed);
        if let (Some(tw), Some(te)) = (tw, te) {
            self.stats
                .wp_wal_ns
                .fetch_add(rt::elapsed(tw).as_nanos() as u64, AO::Relaxed);
            self.stats
                .wp_wal_encode_ns
                .fetch_add((te - tw).as_nanos() as u64, AO::Relaxed);
        }
        w.last_seq = base + n;
        // The memtable this WAL backs. `rotate` waits for every logged
        // sequence to be published before it retires a memtable, so this
        // one stays active until the group's inserts are in.
        let active = self.mem.read().active.clone();
        Ok(Logged { base, n, active })
    }

    /// The parallel half, after the writer lock is released: insert one
    /// writer's records, numbered from `base + 1`, into its group's
    /// memtable. Other writers of the group, and of other groups, may be
    /// inserting at the same time.
    fn insert_own(&self, g: &Group, base: u64, ops: &[(Kind, Vec<u8>, Vec<u8>)], timed: bool) {
        let tm = timed.then(rt::now);
        let mut bytes = 0usize;
        for (i, (kind, k, v)) in ops.iter().enumerate() {
            let seq = base + 1 + i as u64;
            g.active.insert(&make_internal_key(k, seq, *kind), v, seq);
            bytes += k.len() + v.len();
        }
        if let Some(tm) = tm {
            self.stats
                .wp_mem_ns
                .fetch_add(rt::elapsed(tm).as_nanos() as u64, AO::Relaxed);
        }
        self.stats.user_bytes.fetch_add(bytes as u64, AO::Relaxed);
    }

    /// One writer of `g` is done inserting. The last one publishes the
    /// group, once every group before it has published.
    fn finish_insert(&self, g: &Group) {
        if g.inserting.fetch_sub(1, AO::AcqRel) == 1 {
            self.publish(g.base, g.last);
        }
    }

    /// Rotate the memtable if `active` is still the active one and full.
    fn maybe_rotate(&self, active: &Arc<MemTable>) -> Result<()> {
        if active.approximate_bytes() >= self.opts.memtable_size {
            let mut w = rt::lock(&self.writer);
            // Another group may have rotated it meanwhile.
            if Arc::ptr_eq(&self.mem.read().active, active) {
                self.rotate(&mut w)?;
            }
        }
        Ok(())
    }

    /// Make sequences `base + 1 ..= last` visible, after every group before
    /// this one is: a reader at `visible_seq` sees a whole group or none of
    /// it, and never a later group without an earlier one.
    fn publish(&self, base: u64, last: u64) {
        if crate::broken("publish-out-of-order") {
            // Negative control: publish without waiting for earlier groups,
            // so a reader can see a later group while an earlier one is
            // still inserting. `fetch_max` keeps the counter from moving
            // back.
            self.visible_seq.fetch_max(last, AO::Release);
        } else {
            self.wait_visible(base);
            self.visible_seq.store(last, AO::Release);
        }
        // Always under the lock: skipping it when nobody seemed to wait
        // would need the store and a waiter count ordered against each
        // other (a SeqCst store-load pair), which loom cannot check; it
        // reported a lost wakeup for that version.
        let _g = rt::lock(&self.visible_mu);
        self.visible_cv.notify_all();
    }

    /// Block until `visible_seq` reaches `seq`. The check and the wait are
    /// under `visible_mu`, and a publisher notifies under it after its
    /// store, so the waiter either sees the store or is waiting when the
    /// notification comes.
    fn wait_visible(&self, seq: u64) {
        // Spin first, as the handoff does: the group before is usually
        // a few inserts from done.
        if rt::spin_until(self.follower_spin(), || {
            self.visible_seq.load(AO::Acquire) >= seq
        }) {
            return;
        }
        let mut g = rt::lock(&self.visible_mu);
        while self.visible_seq.load(AO::Acquire) < seq {
            self.visible_cv.wait(&mut g);
        }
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
        // Groups logged to the old WAL may still be inserting into the old
        // memtable outside the lock; it is retired only once they are in.
        self.wait_visible(w.last_seq);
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
                children.push(Box::new(self.opener.open_table(f.meta.number)?.iter()));
            }
        }
        for level in 1..v.levels.len() {
            let files = v.overlapping(level, start, end);
            if !files.is_empty() {
                children.push(Box::new(LevelIter::new(files, self.opener.clone())));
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
    /// Keeps the files alive for the life of the iterator.
    _version: Arc<crate::version::Version>,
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
                    let out = (uk.to_vec(), self.inner.value().to_vec());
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

    #[test]
    fn timing_counts_every_group_and_its_wal_write_fits_inside_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(dir.path(), Options::default()).unwrap());
        db.time_write_path(true);
        concurrent_puts(&db, 4, 500);
        let s = db.stats();
        assert_eq!(s.wp_groups, s.group_commits, "{s:?}");
        assert!(
            s.wp_wal_ns > 0 && s.wp_mem_ns > 0 && s.wp_group_ns > 0,
            "{s:?}"
        );
        // The WAL write is under the writer lock, inside the group's time;
        // the memtable inserts run after the lock is released, outside it.
        assert!(s.wp_wal_ns <= s.wp_group_ns, "{s:?}");
        assert!(
            s.wp_wal_encode_ns > 0 && s.wp_wal_encode_ns < s.wp_wal_ns,
            "{s:?}"
        );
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
mod pipelined_tests {
    use super::*;

    /// Writers put distinct keys (one record, so one sequence number, per
    /// put) while readers take snapshots. With groups inserting outside
    /// the writer lock and publishing in order, a snapshot at sequence s
    /// holds exactly s records, so no sequence below s is missing; each
    /// writer's keys in it are a prefix of what that writer put, so none
    /// is reordered; and a later snapshot holds every key of an earlier
    /// one. Tiny memtables keep rotations, and their wait for in-flight
    /// groups, happening throughout.
    #[test]
    fn pipelined_readers_never_see_a_gap_or_a_reorder() {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            memtable_size: 64 << 10,
            ..Options::default()
        };
        let db = Arc::new(Db::open(dir.path(), opts).unwrap());
        let (writers, each) = (8u64, 3_000u64);
        let done = Arc::new(AtomicU64::new(0));
        let key = |w: u64, i: u64| format!("w{w}-{i:06}").into_bytes();
        // Fast readers: many snapshots, each checked with point reads. Per
        // writer, a binary search finds how many of its keys the snapshot
        // holds (a prefix, if nothing is reordered); the counts must add up
        // to the snapshot's sequence. A group published ahead of an earlier
        // one still inserting shows up as a missing key.
        let fast: Vec<_> = (0..4)
            .map(|_| {
                let (db, done) = (db.clone(), done.clone());
                std::thread::spawn(move || {
                    let mut snaps = 0u64;
                    while done.load(AO::Acquire) < writers {
                        let snap = db.snapshot();
                        let mut total = 0u64;
                        for w in 0..writers {
                            let (mut lo, mut hi) = (0u64, each);
                            while lo < hi {
                                let mid = (lo + hi) / 2;
                                if db.get_at(&snap, &key(w, mid)).unwrap().is_some() {
                                    lo = mid + 1;
                                } else {
                                    hi = mid;
                                }
                            }
                            total += lo;
                        }
                        assert_eq!(
                            total,
                            snap.sequence(),
                            "snapshot at {} holds {total} records",
                            snap.sequence()
                        );
                        snaps += 1;
                    }
                    snaps
                })
            })
            .collect();
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let (db, done) = (db.clone(), done.clone());
                std::thread::spawn(move || {
                    let mut last = vec![0u64; writers as usize];
                    let mut snaps = 0u64;
                    loop {
                        let finished = done.load(AO::Acquire) == writers;
                        let snap = db.snapshot();
                        let mut per = vec![0u64; writers as usize];
                        let mut total = 0u64;
                        for r in db.scan_at(&snap, None, None).unwrap() {
                            let (k, _) = r.unwrap();
                            let k = String::from_utf8(k).unwrap();
                            let (w, i) = k[1..].split_once('-').unwrap();
                            let (w, i): (usize, u64) = (w.parse().unwrap(), i.parse().unwrap());
                            assert_eq!(i, per[w], "writer {w}: key {i} visible without {}", per[w]);
                            per[w] += 1;
                            total += 1;
                        }
                        assert_eq!(
                            total,
                            snap.sequence(),
                            "snapshot at {} holds {total} records",
                            snap.sequence()
                        );
                        for w in 0..writers as usize {
                            assert!(
                                per[w] >= last[w],
                                "writer {w} went back from {} to {}",
                                last[w],
                                per[w]
                            );
                        }
                        last = per;
                        snaps += 1;
                        if finished {
                            return snaps;
                        }
                    }
                })
            })
            .collect();
        let ws: Vec<_> = (0..writers)
            .map(|w| {
                let (db, done) = (db.clone(), done.clone());
                std::thread::spawn(move || {
                    for i in 0..each {
                        db.put(&key(w, i), b"v").unwrap();
                    }
                    done.fetch_add(1, AO::Release);
                })
            })
            .collect();
        for h in ws {
            h.join().unwrap();
        }
        let snaps: u64 = readers.into_iter().map(|r| r.join().unwrap()).sum();
        assert!(snaps >= 4, "full readers took only {snaps} snapshots");
        let quick: u64 = fast.into_iter().map(|r| r.join().unwrap()).sum();
        assert!(quick >= 100, "fast readers took only {quick} snapshots");
        let s = db.stats();
        assert!(s.flushes >= 2, "no rotations happened: {s:?}");
        assert!(
            s.group_commits < writers * each,
            "writers never shared a group: {s:?}"
        );
        assert_eq!(db.visible_sequence(), writers * each);
    }

    /// Several groups in flight at once: the memtable a group was logged
    /// for is not retired (`rotate`, `flush`) until its inserts are in, so
    /// after a flush every acknowledged key is in a table on disk.
    #[test]
    fn pipelined_flush_waits_for_groups_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            memtable_size: 16 << 10,
            ..Options::default()
        };
        let db = Arc::new(Db::open(dir.path(), opts).unwrap());
        let hs: Vec<_> = (0..6u64)
            .map(|w| {
                let db = db.clone();
                std::thread::spawn(move || {
                    for i in 0..1_500u64 {
                        db.put(format!("f{w}-{i:05}").as_bytes(), &[b'x'; 40])
                            .unwrap();
                        if i % 300 == 0 {
                            db.flush().unwrap();
                        }
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        db.flush().unwrap();
        let n = db.scan(None, None).unwrap().count() as u64;
        assert_eq!(n, 6 * 1_500);
        drop(db);
        let db = Db::open(dir.path(), Options::default()).unwrap();
        assert_eq!(db.scan(None, None).unwrap().count() as u64, 6 * 1_500);
        assert_eq!(db.visible_sequence(), 6 * 1_500);
    }
}
