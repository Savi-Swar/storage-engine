//! The set of live SSTables per level (a `Version`), and the MANIFEST that
//! persists it.
//!
//! A `Version` is immutable and shared through `Arc`; readers clone the
//! current one and keep using it even while flushes and compactions install
//! newer versions. A file is unlinked only when it is both removed from the
//! current version and no older version references it (`LiveFile::drop`).

use crate::cache::ShardedLru;
use crate::error::{corrupt, Result};
use crate::key::user_key;
use crate::sstable::Table;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AO};
use std::sync::Arc;

/// Which user keys of a file are not under
/// [`Options::bounds_exempt_prefix`](crate::Options::bounds_exempt_prefix).
/// Compaction asks this to tell a file that holds another shard's keys
/// after a split from one that only holds this shard's reserved keys, which
/// sort outside its range and stay.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub enum PlainKeys {
    /// Not recorded: the store has no exempt prefix, or the file was
    /// written before this was recorded. Any key of the file may be one.
    #[default]
    Unknown,
    /// Every key of the file is under the prefix.
    None,
    /// The smallest and the largest user key that are not.
    Range(Vec<u8>, Vec<u8>),
}

impl PlainKeys {
    fn is_unknown(&self) -> bool {
        *self == PlainKeys::Unknown
    }
}

/// Follows the keys added to one table, in order, and reports its
/// [`PlainKeys`].
pub(crate) struct PlainTracker {
    prefix: Option<Vec<u8>>,
    lo: Option<Vec<u8>>,
    hi: Vec<u8>,
}

impl PlainTracker {
    pub(crate) fn new(prefix: Option<&[u8]>) -> PlainTracker {
        PlainTracker {
            prefix: prefix.map(<[u8]>::to_vec),
            lo: None,
            hi: Vec::new(),
        }
    }

    /// The next user key of the table (keys come in ascending order).
    pub(crate) fn add(&mut self, user_key: &[u8]) {
        let Some(p) = &self.prefix else { return };
        if user_key.starts_with(p) {
            return;
        }
        if self.lo.is_none() {
            self.lo = Some(user_key.to_vec());
        }
        if self.hi.as_slice() != user_key {
            self.hi.clear();
            self.hi.extend_from_slice(user_key);
        }
    }

    pub(crate) fn finish(self) -> PlainKeys {
        match (self.prefix, self.lo) {
            (None, _) => PlainKeys::Unknown,
            (Some(_), None) => PlainKeys::None,
            (Some(_), Some(lo)) => PlainKeys::Range(lo, self.hi),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileMeta {
    pub number: u64,
    pub size: u64,
    /// Smallest and largest *internal* keys in the file.
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
    pub num_entries: u64,
    /// Left out of the manifest when unknown, so a store with no exempt
    /// prefix writes the manifest it always did.
    #[serde(default, skip_serializing_if = "PlainKeys::is_unknown")]
    pub plain: PlainKeys,
}

impl FileMeta {
    /// The range of user keys that count against the shard's bounds:
    /// `None` when every key is under the exempt prefix.
    pub fn plain_range(&self) -> Option<(&[u8], &[u8])> {
        match &self.plain {
            PlainKeys::Unknown => Some((self.smallest_user(), self.largest_user())),
            PlainKeys::None => None,
            PlainKeys::Range(lo, hi) => Some((lo, hi)),
        }
    }
    pub fn smallest_user(&self) -> &[u8] {
        user_key(&self.smallest)
    }
    pub fn largest_user(&self) -> &[u8] {
        user_key(&self.largest)
    }
    /// Does `[begin, end]` (user keys, inclusive, `None` = unbounded)
    /// intersect this file's user-key range?
    pub fn overlaps(&self, begin: Option<&[u8]>, end: Option<&[u8]>) -> bool {
        if let Some(b) = begin {
            if self.largest_user() < b {
                return false;
            }
        }
        if let Some(e) = end {
            if self.smallest_user() > e {
                return false;
            }
        }
        true
    }
}

/// The open tables, by file number: the database's table cache.
pub type TableCache = ShardedLru<u64, Table>;

/// The one owner of a live table file. Every version that holds the file
/// shares it, a version made by a trivial move included, and so does
/// everything that reads through a version: a point read, an iterator, a
/// checkpoint, a running compaction. When the last of them lets go of a file
/// a compaction marked obsolete, its handle leaves the table cache and the
/// file is unlinked. Nobody can open the table after that, since a table is
/// opened by number only while its owner is held.
///
/// Two owners of one file would break this: the newer could unlink it while
/// a reader of an older version still has to open it.
pub struct LiveFile {
    pub meta: FileMeta,
    path: PathBuf,
    pub obsolete: AtomicBool,
    tables: Arc<TableCache>,
}

impl Drop for LiveFile {
    fn drop(&mut self) {
        if self.obsolete.load(AO::Acquire) {
            self.tables.remove(&self.meta.number);
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub fn table_path(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("{number:06}.sst"))
}

pub fn wal_path(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("{number:06}.log"))
}

pub struct Version {
    /// `levels[0]` is newest-first (by file number); deeper levels are sorted
    /// by smallest key and non-overlapping.
    pub levels: Vec<Vec<Arc<LiveFile>>>,
}

impl Version {
    pub fn empty(num_levels: usize) -> Version {
        Version {
            levels: vec![Vec::new(); num_levels],
        }
    }

    pub fn level_bytes(&self, level: usize) -> u64 {
        self.levels[level].iter().map(|f| f.meta.size).sum()
    }

    pub fn num_files(&self) -> usize {
        self.levels.iter().map(|l| l.len()).sum()
    }

    /// Files in `level` whose user-key range intersects `[begin, end]`.
    pub fn overlapping(
        &self,
        level: usize,
        begin: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Vec<Arc<LiveFile>> {
        self.levels[level]
            .iter()
            .filter(|f| f.meta.overlaps(begin, end))
            .cloned()
            .collect()
    }

    /// For level >= 1: the single file that may contain `ukey`.
    pub fn find_file(&self, level: usize, ukey: &[u8]) -> Option<&Arc<LiveFile>> {
        debug_assert!(level >= 1);
        let files = &self.levels[level];
        let i = files.partition_point(|f| f.meta.largest_user() < ukey);
        files.get(i).filter(|f| f.meta.smallest_user() <= ukey)
    }

    /// True if some file in a level deeper than `level` could hold `ukey`.
    /// Used to decide whether a tombstone can be dropped.
    pub fn key_may_exist_below(&self, level: usize, ukey: &[u8]) -> bool {
        ((level + 1)..self.levels.len()).any(|l| self.find_file(l, ukey).is_some())
    }
}

/// Half-open user-key range `[start, end)` this engine instance serves;
/// empty means unbounded on that side. Set by `Db::split`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bounds {
    #[serde(with = "serde_bytes_vec")]
    pub start: Vec<u8>,
    #[serde(with = "serde_bytes_vec")]
    pub end: Vec<u8>,
}

mod serde_bytes_vec {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.iter().map(|b| format!("{b:02x}")).collect::<String>())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(serde::de::Error::custom))
            .collect()
    }
}

impl Bounds {
    pub fn unbounded() -> Bounds {
        Bounds::default()
    }
    pub fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && (self.end.is_empty() || key < self.end.as_slice())
    }
    /// Clip a scan range to these bounds.
    pub fn clip(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let s = match start {
            Some(k) if k > self.start.as_slice() => Some(k.to_vec()),
            _ if self.start.is_empty() => start.map(|k| k.to_vec()),
            _ => Some(self.start.clone()),
        };
        let e = match (end, self.end.is_empty()) {
            (None, true) => None,
            (None, false) => Some(self.end.clone()),
            (Some(k), true) => Some(k.to_vec()),
            (Some(k), false) => Some(if k < self.end.as_slice() {
                k.to_vec()
            } else {
                self.end.clone()
            }),
        };
        (s, e)
    }
}

#[derive(Serialize, Deserialize)]
struct ManifestDoc {
    format: u32,
    next_file_number: u64,
    last_sequence: u64,
    /// WAL files with a number below this are not needed for recovery.
    log_number: u64,
    levels: Vec<Vec<FileMeta>>,
    #[serde(default)]
    bounds: Bounds,
}

/// A change to apply on top of the current version.
#[derive(Default)]
pub struct VersionEdit {
    pub log_number: Option<u64>,
    pub last_sequence: Option<u64>,
    pub added: Vec<(usize, FileMeta)>,
    pub deleted: Vec<(usize, u64)>,
    pub bounds: Option<Bounds>,
}

struct Persisted {
    last_sequence: u64,
    log_number: u64,
    compact_pointer: Vec<Vec<u8>>, // per level, user key of the last compacted file
    bounds: Bounds,
}

pub struct VersionSet {
    dir: PathBuf,
    num_levels: usize,
    current: RwLock<Arc<Version>>,
    next_file_number: AtomicU64,
    state: Mutex<Persisted>,
    /// Cached `levels[0].len()` of the current version for the write path.
    l0_count: AtomicUsize,
    /// Serializes MANIFEST writes.
    manifest_lock: Mutex<()>,
    /// Where the handles of this set's tables are kept.
    tables: Arc<TableCache>,
}

impl VersionSet {
    /// Open or create. Returns the set and whether a MANIFEST already existed.
    /// `tables` is the cache the set's tables are opened through.
    pub fn open(
        dir: &Path,
        num_levels: usize,
        tables: Arc<TableCache>,
    ) -> Result<(VersionSet, bool)> {
        let path = dir.join("MANIFEST");
        let existed = path.exists();
        let doc: ManifestDoc = if existed {
            let bytes = fs::read(&path)?;
            serde_json::from_slice(&bytes).or_else(|e| corrupt(format!("MANIFEST: {e}")))?
        } else {
            ManifestDoc {
                format: 1,
                next_file_number: 1,
                last_sequence: 0,
                log_number: 0,
                levels: vec![Vec::new(); num_levels],
                bounds: Bounds::default(),
            }
        };
        if doc.format != 1 {
            return corrupt("MANIFEST format version");
        }
        if doc.levels.len() != num_levels {
            return corrupt(format!(
                "MANIFEST has {} levels, options say {}",
                doc.levels.len(),
                num_levels
            ));
        }
        let mut levels: Vec<Vec<Arc<LiveFile>>> = Vec::with_capacity(num_levels);
        for (li, l) in doc.levels.iter().enumerate() {
            let mut files: Vec<Arc<LiveFile>> = l
                .iter()
                .map(|m| {
                    Arc::new(LiveFile {
                        meta: m.clone(),
                        path: table_path(dir, m.number),
                        obsolete: AtomicBool::new(false),
                        tables: tables.clone(),
                    })
                })
                .collect();
            sort_level(li, &mut files);
            levels.push(files);
        }
        let vs = VersionSet {
            dir: dir.to_path_buf(),
            num_levels,
            l0_count: AtomicUsize::new(levels[0].len()),
            current: RwLock::new(Arc::new(Version { levels })),
            next_file_number: AtomicU64::new(doc.next_file_number),
            state: Mutex::new(Persisted {
                last_sequence: doc.last_sequence,
                log_number: doc.log_number,
                compact_pointer: vec![Vec::new(); num_levels],
                bounds: doc.bounds,
            }),
            manifest_lock: Mutex::new(()),
            tables,
        };
        if !existed {
            vs.write_manifest(&vs.current())?;
        }
        Ok((vs, existed))
    }

    pub fn current(&self) -> Arc<Version> {
        self.current.read().clone()
    }

    pub fn new_file_number(&self) -> u64 {
        self.next_file_number.fetch_add(1, AO::Relaxed)
    }

    /// Make sure no future file number collides with a file that already
    /// exists on disk. A crash can leave files (a rotated WAL, a half-written
    /// table) whose numbers were handed out but never reached the MANIFEST.
    pub fn ensure_file_number_above(&self, n: u64) {
        self.next_file_number.fetch_max(n + 1, AO::Relaxed);
    }

    pub fn last_sequence(&self) -> u64 {
        self.state.lock().last_sequence
    }

    pub fn log_number(&self) -> u64 {
        self.state.lock().log_number
    }

    pub fn l0_count(&self) -> usize {
        self.l0_count.load(AO::Relaxed)
    }

    pub fn num_levels(&self) -> usize {
        self.num_levels
    }

    pub fn compact_pointer(&self, level: usize) -> Vec<u8> {
        self.state.lock().compact_pointer[level].clone()
    }

    pub fn set_compact_pointer(&self, level: usize, ukey: &[u8]) {
        self.state.lock().compact_pointer[level] = ukey.to_vec();
    }

    /// Build the new version, persist it, then publish it. Files in
    /// `edit.deleted` are marked obsolete and unlinked once unreferenced.
    pub fn log_and_apply(&self, edit: VersionEdit) -> Result<Arc<Version>> {
        let _g = self.manifest_lock.lock();
        let base = self.current();
        let mut levels = base.levels.clone();
        let mut removed: Vec<Arc<LiveFile>> = Vec::new();
        for (level, number) in &edit.deleted {
            if let Some(i) = levels[*level].iter().position(|f| f.meta.number == *number) {
                removed.push(levels[*level].remove(i));
            } else {
                return corrupt(format!(
                    "edit deletes unknown file {number} at level {level}"
                ));
            }
        }
        for (level, meta) in &edit.added {
            // A trivial move deletes a file at one level and adds it at
            // another: it keeps its owner.
            let moved = removed.iter().position(|f| f.meta.number == meta.number);
            levels[*level].push(match moved {
                Some(i) => removed.swap_remove(i),
                None => Arc::new(LiveFile {
                    meta: meta.clone(),
                    path: table_path(&self.dir, meta.number),
                    obsolete: AtomicBool::new(false),
                    tables: self.tables.clone(),
                }),
            });
        }
        for (li, l) in levels.iter_mut().enumerate() {
            sort_level(li, l);
        }
        let new = Arc::new(Version { levels });
        {
            let mut st = self.state.lock();
            if let Some(ln) = edit.log_number {
                st.log_number = ln;
            }
            if let Some(ls) = edit.last_sequence {
                st.last_sequence = st.last_sequence.max(ls);
            }
            if let Some(b) = &edit.bounds {
                st.bounds = b.clone();
            }
        }
        self.write_manifest(&new)?;
        self.l0_count.store(new.levels[0].len(), AO::Relaxed);
        *self.current.write() = new.clone();
        for f in removed {
            f.obsolete.store(true, AO::Release);
        }
        Ok(new)
    }

    fn write_manifest(&self, v: &Version) -> Result<()> {
        let st = self.state.lock();
        let doc = ManifestDoc {
            format: 1,
            next_file_number: self.next_file_number.load(AO::Relaxed),
            last_sequence: st.last_sequence,
            log_number: st.log_number,
            levels: v
                .levels
                .iter()
                .map(|l| l.iter().map(|f| f.meta.clone()).collect())
                .collect(),
            bounds: st.bounds.clone(),
        };
        drop(st);
        write_manifest_doc(&self.dir, &doc)
    }

    pub fn bounds(&self) -> Bounds {
        self.state.lock().bounds.clone()
    }

    /// Write a MANIFEST for a new directory that shares `v`'s files (hard
    /// linked by the caller) but serves only `bounds`. Its log number is the
    /// next file number, so nothing is replayed on first open.
    pub fn write_manifest_for_split(
        &self,
        new_dir: &Path,
        v: &Version,
        bounds: Bounds,
    ) -> Result<()> {
        let st = self.state.lock();
        let next = self.next_file_number.load(AO::Relaxed);
        let doc = ManifestDoc {
            format: 1,
            next_file_number: next,
            last_sequence: st.last_sequence,
            log_number: next,
            levels: v
                .levels
                .iter()
                .map(|l| l.iter().map(|f| f.meta.clone()).collect())
                .collect(),
            bounds,
        };
        drop(st);
        write_manifest_doc(new_dir, &doc)
    }

    /// Every table file number referenced by the current version.
    pub fn live_table_numbers(&self) -> Vec<u64> {
        self.current()
            .levels
            .iter()
            .flatten()
            .map(|f| f.meta.number)
            .collect()
    }
}

fn sort_level(level: usize, files: &mut [Arc<LiveFile>]) {
    if level == 0 {
        files.sort_by_key(|f| std::cmp::Reverse(f.meta.number));
    } else {
        files.sort_by(|a, b| a.meta.smallest_user().cmp(b.meta.smallest_user()));
    }
}

/// Serialize `doc` and hand it to `w` in one `write_all`. Serializing
/// straight into a `File` made each of serde_json's small writes (a
/// number, a comma) its own system call: most of the compaction
/// thread's time under TPC-C (docs/tpcc.md, "Where the CPU goes").
fn write_manifest_to(w: &mut impl std::io::Write, doc: &ManifestDoc) -> Result<()> {
    let bytes = serde_json::to_vec(doc).map_err(std::io::Error::other)?;
    w.write_all(&bytes)?;
    Ok(())
}

thread_local! {
    /// `write` calls that manifest files written on this thread received.
    static MANIFEST_WRITE_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The manifest file, counting the `write` calls it gets, so a test can pin
/// that writing a manifest is one call on the path compaction takes.
struct CountedFile(fs::File);

impl std::io::Write for CountedFile {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        MANIFEST_WRITE_CALLS.with(|c| c.set(c.get() + 1));
        std::io::Write::write(&mut self.0, b)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        std::io::Write::flush(&mut self.0)
    }
}

fn write_manifest_doc(dir: &Path, doc: &ManifestDoc) -> Result<()> {
    let tmp = dir.join("MANIFEST.tmp");
    let path = dir.join("MANIFEST");
    {
        let mut f = CountedFile(fs::File::create(&tmp)?);
        write_manifest_to(&mut f, doc)?;
        f.0.sync_all()?;
    }
    fs::rename(&tmp, &path)?;
    // Make the rename durable.
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{make_internal_key, Kind};

    fn meta(n: u64, lo: &str, hi: &str) -> FileMeta {
        FileMeta {
            number: n,
            size: 100,
            smallest: make_internal_key(lo.as_bytes(), 1, Kind::Put),
            largest: make_internal_key(hi.as_bytes(), 1, Kind::Put),
            num_entries: 10,
            plain: PlainKeys::Unknown,
        }
    }

    /// Counts the calls a writer gets, as the file would count system calls.
    struct CountingWriter {
        writes: usize,
        bytes: Vec<u8>,
    }

    impl std::io::Write for CountingWriter {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.writes += 1;
            self.bytes.extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn tables() -> Arc<TableCache> {
        Arc::new(TableCache::new(16, 1))
    }

    #[test]
    fn the_manifest_reaches_the_file_in_one_write_and_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let (vs, _) = VersionSet::open(dir.path(), 7, tables()).unwrap();
        let mut e = VersionEdit::default();
        for n in 0..40 {
            e.added
                .push((1, meta(n + 2, &format!("k{n:03}"), &format!("k{n:03}z"))));
        }
        vs.log_and_apply(e).unwrap();
        let on_disk = fs::read(dir.path().join("MANIFEST")).unwrap();
        let doc: ManifestDoc = serde_json::from_slice(&on_disk).unwrap();
        let mut w = CountingWriter {
            writes: 0,
            bytes: Vec::new(),
        };
        write_manifest_to(&mut w, &doc).unwrap();
        // Serializing into the writer directly made thousands of calls here.
        assert_eq!(w.writes, 1);
        // The same bytes as before: an existing MANIFEST still reads.
        assert_eq!(w.bytes, on_disk);
    }

    #[test]
    fn applying_an_edit_writes_the_manifest_file_in_one_call() {
        // 40 files is a small manifest; 400 is several times a `BufWriter`'s
        // 8 KiB, so a buffered writer would reach the file in several calls.
        for files in [40u64, 400] {
            let dir = tempfile::tempdir().unwrap();
            let (vs, _) = VersionSet::open(dir.path(), 7, tables()).unwrap();
            let mut e = VersionEdit::default();
            for n in 0..files {
                e.added
                    .push((1, meta(n + 2, &format!("k{n:04}"), &format!("k{n:04}z"))));
            }
            let before = MANIFEST_WRITE_CALLS.with(|c| c.get());
            vs.log_and_apply(e).unwrap();
            // The path compaction takes, not only the helper: one manifest,
            // one `write` (serde_json into the file directly made over 3,000
            // for 40 files).
            assert_eq!(
                MANIFEST_WRITE_CALLS.with(|c| c.get()) - before,
                1,
                "{files} files"
            );
            if files == 400 {
                let len = fs::metadata(dir.path().join("MANIFEST")).unwrap().len();
                assert!(len > 4 * 8192, "manifest of {len} bytes");
            }
        }
    }

    #[test]
    fn manifest_round_trip_and_lookup() {
        let dir = tempfile::tempdir().unwrap();
        let (vs, existed) = VersionSet::open(dir.path(), 7, tables()).unwrap();
        assert!(!existed);
        assert_eq!(vs.new_file_number(), 1);
        let mut e = VersionEdit::default();
        e.added.push((1, meta(2, "m", "p")));
        e.added.push((1, meta(3, "a", "c")));
        e.added.push((0, meta(4, "a", "z")));
        e.added.push((0, meta(5, "k", "l")));
        e.log_number = Some(6);
        e.last_sequence = Some(99);
        let v = vs.log_and_apply(e).unwrap();
        assert_eq!(
            v.levels[0]
                .iter()
                .map(|f| f.meta.number)
                .collect::<Vec<_>>(),
            [5, 4]
        );
        assert_eq!(
            v.levels[1]
                .iter()
                .map(|f| f.meta.number)
                .collect::<Vec<_>>(),
            [3, 2]
        );
        assert_eq!(v.find_file(1, b"b").unwrap().meta.number, 3);
        assert_eq!(v.find_file(1, b"n").unwrap().meta.number, 2);
        assert!(v.find_file(1, b"d").is_none());
        assert!(v.find_file(1, b"q").is_none());
        assert!(v.key_may_exist_below(0, b"n"));
        assert!(!v.key_may_exist_below(1, b"n"));
        assert_eq!(v.overlapping(1, Some(b"b"), Some(b"n")).len(), 2);
        assert_eq!(v.overlapping(1, Some(b"d"), Some(b"l")).len(), 0);
        assert_eq!(vs.l0_count(), 2);
        drop(vs);

        let (vs, existed) = VersionSet::open(dir.path(), 7, tables()).unwrap();
        assert!(existed);
        assert_eq!(vs.log_number(), 6);
        assert_eq!(vs.last_sequence(), 99);
        assert_eq!(vs.new_file_number(), 2);
        let v = vs.current();
        assert_eq!(v.num_files(), 4);
        // Deleting then dropping the version unlinks the file.
        let p = table_path(dir.path(), 5);
        std::fs::write(&p, b"x").unwrap();
        let mut e = VersionEdit::default();
        e.deleted.push((0, 5));
        let v2 = vs.log_and_apply(e).unwrap();
        assert!(p.exists(), "old version still references it");
        drop(v);
        assert!(!p.exists());
        assert_eq!(v2.levels[0].len(), 1);
        assert!(matches!(
            VersionSet::open(dir.path(), 3, tables()),
            Err(crate::Error::Corruption(_))
        ));
    }

    #[test]
    fn the_tracker_reports_the_first_and_last_key_outside_the_prefix() {
        let mut t = PlainTracker::new(Some(b"\x00\x00"));
        for k in [&b"\x00\x00a"[..], b"\x00\x00b", b"k1", b"k1", b"k2", b"k9"] {
            t.add(k);
        }
        assert_eq!(t.finish(), PlainKeys::Range(b"k1".to_vec(), b"k9".to_vec()));

        let mut t = PlainTracker::new(Some(b"\x00\x00"));
        t.add(b"\x00\x00a");
        assert_eq!(t.finish(), PlainKeys::None);

        // A prefix that sorts in the middle: the keys around it count.
        let mut t = PlainTracker::new(Some(b"m"));
        for k in [&b"a"[..], b"m1", b"m2", b"z"] {
            t.add(k);
        }
        assert_eq!(t.finish(), PlainKeys::Range(b"a".to_vec(), b"z".to_vec()));

        // No prefix configured: nothing is recorded.
        let mut t = PlainTracker::new(None);
        t.add(b"a");
        assert_eq!(t.finish(), PlainKeys::Unknown);
    }

    #[test]
    fn a_file_entry_without_the_plain_keys_reads_as_unknown_and_writes_as_before() {
        let old = meta(7, "a", "b");
        let json = serde_json::to_string(&old).unwrap();
        assert!(!json.contains("plain"), "{json}");
        assert_eq!(serde_json::from_str::<FileMeta>(&json).unwrap(), old);

        let mut new = meta(8, "a", "b");
        new.plain = PlainKeys::Range(b"a".to_vec(), b"b".to_vec());
        let json = serde_json::to_string(&new).unwrap();
        assert_eq!(serde_json::from_str::<FileMeta>(&json).unwrap(), new);
        new.plain = PlainKeys::None;
        let json = serde_json::to_string(&new).unwrap();
        assert_eq!(serde_json::from_str::<FileMeta>(&json).unwrap(), new);
        assert_eq!(new.plain_range(), None);
    }
}
