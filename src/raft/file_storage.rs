//! Durable Raft log: one append-only file of checksummed records, rewritten
//! from the latest snapshot when it grows past a threshold.
//!
//! ```text
//! record = crc32 u32 | len u32 | kind u8 | payload
//!   kind 1  HardState   payload = term, vote, commit
//!   kind 2  Entries     payload = count, entries...  (replaces the suffix
//!                       from entries[0].index, the Raft truncate-on-conflict)
//!   kind 3  Snapshot    payload = meta + state-machine bytes
//! ```
//!
//! Recovery replays the file and stops at EOF or at the first record whose
//! length or checksum fails (a torn tail from a crash); the tail is cut.
//! Mutators append records and set a dirty flag; the owner calls `sync`
//! once per `Ready`, before sending any message, which is what makes votes
//! and acknowledgements durable.

use super::codec::{
    get_entry, get_hard_state, get_snapshot, put_entry, put_hard_state, put_snapshot,
};
use super::storage::{Result, Storage, StorageError};
use super::{ConfState, Entry, EntryKind, HardState, Snapshot, SnapshotMeta};
use crate::coding::{claimed, get_u32, get_varint, put_u32, put_varint};
use parking_lot::Mutex;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const LOG_NAME: &str = "raft.log";
const TMP_NAME: &str = "raft.log.tmp";
const KIND_HARD: u8 = 1;
const KIND_ENTRIES: u8 = 2;
const KIND_SNAPSHOT: u8 = 3;

struct Inner {
    dir: PathBuf,
    file: File,
    hard: HardState,
    snapshot: Snapshot,
    /// `entries[0]` is a dummy at the snapshot index carrying its term.
    entries: Vec<Entry>,
    /// Bytes appended since the file was last rewritten.
    appended: u64,
    /// Rewrite the file when `appended` exceeds this.
    rewrite_bytes: u64,
    sync: bool,
    dirty: bool,
    /// If set, `sync` shares one drive-cache flush with every other log
    /// that opened the same file (`crate::shared_flush`).
    shared: Option<crate::shared_flush::SharedFlush>,
}

/// Clone shares the same underlying log.
#[derive(Clone)]
pub struct FileStorage {
    inner: Arc<Mutex<Inner>>,
}

fn io(e: std::io::Error) -> StorageError {
    StorageError::Other(format!("io: {e}"))
}

fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(payload.len() + 1);
    body.push(kind);
    body.extend_from_slice(payload);
    let mut out = Vec::with_capacity(body.len() + 8);
    put_u32(&mut out, crc32fast::hash(&body));
    put_u32(&mut out, body.len() as u32);
    out.extend_from_slice(&body);
    out
}

impl FileStorage {
    /// Open or create the log in `dir`. A new log starts at index 0 with
    /// `initial_conf` as the membership; an existing log ignores it.
    pub fn open(dir: &Path, initial_conf: ConfState, sync: bool) -> Result<FileStorage> {
        fs::create_dir_all(dir).map_err(io)?;
        let path = dir.join(LOG_NAME);
        let mut hard = HardState::default();
        let mut snapshot = Snapshot {
            meta: SnapshotMeta {
                index: 0,
                term: 0,
                conf: initial_conf,
            },
            data: Vec::new(),
        };
        let mut entries = vec![Entry::default()];
        let mut appended = 0u64;
        if path.exists() {
            let mut buf = Vec::new();
            File::open(&path)
                .map_err(io)?
                .read_to_end(&mut buf)
                .map_err(io)?;
            let good = replay(&buf, &mut hard, &mut snapshot, &mut entries)?;
            if good < buf.len() {
                // Torn tail: cut it so the next append is well-formed.
                let f = OpenOptions::new().write(true).open(&path).map_err(io)?;
                f.set_len(good as u64).map_err(io)?;
                f.sync_all().map_err(io)?;
            }
            appended = good as u64;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(io)?;
        let fresh = appended == 0;
        let s = FileStorage {
            inner: Arc::new(Mutex::new(Inner {
                dir: dir.to_path_buf(),
                file,
                hard,
                snapshot,
                entries,
                appended,
                rewrite_bytes: 64 << 20,
                sync,
                dirty: false,
                shared: None,
            })),
        };
        if fresh {
            // Seed the file so a restart knows the membership.
            let mut inner = s.inner.lock();
            let mut p = Vec::new();
            put_snapshot(&mut p, &inner.snapshot);
            inner.write_record(KIND_SNAPSHOT, &p)?;
            inner.sync_now()?;
        }
        Ok(s)
    }

    /// From now on `sync` makes the log durable through `shared`: a plain
    /// `fsync` of the log, then one drive-cache flush that may also serve
    /// other logs. The rewrite of the whole file still syncs on its own.
    pub fn set_shared_flush(&self, shared: crate::shared_flush::SharedFlush) {
        self.inner.lock().shared = Some(shared);
    }

    /// Rewrite threshold in bytes (default 64 MiB). Tests use a small one.
    pub fn set_rewrite_bytes(&self, n: u64) {
        self.inner.lock().rewrite_bytes = n;
    }

    pub fn set_hard_state(&self, hs: HardState) -> Result<()> {
        let mut s = self.inner.lock();
        if s.hard == hs {
            return Ok(());
        }
        if crate::rt::io_fault("raft-log-hard-state") {
            return Err(StorageError::Other(
                "raft hard state write failed (injected)".into(),
            ));
        }
        // Raft needs the term and the vote on stable storage before a
        // message that depends on them is sent. The commit index it does
        // not: a restart may begin from an older one and learns the rest
        // from the leader, or from what its own state machine has applied
        // (`RawNode::set_applied`). So a record that moves only the commit
        // index is written but asks for no sync of its own; the next sync
        // for entries, a term or a vote carries it.
        let commit_only = s.hard.term == hs.term && s.hard.vote == hs.vote;
        let was_dirty = s.dirty;
        s.hard = hs;
        let mut p = Vec::new();
        put_hard_state(&mut p, &hs);
        s.write_record(KIND_HARD, &p)?;
        if commit_only && !crate::broken("raft-sync-commit-index") {
            s.dirty = was_dirty;
        }
        Ok(())
    }

    pub fn hard_state(&self) -> HardState {
        self.inner.lock().hard
    }

    /// Append, truncating any existing suffix that conflicts with
    /// `entries[0].index`.
    pub fn append(&self, entries: &[Entry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        if crate::rt::io_fault("raft-log-append") {
            return Err(StorageError::Other(
                "raft log append failed (injected)".into(),
            ));
        }
        let mut s = self.inner.lock();
        let first = s.entries[0].index + 1;
        let last = s.entries[0].index + s.entries.len() as u64 - 1;
        if entries[entries.len() - 1].index < first {
            return Ok(());
        }
        let ents = if entries[0].index < first {
            &entries[(first - entries[0].index) as usize..]
        } else {
            entries
        };
        let offset = ents[0].index - s.entries[0].index;
        if offset > s.entries.len() as u64 {
            return Err(StorageError::Other(format!(
                "append gap: last {last}, appending from {}",
                ents[0].index
            )));
        }
        s.entries.truncate(offset as usize);
        s.entries.extend_from_slice(ents);
        let mut p = Vec::new();
        put_varint(&mut p, ents.len() as u64);
        for e in ents {
            put_entry(&mut p, e);
        }
        s.write_record(KIND_ENTRIES, &p)?;
        s.maybe_rewrite()
    }

    /// Replace everything with `snap` (a snapshot received from the leader).
    pub fn apply_snapshot(&self, snap: Snapshot) -> Result<()> {
        let mut s = self.inner.lock();
        if snap.meta.index < s.snapshot.meta.index {
            return Err(StorageError::Other("snapshot out of date".into()));
        }
        s.entries = vec![Entry {
            term: snap.meta.term,
            index: snap.meta.index,
            ..Default::default()
        }];
        s.hard.commit = s.hard.commit.max(snap.meta.index);
        s.snapshot = snap;
        s.rewrite()
    }

    /// Record a snapshot of the state machine at `index` (in the log) and
    /// remember `conf`. Does not compact.
    pub fn create_snapshot(&self, index: u64, conf: ConfState, data: Vec<u8>) -> Result<Snapshot> {
        let mut s = self.inner.lock();
        let first = s.entries[0].index;
        if index <= s.snapshot.meta.index {
            return Err(StorageError::Compacted);
        }
        let last = first + s.entries.len() as u64 - 1;
        if index > last {
            return Err(StorageError::Unavailable);
        }
        let term = s.entries[(index - first) as usize].term;
        s.snapshot = Snapshot {
            meta: SnapshotMeta { index, term, conf },
            data,
        };
        let mut p = Vec::new();
        put_snapshot(&mut p, &s.snapshot);
        s.write_record(KIND_SNAPSHOT, &p)?;
        Ok(s.snapshot.clone())
    }

    /// Replace the stored snapshot's payload, keeping its index and term.
    pub fn set_snapshot_data(&self, data: Vec<u8>) -> Result<Snapshot> {
        let mut s = self.inner.lock();
        s.snapshot.data = data;
        let mut p = Vec::new();
        put_snapshot(&mut p, &s.snapshot);
        s.write_record(KIND_SNAPSHOT, &p)?;
        Ok(s.snapshot.clone())
    }

    /// Drop entries below `index` and rewrite the file from the snapshot.
    pub fn compact(&self, index: u64) -> Result<()> {
        let mut s = self.inner.lock();
        let first = s.entries[0].index;
        if index <= first {
            return Err(StorageError::Compacted);
        }
        let last = first + s.entries.len() as u64 - 1;
        if index > last {
            return Err(StorageError::Unavailable);
        }
        let off = (index - first) as usize;
        let mut rest = s.entries.split_off(off);
        rest[0].data.clear();
        rest[0].kind = EntryKind::Normal;
        s.entries = rest;
        s.rewrite()
    }

    /// Make every mutation since the last `sync` durable. Under a
    /// simulation it may fail (`rt::io_fault("raft-log-sync")`), as a disk
    /// can; so may `append` and `set_hard_state`, each at its own point.
    pub fn sync(&self) -> Result<()> {
        if crate::rt::io_fault("raft-log-sync") {
            return Err(StorageError::Other(
                "raft log sync failed (injected)".into(),
            ));
        }
        self.inner.lock().sync_now()
    }

    pub fn entries_vec(&self) -> Vec<Entry> {
        self.inner.lock().entries[1..].to_vec()
    }

    pub fn file_len(&self) -> u64 {
        self.inner.lock().appended
    }
}

impl Inner {
    fn write_record(&mut self, kind: u8, payload: &[u8]) -> Result<()> {
        let rec = frame(kind, payload);
        self.file.write_all(&rec).map_err(io)?;
        self.appended += rec.len() as u64;
        self.dirty = true;
        Ok(())
    }

    fn sync_now(&mut self) -> Result<()> {
        if self.dirty && self.sync {
            match &self.shared {
                Some(s) => s.sync(&self.file).map_err(io)?,
                None => self.file.sync_all().map_err(io)?,
            }
        }
        self.dirty = false;
        Ok(())
    }

    fn maybe_rewrite(&mut self) -> Result<()> {
        if self.appended > self.rewrite_bytes {
            self.rewrite()
        } else {
            Ok(())
        }
    }

    /// Write snapshot + hard state + all entries to a fresh file and swap
    /// it in atomically.
    fn rewrite(&mut self) -> Result<()> {
        let tmp = self.dir.join(TMP_NAME);
        let path = self.dir.join(LOG_NAME);
        let mut out = Vec::new();
        let mut p = Vec::new();
        put_snapshot(&mut p, &self.snapshot);
        out.extend_from_slice(&frame(KIND_SNAPSHOT, &p));
        p.clear();
        put_hard_state(&mut p, &self.hard);
        out.extend_from_slice(&frame(KIND_HARD, &p));
        if self.entries.len() > 1 {
            p.clear();
            put_varint(&mut p, (self.entries.len() - 1) as u64);
            for e in &self.entries[1..] {
                put_entry(&mut p, e);
            }
            out.extend_from_slice(&frame(KIND_ENTRIES, &p));
        }
        {
            let mut f = File::create(&tmp).map_err(io)?;
            f.write_all(&out).map_err(io)?;
            f.sync_all().map_err(io)?;
        }
        fs::rename(&tmp, &path).map_err(io)?;
        File::open(&self.dir).map_err(io)?.sync_all().map_err(io)?;
        self.file = OpenOptions::new().append(true).open(&path).map_err(io)?;
        self.appended = out.len() as u64;
        self.dirty = false;
        Ok(())
    }
}

/// Replay `buf`, returning the number of bytes that formed whole, valid
/// records.
fn replay(
    buf: &[u8],
    hard: &mut HardState,
    snapshot: &mut Snapshot,
    entries: &mut Vec<Entry>,
) -> Result<usize> {
    let mut pos = 0usize;
    while pos + 8 <= buf.len() {
        let crc = get_u32(&buf[pos..]);
        let len = get_u32(&buf[pos + 4..]) as usize;
        let start = pos + 8;
        let end = match start.checked_add(len) {
            Some(e) if e <= buf.len() && len >= 1 => e,
            _ => break,
        };
        let body = &buf[start..end];
        if crc32fast::hash(body) != crc {
            break;
        }
        let payload = &body[1..];
        let mut p = 0usize;
        let ok = match body[0] {
            KIND_HARD => match get_hard_state(payload, &mut p) {
                Some(hs) => {
                    *hard = hs;
                    true
                }
                None => false,
            },
            KIND_ENTRIES => match get_varint(payload, &mut p) {
                Some(n) => {
                    let mut batch = Vec::with_capacity(claimed(n, payload.len() - p));
                    let mut good = true;
                    for _ in 0..n {
                        match get_entry(payload, &mut p) {
                            Some(e) => batch.push(e),
                            None => {
                                good = false;
                                break;
                            }
                        }
                    }
                    if good && !batch.is_empty() {
                        let base = entries[0].index;
                        let off = batch[0].index.saturating_sub(base) as usize;
                        if batch[0].index > base && off <= entries.len() {
                            entries.truncate(off);
                            entries.extend(batch);
                        } else {
                            return Err(StorageError::Other(format!(
                                "log corrupt: entries from {} but dummy at {base}, len {}",
                                batch[0].index,
                                entries.len()
                            )));
                        }
                    }
                    good
                }
                None => false,
            },
            KIND_SNAPSHOT => match get_snapshot(payload, &mut p) {
                Some(s) => {
                    // A snapshot record resets the log when it is ahead of
                    // the current dummy (install or compaction) and keeps
                    // the entries when it only marks a point inside them.
                    let first = entries[0].index;
                    let last = first + entries.len() as u64 - 1;
                    if s.meta.index > last || s.meta.index < first {
                        *entries = vec![Entry {
                            term: s.meta.term,
                            index: s.meta.index,
                            ..Default::default()
                        }];
                    }
                    hard.commit = hard.commit.max(s.meta.index);
                    *snapshot = s;
                    true
                }
                None => false,
            },
            _ => false,
        };
        if !ok {
            break;
        }
        pos = end;
    }
    Ok(pos)
}

impl Storage for FileStorage {
    fn initial_state(&self) -> (HardState, ConfState) {
        let s = self.inner.lock();
        (s.hard, s.snapshot.meta.conf.clone())
    }

    fn entries(&self, lo: u64, hi: u64) -> Result<Vec<Entry>> {
        let s = self.inner.lock();
        let first = s.entries[0].index + 1;
        if lo < first {
            return Err(StorageError::Compacted);
        }
        let last = s.entries[0].index + s.entries.len() as u64 - 1;
        if hi > last + 1 {
            return Err(StorageError::Unavailable);
        }
        let base = s.entries[0].index;
        Ok(s.entries[(lo - base) as usize..(hi - base) as usize].to_vec())
    }

    fn term(&self, idx: u64) -> Result<u64> {
        let s = self.inner.lock();
        let base = s.entries[0].index;
        if idx < base {
            return Err(StorageError::Compacted);
        }
        match s.entries.get((idx - base) as usize) {
            Some(e) => Ok(e.term),
            None => Err(StorageError::Unavailable),
        }
    }

    fn first_index(&self) -> u64 {
        self.inner.lock().entries[0].index + 1
    }

    fn last_index(&self) -> u64 {
        let s = self.inner.lock();
        s.entries[0].index + s.entries.len() as u64 - 1
    }

    fn snapshot(&self) -> Result<Snapshot> {
        Ok(self.inner.lock().snapshot.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ent(term: u64, index: u64) -> Entry {
        Entry {
            term,
            index,
            kind: EntryKind::Normal,
            data: vec![index as u8; 3],
        }
    }

    fn conf() -> ConfState {
        ConfState {
            voters: vec![1, 2, 3],
            learners: vec![],
        }
    }

    /// A hard state that moves only the commit index asks for no sync of
    /// its own; a new term or vote does. A sync that was already owed stays
    /// owed, and the record is in the file either way.
    #[test]
    fn only_a_term_or_a_vote_asks_for_a_sync() {
        let dir = tempfile::tempdir().unwrap();
        let hs = |term, vote, commit| HardState { term, vote, commit };
        {
            let s = FileStorage::open(dir.path(), conf(), false).unwrap();
            let owed = |s: &FileStorage| s.inner.lock().dirty;
            s.sync().unwrap();
            assert!(!owed(&s));
            s.set_hard_state(hs(1, Some(2), 0)).unwrap();
            assert!(owed(&s), "a vote");
            s.sync().unwrap();
            s.append(&[ent(1, 1), ent(1, 2)]).unwrap();
            assert!(owed(&s), "entries");
            s.sync().unwrap();
            s.set_hard_state(hs(1, Some(2), 2)).unwrap();
            assert!(!owed(&s), "the commit index alone");
            s.append(&[ent(1, 3)]).unwrap();
            s.set_hard_state(hs(1, Some(2), 3)).unwrap();
            assert!(owed(&s), "the sync the entry asked for was dropped");
            s.sync().unwrap();
            s.set_hard_state(hs(2, Some(2), 3)).unwrap();
            assert!(owed(&s), "a term");
            s.sync().unwrap();
            s.set_hard_state(hs(2, None, 3)).unwrap();
            assert!(owed(&s), "a vote taken back");
            s.sync().unwrap();
            s.set_hard_state(hs(2, None, 2)).unwrap();
            assert!(!owed(&s));
        }
        let s = FileStorage::open(dir.path(), ConfState::default(), false).unwrap();
        assert_eq!(s.hard_state(), hs(2, None, 2));
    }

    #[test]
    fn append_hard_state_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = FileStorage::open(dir.path(), conf(), false).unwrap();
            s.append(&[ent(1, 1), ent(1, 2), ent(1, 3)]).unwrap();
            s.set_hard_state(HardState {
                term: 2,
                vote: Some(3),
                commit: 2,
            })
            .unwrap();
            // Conflict: replace 3 with a term-2 entry and add 4.
            s.append(&[ent(2, 3), ent(2, 4)]).unwrap();
            s.sync().unwrap();
        }
        let s = FileStorage::open(dir.path(), ConfState::default(), false).unwrap();
        let (hs, cs) = s.initial_state();
        assert_eq!(hs.term, 2);
        assert_eq!(hs.vote, Some(3));
        assert_eq!(hs.commit, 2);
        assert_eq!(cs, conf());
        assert_eq!(s.first_index(), 1);
        assert_eq!(s.last_index(), 4);
        assert_eq!(s.term(3).unwrap(), 2);
        assert_eq!(s.entries(1, 5).unwrap().len(), 4);
    }

    #[test]
    fn snapshot_compact_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = FileStorage::open(dir.path(), conf(), false).unwrap();
            let ents: Vec<Entry> = (1..=10).map(|i| ent(1, i)).collect();
            s.append(&ents).unwrap();
            s.set_hard_state(HardState {
                term: 1,
                vote: None,
                commit: 10,
            })
            .unwrap();
            s.create_snapshot(7, conf(), b"state@7".to_vec()).unwrap();
            s.compact(7).unwrap();
            assert_eq!(s.first_index(), 8);
            assert_eq!(s.last_index(), 10);
            assert_eq!(s.term(7).unwrap(), 1);
            assert_eq!(s.entries(1, 2), Err(StorageError::Compacted));
        }
        let s = FileStorage::open(dir.path(), ConfState::default(), false).unwrap();
        assert_eq!(s.first_index(), 8);
        assert_eq!(s.last_index(), 10);
        let snap = s.snapshot().unwrap();
        assert_eq!(snap.meta.index, 7);
        assert_eq!(snap.data, b"state@7");
        assert_eq!(s.hard_state().commit, 10);
    }

    #[test]
    fn torn_tail_is_cut() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = FileStorage::open(dir.path(), conf(), false).unwrap();
            s.append(&[ent(1, 1), ent(1, 2)]).unwrap();
            s.sync().unwrap();
        }
        let path = dir.path().join(LOG_NAME);
        let mut bytes = fs::read(&path).unwrap();
        let good_len = bytes.len();
        // A half-written record.
        bytes.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef, 0x10, 0, 0, 0, 2, 1]);
        fs::write(&path, &bytes).unwrap();
        let s = FileStorage::open(dir.path(), ConfState::default(), false).unwrap();
        assert_eq!(s.last_index(), 2);
        assert_eq!(fs::metadata(&path).unwrap().len() as usize, good_len);
        s.append(&[ent(1, 3)]).unwrap();
        drop(s);
        let s = FileStorage::open(dir.path(), ConfState::default(), false).unwrap();
        assert_eq!(s.last_index(), 3);
    }

    /// A record with a good checksum whose entry count is absurd (written
    /// by a bug, say) is not replayed, and replay must not try to reserve
    /// room for that many entries first.
    #[test]
    fn a_record_claiming_more_entries_than_it_holds_is_not_replayed_or_allocated_for() {
        for count in [1u64 << 40, u64::MAX] {
            let dir = tempfile::tempdir().unwrap();
            {
                let s = FileStorage::open(dir.path(), conf(), false).unwrap();
                s.append(&[ent(1, 1), ent(1, 2)]).unwrap();
                s.sync().unwrap();
            }
            let path = dir.path().join(LOG_NAME);
            let mut bytes = fs::read(&path).unwrap();
            let mut payload = Vec::new();
            put_varint(&mut payload, count);
            bytes.extend_from_slice(&frame(KIND_ENTRIES, &payload));
            fs::write(&path, &bytes).unwrap();
            let s = FileStorage::open(dir.path(), ConfState::default(), false).unwrap();
            assert_eq!(s.last_index(), 2);
        }
    }

    #[test]
    fn rewrite_bounds_file_size() {
        let dir = tempfile::tempdir().unwrap();
        let s = FileStorage::open(dir.path(), conf(), false).unwrap();
        s.set_rewrite_bytes(2000);
        for i in 1..=200u64 {
            s.append(&[ent(1, i)]).unwrap();
            if i % 50 == 0 {
                s.create_snapshot(i, conf(), vec![]).unwrap();
                s.compact(i).unwrap();
            }
        }
        assert!(s.file_len() < 4000, "file_len {}", s.file_len());
        assert_eq!(s.first_index(), 201);
        assert_eq!(s.last_index(), 200);
        drop(s);
        let s = FileStorage::open(dir.path(), ConfState::default(), false).unwrap();
        assert_eq!(s.first_index(), 201);
        assert_eq!(s.snapshot().unwrap().meta.index, 200);
    }

    #[test]
    fn install_snapshot_replaces_log() {
        let dir = tempfile::tempdir().unwrap();
        let s = FileStorage::open(dir.path(), conf(), false).unwrap();
        s.append(&[ent(1, 1), ent(1, 2)]).unwrap();
        s.apply_snapshot(Snapshot {
            meta: SnapshotMeta {
                index: 50,
                term: 3,
                conf: conf(),
            },
            data: b"x".to_vec(),
        })
        .unwrap();
        assert_eq!(s.first_index(), 51);
        assert_eq!(s.term(50).unwrap(), 3);
        drop(s);
        let s = FileStorage::open(dir.path(), ConfState::default(), false).unwrap();
        assert_eq!(s.first_index(), 51);
        assert_eq!(s.hard_state().commit, 50);
    }
}
