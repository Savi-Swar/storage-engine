//! Log storage behind the Raft state machine.

use super::{ConfState, Entry, HardState, Snapshot};
use parking_lot::Mutex;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    /// The requested index is below the first index (compacted into a snapshot).
    Compacted,
    /// The requested index is above the last index.
    Unavailable,
    /// A snapshot is not available yet.
    SnapshotTemporarilyUnavailable,
    Other(String),
}

pub type Result<T> = std::result::Result<T, StorageError>;

/// Read side of the log. The owner mutates through the concrete type (see
/// [`MemStorage`]) after reading `Ready`.
pub trait Storage {
    fn initial_state(&self) -> (HardState, ConfState);
    /// Entries in `[lo, hi)`. `lo` must be >= `first_index()`.
    fn entries(&self, lo: u64, hi: u64) -> Result<Vec<Entry>>;
    /// Term of `idx`. `idx == first_index() - 1` is the snapshot's term.
    fn term(&self, idx: u64) -> Result<u64>;
    fn first_index(&self) -> u64;
    /// Index of the last entry; `first_index() - 1` when empty.
    fn last_index(&self) -> u64;
    fn snapshot(&self) -> Result<Snapshot>;
}

#[derive(Default)]
struct MemInner {
    hard: HardState,
    snapshot: Snapshot,
    /// `entries[0]` is a dummy at the snapshot index carrying its term.
    entries: Vec<Entry>,
}

/// In-memory log; `Clone` shares the same underlying state.
#[derive(Clone, Default)]
pub struct MemStorage {
    inner: Arc<Mutex<MemInner>>,
}

impl MemStorage {
    pub fn new() -> MemStorage {
        let mut s = MemInner::default();
        s.entries.push(Entry::default()); // dummy at index 0, term 0
        MemStorage {
            inner: Arc::new(Mutex::new(s)),
        }
    }

    pub fn new_with_conf(conf: ConfState) -> MemStorage {
        let s = MemStorage::new();
        s.inner.lock().snapshot.meta.conf = conf;
        s
    }

    pub fn set_hard_state(&self, hs: HardState) {
        self.inner.lock().hard = hs;
    }

    pub fn hard_state(&self) -> HardState {
        self.inner.lock().hard
    }

    /// Append, truncating any existing suffix that conflicts with
    /// `entries[0].index` (the Raft contract after a follower conflict).
    pub fn append(&self, entries: &[Entry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut s = self.inner.lock();
        let first = s.entries[0].index + 1;
        let last = s.entries[0].index + s.entries.len() as u64 - 1;
        if entries[entries.len() - 1].index < first {
            return Ok(()); // all compacted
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
        Ok(())
    }

    /// Replace everything with `snap`.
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
        Ok(())
    }

    /// Record a snapshot of the state machine at `index` (which must be
    /// in the log) and remember `conf`. Does not compact.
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
            meta: super::SnapshotMeta { index, term, conf },
            data,
        };
        Ok(s.snapshot.clone())
    }

    /// Drop entries below `index` (the new dummy is `index`).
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
        rest[0].kind = super::EntryKind::Normal;
        s.entries = rest;
        Ok(())
    }

    pub fn entries_vec(&self) -> Vec<Entry> {
        self.inner.lock().entries[1..].to_vec()
    }
}

impl Storage for MemStorage {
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
        let off = s.entries[0].index;
        Ok(s.entries[(lo - off) as usize..(hi - off) as usize].to_vec())
    }

    fn term(&self, idx: u64) -> Result<u64> {
        let s = self.inner.lock();
        let off = s.entries[0].index;
        if idx < off {
            return Err(StorageError::Compacted);
        }
        s.entries
            .get((idx - off) as usize)
            .map(|e| e.term)
            .ok_or(StorageError::Unavailable)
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
