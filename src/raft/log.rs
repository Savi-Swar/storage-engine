//! The Raft log view: stable entries in `Storage`, not-yet-persisted
//! entries in `unstable`, plus commit and apply indices.

use super::storage::{Storage, StorageError};
use super::{Entry, Snapshot};

pub struct RaftLog<S: Storage> {
    pub storage: S,
    /// Entries not yet handed to the owner for persistence.
    pub unstable: Vec<Entry>,
    /// Index of `unstable[0]` (or `last_stable + 1` when empty).
    pub unstable_offset: u64,
    /// A snapshot received from the leader that the owner must apply.
    pub pending_snapshot: Option<Snapshot>,
    pub committed: u64,
    pub applied: u64,
}

impl<S: Storage> RaftLog<S> {
    pub fn new(storage: S) -> RaftLog<S> {
        let last = storage.last_index();
        let hs = storage.initial_state().0;
        let first = storage.first_index();
        RaftLog {
            unstable: Vec::new(),
            unstable_offset: last + 1,
            pending_snapshot: None,
            committed: hs.commit,
            applied: first - 1,
            storage,
        }
    }

    pub fn first_index(&self) -> u64 {
        if let Some(s) = &self.pending_snapshot {
            return s.meta.index + 1;
        }
        self.storage.first_index()
    }

    pub fn last_index(&self) -> u64 {
        if !self.unstable.is_empty() {
            return self.unstable_offset + self.unstable.len() as u64 - 1;
        }
        if let Some(s) = &self.pending_snapshot {
            return s.meta.index;
        }
        self.storage.last_index()
    }

    pub fn last_term(&self) -> u64 {
        self.term(self.last_index()).unwrap_or(0)
    }

    pub fn term(&self, idx: u64) -> Option<u64> {
        if idx >= self.unstable_offset {
            return self
                .unstable
                .get((idx - self.unstable_offset) as usize)
                .map(|e| e.term);
        }
        if let Some(s) = &self.pending_snapshot {
            if idx == s.meta.index {
                return Some(s.meta.term);
            }
            if idx < s.meta.index {
                return None;
            }
        }
        self.storage.term(idx).ok()
    }

    /// Entries `[lo, hi)`, from storage and/or unstable.
    pub fn entries(&self, lo: u64, hi: u64) -> Result<Vec<Entry>, StorageError> {
        if lo >= hi {
            return Ok(Vec::new());
        }
        if hi > self.last_index() + 1 {
            return Err(StorageError::Unavailable);
        }
        let mut out = Vec::new();
        if lo < self.unstable_offset {
            let stable_hi = hi.min(self.unstable_offset);
            out.extend(self.storage.entries(lo, stable_hi)?);
        }
        if hi > self.unstable_offset {
            let ulo = lo.max(self.unstable_offset) - self.unstable_offset;
            let uhi = hi - self.unstable_offset;
            out.extend_from_slice(&self.unstable[ulo as usize..uhi as usize]);
        }
        Ok(out)
    }

    pub fn matches(&self, idx: u64, term: u64) -> bool {
        self.term(idx) == Some(term)
    }

    /// Candidate log at `(last_index, last_term)` is at least as up to date.
    pub fn is_up_to_date(&self, last_index: u64, last_term: u64) -> bool {
        let my_term = self.last_term();
        last_term > my_term || (last_term == my_term && last_index >= self.last_index())
    }

    /// Leader-side append of new entries at the end of the log.
    pub fn append(&mut self, entries: &[Entry]) -> u64 {
        if entries.is_empty() {
            return self.last_index();
        }
        let after = entries[0].index;
        assert!(
            after > self.committed,
            "appending {after} below committed {}",
            self.committed
        );
        self.truncate_and_append(entries);
        self.last_index()
    }

    fn truncate_and_append(&mut self, entries: &[Entry]) {
        let after = entries[0].index;
        if after == self.unstable_offset + self.unstable.len() as u64 {
            self.unstable.extend_from_slice(entries);
        } else if after <= self.unstable_offset {
            // Replace the whole unstable part; the owner's storage append
            // truncates its conflicting suffix from `after` as well.
            self.unstable_offset = after;
            self.unstable = entries.to_vec();
        } else {
            self.unstable
                .truncate((after - self.unstable_offset) as usize);
            self.unstable.extend_from_slice(entries);
        }
    }

    /// Follower-side: returns the index of the last new entry if
    /// `(prev_index, prev_term)` matches, or `None` to reject.
    pub fn maybe_append(
        &mut self,
        prev_index: u64,
        prev_term: u64,
        commit: u64,
        entries: &[Entry],
    ) -> Option<u64> {
        if !self.matches(prev_index, prev_term) {
            return None;
        }
        let last_new = prev_index + entries.len() as u64;
        let conflict = self.find_conflict(entries);
        if conflict != 0 {
            assert!(
                conflict > self.committed,
                "conflict at {conflict} below committed {}",
                self.committed
            );
            let off = (conflict - entries[0].index) as usize;
            self.truncate_and_append(&entries[off..]);
        }
        self.commit_to(commit.min(last_new));
        Some(last_new)
    }

    /// First index whose term differs from ours (0 if none / all present).
    fn find_conflict(&self, entries: &[Entry]) -> u64 {
        for e in entries {
            if !self.matches(e.index, e.term) {
                return e.index;
            }
        }
        0
    }

    /// For a rejected append at `(prev_index, prev_term)`: the follower's
    /// hint of where the logs might agree, as `(index, term)`. Walks back
    /// past every entry whose term is greater than the leader's `prev_term`,
    /// so each round trip skips at least one whole term.
    pub fn reject_hint(&self, prev_index: u64, prev_term: u64) -> (u64, u64) {
        let hint = prev_index.min(self.last_index());
        let hint = self.find_conflict_by_term(hint, prev_term);
        (hint, self.term(hint).unwrap_or(0))
    }

    /// Largest index <= `index` whose term is <= `term` (0 if none).
    pub fn find_conflict_by_term(&self, mut index: u64, term: u64) -> u64 {
        while index > 0 {
            match self.term(index) {
                Some(t) if t > term => index -= 1,
                _ => break,
            }
        }
        index
    }

    pub fn commit_to(&mut self, to: u64) {
        if to > self.committed {
            assert!(
                self.last_index() >= to,
                "commit {to} beyond last index {}",
                self.last_index()
            );
            self.committed = to;
        }
    }

    pub fn applied_to(&mut self, to: u64) {
        if to == 0 {
            return;
        }
        assert!(
            to <= self.committed && to >= self.applied,
            "applied {to} vs committed {} applied {}",
            self.committed,
            self.applied
        );
        self.applied = to;
    }

    pub fn next_committed_entries(&self) -> Vec<Entry> {
        let lo = (self.applied + 1).max(self.first_index());
        if self.committed + 1 > lo {
            self.entries(lo, self.committed + 1).unwrap_or_default()
        } else {
            Vec::new()
        }
    }

    /// Follower received a snapshot newer than anything it has.
    pub fn restore(&mut self, snap: Snapshot) {
        self.committed = snap.meta.index;
        self.unstable.clear();
        self.unstable_offset = snap.meta.index + 1;
        self.pending_snapshot = Some(snap);
    }

    /// The owner has persisted everything up to `last_index()` and applied
    /// the pending snapshot (if any).
    pub fn stable_to(&mut self, index: u64) {
        if index >= self.unstable_offset && !self.unstable.is_empty() {
            let n = (index + 1 - self.unstable_offset) as usize;
            let n = n.min(self.unstable.len());
            self.unstable.drain(..n);
            self.unstable_offset += n as u64;
        }
    }

    pub fn snapshot_stable(&mut self) {
        if let Some(s) = self.pending_snapshot.take() {
            self.applied = self.applied.max(s.meta.index);
        }
    }
}
