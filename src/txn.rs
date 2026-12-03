//! Optimistic transactions with snapshot isolation. See `docs/mvcc.md`.
//!
//! A transaction reads from the snapshot taken at `begin`, buffers its
//! writes, and at commit validates under the engine's transaction lock:
//! every key it wrote (and, in serializable mode, every key it read) must
//! have no committed version newer than the snapshot. Validation and the
//! atomic write of the buffer happen under the same lock, so two committers
//! never both pass; the loser gets [`Error::Conflict`] and retries.
//!
//! Serializable mode is read-set validation (first-committer-wins on reads
//! as well as writes). It rejects write skew at the cost of aborting some
//! schedules snapshot isolation would allow; phantom protection for scans
//! is by range (the scanned `[start, end)` is re-checked for any newer
//! version), which is exact but costs a scan at commit.

use crate::db::{Db, DbIterator, Snapshot, WriteOp};
use crate::error::{Error, Result};
use std::collections::BTreeMap;
use std::ops::Bound;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxnOptions {
    /// Also validate the read set (point reads and scanned ranges).
    pub serializable: bool,
}

pub struct Txn<'db> {
    db: &'db Db,
    snap: Snapshot,
    opts: TxnOptions,
    /// Buffered writes: `None` is a delete.
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    reads: Vec<Vec<u8>>,
    /// Scanned ranges `[start, end)` (`None` end = unbounded).
    ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
}

impl<'db> Txn<'db> {
    pub(crate) fn new(db: &'db Db, opts: TxnOptions) -> Txn<'db> {
        Txn {
            db,
            snap: db.snapshot(),
            opts,
            writes: BTreeMap::new(),
            reads: Vec::new(),
            ranges: Vec::new(),
        }
    }

    /// The snapshot this transaction reads from.
    pub fn snapshot(&self) -> &Snapshot {
        &self.snap
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(v) = self.writes.get(key) {
            return Ok(v.clone());
        }
        if self.opts.serializable {
            self.reads.push(key.to_vec());
        }
        self.db.get_at(&self.snap, key)
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) {
        self.writes.insert(key.to_vec(), Some(value.to_vec()));
    }

    pub fn delete(&mut self, key: &[u8]) {
        self.writes.insert(key.to_vec(), None);
    }

    /// Ordered scan over `[start, end)` as this transaction sees it: the
    /// snapshot merged with its own buffered writes.
    pub fn scan(&mut self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<TxnIter> {
        if self.opts.serializable {
            self.ranges.push((
                start.map(|s| s.to_vec()).unwrap_or_default(),
                end.map(|e| e.to_vec()),
            ));
        }
        let base = self.db.scan_at(&self.snap, start, end)?;
        let lo = match start {
            Some(s) => Bound::Included(s.to_vec()),
            None => Bound::Unbounded,
        };
        let hi = match end {
            Some(e) => Bound::Excluded(e.to_vec()),
            None => Bound::Unbounded,
        };
        let own: Vec<(Vec<u8>, Option<Vec<u8>>)> = self
            .writes
            .range((lo, hi))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        Ok(TxnIter {
            base,
            base_next: None,
            base_done: false,
            own: own.into_iter(),
            own_next: None,
        })
    }

    /// Validate and apply. On [`Error::Conflict`] nothing was written.
    pub fn commit(self) -> Result<()> {
        if self.writes.is_empty() && !self.opts.serializable {
            return Ok(());
        }
        let snap_seq = self.snap.seq;
        let _guard = self.db.inner_txn_lock();
        for key in self.writes.keys() {
            if self.db.latest_seq(key)?.is_some_and(|s| s > snap_seq) {
                return Err(Error::Conflict);
            }
        }
        if self.opts.serializable {
            for key in &self.reads {
                if self.writes.contains_key(key) {
                    continue;
                }
                if self.db.latest_seq(key)?.is_some_and(|s| s > snap_seq) {
                    return Err(Error::Conflict);
                }
            }
            for (start, end) in &self.ranges {
                // Any version newer than the snapshot inside the range is a
                // phantom. Scanning at MAX_SEQ with the newest-version
                // iterator and comparing sequences needs the internal
                // iterator; keep it simple: compare the live scan with the
                // snapshot scan over the range.
                if self.range_changed(start, end.as_deref(), snap_seq)? {
                    return Err(Error::Conflict);
                }
            }
        }
        if self.writes.is_empty() {
            return Ok(());
        }
        let ops = self
            .writes
            .into_iter()
            .map(|(k, v)| match v {
                Some(v) => WriteOp::Put(k, v),
                None => WriteOp::Delete(k),
            })
            .collect();
        self.db.write_batch(ops)
    }

    pub fn rollback(self) {}

    /// Snapshot of the buffered writes, for statement-level atomicity on
    /// top of a transaction (restore on a failed statement).
    pub(crate) fn save_writes(&self) -> BTreeMap<Vec<u8>, Option<Vec<u8>>> {
        self.writes.clone()
    }

    pub(crate) fn restore_writes(&mut self, w: BTreeMap<Vec<u8>, Option<Vec<u8>>>) {
        self.writes = w;
    }

    fn range_changed(&self, start: &[u8], end: Option<&[u8]>, snap_seq: u64) -> Result<bool> {
        let s = if start.is_empty() { None } else { Some(start) };
        let mut now = self.db.scan(s, end)?;
        let mut then = self.db.scan_at(&self.snap, s, end)?;
        loop {
            match (now.next(), then.next()) {
                (None, None) => return Ok(false),
                (Some(a), Some(b)) => {
                    let (ka, va) = a?;
                    let (kb, vb) = b?;
                    if ka != kb || va != vb {
                        // Same key with the same bytes written again is
                        // still a newer version; check the sequence.
                        return Ok(true);
                    }
                    if self.db.latest_seq(&ka)?.is_some_and(|q| q > snap_seq) {
                        return Ok(true);
                    }
                }
                _ => return Ok(true),
            }
        }
    }
}

/// Merge of a snapshot scan with the transaction's own writes.
pub struct TxnIter {
    base: DbIterator,
    base_next: Option<(Vec<u8>, Vec<u8>)>,
    base_done: bool,
    own: std::vec::IntoIter<(Vec<u8>, Option<Vec<u8>>)>,
    own_next: Option<(Vec<u8>, Option<Vec<u8>>)>,
}

impl TxnIter {
    fn fill(&mut self) -> Result<()> {
        if self.base_next.is_none() && !self.base_done {
            match self.base.next() {
                Some(r) => self.base_next = Some(r?),
                None => self.base_done = true,
            }
        }
        if self.own_next.is_none() {
            self.own_next = self.own.next();
        }
        Ok(())
    }
}

impl Iterator for TxnIter {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Err(e) = self.fill() {
                return Some(Err(e));
            }
            match (&self.base_next, &self.own_next) {
                (None, None) => return None,
                (Some(_), None) => return self.base_next.take().map(Ok),
                (None, Some(_)) => {
                    let (k, v) = self.own_next.take().unwrap();
                    if let Some(v) = v {
                        return Some(Ok((k, v)));
                    }
                }
                (Some((bk, _)), Some((ok, _))) => {
                    if bk < ok {
                        return self.base_next.take().map(Ok);
                    }
                    if bk == ok {
                        self.base_next = None; // our write shadows it
                    }
                    let (k, v) = self.own_next.take().unwrap();
                    if let Some(v) = v {
                        return Some(Ok((k, v)));
                    }
                }
            }
        }
    }
}
