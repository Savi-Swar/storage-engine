//! Iterators over internal keys and the k-way merge that joins them.

use crate::error::Result;
use crate::key::internal_cmp;
use crate::memtable::MemIter;
use crate::sstable::{TableIter, TableKeyIter};
use std::cmp::Ordering;
use std::collections::BinaryHeap;

/// Forward iterator over `(internal_key, value)` in internal-key order.
pub trait InternalIterator: Send {
    fn seek_to_first(&mut self) -> Result<()>;
    /// Position at the first entry with internal key >= `target`.
    fn seek(&mut self, target: &[u8]) -> Result<()>;
    fn valid(&self) -> bool;
    fn key(&self) -> &[u8];
    fn value(&self) -> &[u8];
    fn next(&mut self) -> Result<()>;
}

impl InternalIterator for MemIter {
    fn seek_to_first(&mut self) -> Result<()> {
        MemIter::seek_to_first(self);
        Ok(())
    }
    fn seek(&mut self, target: &[u8]) -> Result<()> {
        MemIter::seek(self, target);
        Ok(())
    }
    fn valid(&self) -> bool {
        MemIter::valid(self)
    }
    fn key(&self) -> &[u8] {
        MemIter::key(self)
    }
    fn value(&self) -> &[u8] {
        MemIter::value(self)
    }
    fn next(&mut self) -> Result<()> {
        MemIter::next(self);
        Ok(())
    }
}

impl InternalIterator for TableIter {
    fn seek_to_first(&mut self) -> Result<()> {
        TableIter::seek_to_first(self)
    }
    fn seek(&mut self, target: &[u8]) -> Result<()> {
        TableIter::seek(self, target)
    }
    fn valid(&self) -> bool {
        TableIter::valid(self)
    }
    fn key(&self) -> &[u8] {
        TableIter::key(self)
    }
    fn value(&self) -> &[u8] {
        TableIter::value(self)
    }
    fn next(&mut self) -> Result<()> {
        TableIter::next(self)
    }
}

impl InternalIterator for TableKeyIter {
    fn seek_to_first(&mut self) -> Result<()> {
        TableKeyIter::seek_to_first(self)
    }
    fn seek(&mut self, target: &[u8]) -> Result<()> {
        TableKeyIter::seek(self, target)
    }
    fn valid(&self) -> bool {
        TableKeyIter::valid(self)
    }
    fn key(&self) -> &[u8] {
        TableKeyIter::key(self)
    }
    fn value(&self) -> &[u8] {
        TableKeyIter::value(self)
    }
    fn next(&mut self) -> Result<()> {
        TableKeyIter::next(self)
    }
}

/// What a [`LevelIter`] walks each of its files with: [`TableIter`], or
/// [`TableKeyIter`] for a scan that wants no values.
pub trait TableCursor: InternalIterator {
    fn open(table: &std::sync::Arc<crate::sstable::Table>) -> Self;
}

impl TableCursor for TableIter {
    fn open(table: &std::sync::Arc<crate::sstable::Table>) -> Self {
        table.iter()
    }
}

impl TableCursor for TableKeyIter {
    fn open(table: &std::sync::Arc<crate::sstable::Table>) -> Self {
        table.key_iter()
    }
}

struct HeapItem {
    key: Vec<u8>,
    idx: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for HeapItem {}
impl PartialOrd for HeapItem {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for HeapItem {
    /// Reversed so `BinaryHeap` (a max-heap) pops the smallest key; ties
    /// broken by child index so the newest source (lowest index) wins.
    fn cmp(&self, o: &Self) -> Ordering {
        internal_cmp(&o.key, &self.key).then_with(|| o.idx.cmp(&self.idx))
    }
}

/// K-way merge. Children are ordered newest-first; on equal internal keys
/// (which cannot happen for distinct sequence numbers, but is cheap to
/// define) the lower index wins.
pub struct MergeIterator {
    children: Vec<Box<dyn InternalIterator>>,
    heap: BinaryHeap<HeapItem>,
    current: Option<usize>,
}

impl MergeIterator {
    pub fn new(children: Vec<Box<dyn InternalIterator>>) -> MergeIterator {
        MergeIterator {
            heap: BinaryHeap::with_capacity(children.len()),
            children,
            current: None,
        }
    }

    fn rebuild_heap(&mut self) {
        self.heap.clear();
        for (i, c) in self.children.iter().enumerate() {
            if c.valid() {
                self.heap.push(HeapItem {
                    key: c.key().to_vec(),
                    idx: i,
                });
            }
        }
        self.current = self.heap.peek().map(|h| h.idx);
    }
}

impl InternalIterator for MergeIterator {
    fn seek_to_first(&mut self) -> Result<()> {
        for c in &mut self.children {
            c.seek_to_first()?;
        }
        self.rebuild_heap();
        Ok(())
    }

    fn seek(&mut self, target: &[u8]) -> Result<()> {
        for c in &mut self.children {
            c.seek(target)?;
        }
        self.rebuild_heap();
        Ok(())
    }

    fn valid(&self) -> bool {
        self.current.is_some()
    }

    fn key(&self) -> &[u8] {
        self.children[self.current.unwrap()].key()
    }

    fn value(&self) -> &[u8] {
        self.children[self.current.unwrap()].value()
    }

    fn next(&mut self) -> Result<()> {
        let top = self.heap.pop().expect("next on invalid iterator");
        let c = &mut self.children[top.idx];
        c.next()?;
        if c.valid() {
            self.heap.push(HeapItem {
                key: c.key().to_vec(),
                idx: top.idx,
            });
        }
        self.current = self.heap.peek().map(|h| h.idx);
        Ok(())
    }
}

/// Opens a live file's table (the database's table cache). It takes the
/// file's owner, not its number: holding the owner is what keeps the file
/// there to open, and what takes its handle out of the cache again.
pub trait TableSource: Send + Sync {
    fn open_table(
        &self,
        file: &crate::version::LiveFile,
    ) -> Result<std::sync::Arc<crate::sstable::Table>>;
}

/// Concatenating iterator over one non-overlapping level, opening files
/// lazily as the scan reaches them.
pub struct LevelIter<C: TableCursor = TableIter> {
    files: Vec<std::sync::Arc<crate::version::LiveFile>>,
    source: std::sync::Arc<dyn TableSource>,
    idx: usize,
    cur: Option<C>,
}

impl<C: TableCursor> LevelIter<C> {
    pub fn new(
        files: Vec<std::sync::Arc<crate::version::LiveFile>>,
        source: std::sync::Arc<dyn TableSource>,
    ) -> LevelIter<C> {
        LevelIter {
            files,
            source,
            idx: 0,
            cur: None,
        }
    }

    fn load(&mut self) -> Result<()> {
        self.cur = if self.idx < self.files.len() {
            Some(C::open(&self.source.open_table(&self.files[self.idx])?))
        } else {
            None
        };
        Ok(())
    }

    fn skip_empty(&mut self) -> Result<()> {
        while let Some(c) = &self.cur {
            if c.valid() {
                break;
            }
            self.idx += 1;
            self.load()?;
            if let Some(c) = &mut self.cur {
                c.seek_to_first()?;
            }
        }
        Ok(())
    }
}

impl<C: TableCursor> InternalIterator for LevelIter<C> {
    fn seek_to_first(&mut self) -> Result<()> {
        self.idx = 0;
        self.load()?;
        if let Some(c) = &mut self.cur {
            c.seek_to_first()?;
        }
        self.skip_empty()
    }

    fn seek(&mut self, target: &[u8]) -> Result<()> {
        self.idx = self
            .files
            .partition_point(|f| internal_cmp(&f.meta.largest, target) == Ordering::Less);
        self.load()?;
        if let Some(c) = &mut self.cur {
            c.seek(target)?;
        }
        self.skip_empty()
    }

    fn valid(&self) -> bool {
        matches!(&self.cur, Some(c) if c.valid())
    }

    fn key(&self) -> &[u8] {
        self.cur.as_ref().unwrap().key()
    }

    fn value(&self) -> &[u8] {
        self.cur.as_ref().unwrap().value()
    }

    fn next(&mut self) -> Result<()> {
        if let Some(c) = &mut self.cur {
            c.next()?;
        }
        self.skip_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{make_internal_key, Kind};

    /// In-memory sorted iterator for testing the merge.
    struct VecIter {
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        pos: usize,
    }
    impl InternalIterator for VecIter {
        fn seek_to_first(&mut self) -> Result<()> {
            self.pos = 0;
            Ok(())
        }
        fn seek(&mut self, target: &[u8]) -> Result<()> {
            self.pos = self
                .entries
                .partition_point(|(k, _)| internal_cmp(k, target) == Ordering::Less);
            Ok(())
        }
        fn valid(&self) -> bool {
            self.pos < self.entries.len()
        }
        fn key(&self) -> &[u8] {
            &self.entries[self.pos].0
        }
        fn value(&self) -> &[u8] {
            &self.entries[self.pos].1
        }
        fn next(&mut self) -> Result<()> {
            self.pos += 1;
            Ok(())
        }
    }

    #[test]
    fn merges_in_order_with_versions_interleaved() {
        let mk = |k: &str, seq: u64| make_internal_key(k.as_bytes(), seq, Kind::Put);
        let a = VecIter {
            entries: vec![(mk("a", 5), b"a5".to_vec()), (mk("c", 6), b"c6".to_vec())],
            pos: 0,
        };
        let b = VecIter {
            entries: vec![
                (mk("a", 2), b"a2".to_vec()),
                (mk("b", 3), b"b3".to_vec()),
                (mk("c", 1), b"c1".to_vec()),
            ],
            pos: 0,
        };
        let mut m = MergeIterator::new(vec![Box::new(a), Box::new(b)]);
        m.seek_to_first().unwrap();
        let mut got = Vec::new();
        while m.valid() {
            got.push(String::from_utf8(m.value().to_vec()).unwrap());
            m.next().unwrap();
        }
        assert_eq!(got, ["a5", "a2", "b3", "c6", "c1"]);
        m.seek(&crate::key::seek_key(b"b")).unwrap();
        assert_eq!(m.value(), b"b3");
        m.seek(&crate::key::seek_key(b"z")).unwrap();
        assert!(!m.valid());
        let empty = MergeIterator::new(vec![]);
        assert!(!empty.valid());
    }
}
