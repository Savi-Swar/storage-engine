//! Skiplist memtable: single writer (serialized by the database write lock),
//! lock-free concurrent readers.
//!
//! Forward pointers are `AtomicPtr`s stored with `Release` and loaded with
//! `Acquire`, so a reader that observes a node pointer also observes the
//! node's fully written key and value (the LevelDB discipline). Nodes are
//! never removed or modified after insertion; the whole list is freed when
//! the memtable is dropped, which can only happen once every reader has
//! dropped its `Arc<MemTable>`.

use crate::key::{internal_cmp, user_key, Kind};
use parking_lot::Mutex;
use std::cmp::Ordering;
use std::ptr;
use std::sync::atomic::{AtomicPtr, AtomicU64, AtomicUsize, Ordering as AO};
use std::sync::Arc;

const MAX_HEIGHT: usize = 12;
const BRANCHING: u32 = 4;

struct Node {
    key: Box<[u8]>, // internal key
    value: Box<[u8]>,
    next: [AtomicPtr<Node>; MAX_HEIGHT],
}

impl Node {
    fn new(key: &[u8], value: &[u8]) -> *mut Node {
        Box::into_raw(Box::new(Node {
            key: key.into(),
            value: value.into(),
            next: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
        }))
    }
}

struct WriterState {
    rng: u64,
}

pub struct MemTable {
    head: *mut Node,
    max_height: AtomicUsize,
    writer: Mutex<WriterState>,
    approx_bytes: AtomicUsize,
    entries: AtomicUsize,
    /// Sequence number of the newest entry (0 if empty); used on recovery.
    max_seq: AtomicU64,
    /// WAL file number that backs this memtable.
    pub log_number: u64,
}

unsafe impl Send for MemTable {}
unsafe impl Sync for MemTable {}

impl Drop for MemTable {
    fn drop(&mut self) {
        let mut p = self.head;
        while !p.is_null() {
            let next = unsafe { (*p).next[0].load(AO::Relaxed) };
            unsafe { drop(Box::from_raw(p)) };
            p = next;
        }
    }
}

impl MemTable {
    pub fn new(log_number: u64) -> MemTable {
        MemTable {
            head: Node::new(&[], &[]),
            max_height: AtomicUsize::new(1),
            writer: Mutex::new(WriterState {
                rng: 0x9e37_79b9_7f4a_7c15 ^ log_number,
            }),
            approx_bytes: AtomicUsize::new(0),
            entries: AtomicUsize::new(0),
            max_seq: AtomicU64::new(0),
            log_number,
        }
    }

    pub fn approximate_bytes(&self) -> usize {
        self.approx_bytes.load(AO::Relaxed)
    }

    pub fn len(&self) -> usize {
        self.entries.load(AO::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn max_seq(&self) -> u64 {
        self.max_seq.load(AO::Relaxed)
    }

    fn random_height(state: &mut WriterState) -> usize {
        // xorshift64*
        let mut h = 1;
        while h < MAX_HEIGHT {
            state.rng ^= state.rng >> 12;
            state.rng ^= state.rng << 25;
            state.rng ^= state.rng >> 27;
            let r = state.rng.wrapping_mul(0x2545_f491_4f6c_dd1d);
            if !((r >> 33) as u32).is_multiple_of(BRANCHING) {
                break;
            }
            h += 1;
        }
        h
    }

    /// First node with key >= `key`, filling `prev` with the predecessors at
    /// each level (used by insert). Returns null if none.
    fn find_greater_or_equal(&self, key: &[u8], mut prev: Option<&mut [*mut Node]>) -> *mut Node {
        let mut x = self.head;
        let mut level = self.max_height.load(AO::Acquire) - 1;
        loop {
            let next = unsafe { (*x).next[level].load(AO::Acquire) };
            let after =
                !next.is_null() && internal_cmp(unsafe { &(*next).key }, key) == Ordering::Less;
            if after {
                x = next;
            } else {
                if let Some(p) = prev.as_deref_mut() {
                    p[level] = x;
                }
                if level == 0 {
                    return next;
                }
                level -= 1;
            }
        }
    }

    /// Insert an internal key. The caller guarantees a single concurrent
    /// writer (the database write lock); readers may run concurrently.
    pub fn insert(&self, internal_key: &[u8], value: &[u8], seq: u64) {
        let mut state = self.writer.lock();
        let mut prev: [*mut Node; MAX_HEIGHT] = [ptr::null_mut(); MAX_HEIGHT];
        let x = self.find_greater_or_equal(internal_key, Some(&mut prev[..]));
        debug_assert!(
            x.is_null() || internal_cmp(unsafe { &(*x).key }, internal_key) != Ordering::Equal
        );
        let height = Self::random_height(&mut state);
        let cur = self.max_height.load(AO::Relaxed);
        if height > cur {
            for p in prev.iter_mut().take(height).skip(cur) {
                *p = self.head;
            }
            // Readers that see the new height before the new node's pointers
            // simply find null at the new levels and drop down: harmless.
            self.max_height.store(height, AO::Release);
        }
        let node = Node::new(internal_key, value);
        for (i, p) in prev.iter().enumerate().take(height) {
            unsafe {
                let succ = (**p).next[i].load(AO::Relaxed);
                (*node).next[i].store(succ, AO::Relaxed);
                (**p).next[i].store(node, AO::Release);
            }
        }
        self.approx_bytes.fetch_add(
            internal_key.len() + value.len() + std::mem::size_of::<Node>(),
            AO::Relaxed,
        );
        self.entries.fetch_add(1, AO::Relaxed);
        self.max_seq.fetch_max(seq, AO::Relaxed);
    }

    /// Point lookup of the newest version of `ukey` with seq <= `snapshot`.
    /// `Some(Some(v))` is a live value, `Some(None)` a tombstone, `None` means
    /// this memtable knows nothing about the key.
    pub fn get(&self, ukey: &[u8], snapshot: u64) -> Option<Option<Vec<u8>>> {
        self.get_with_seq(ukey, snapshot).map(|(_, v)| v)
    }

    /// Newest version of `ukey` at or below `snapshot`, with its sequence.
    pub fn get_with_seq(&self, ukey: &[u8], snapshot: u64) -> Option<(u64, Option<Vec<u8>>)> {
        let target = crate::key::make_internal_key(ukey, snapshot, Kind::Put);
        let mut n = self.find_greater_or_equal(&target, None);
        while !n.is_null() {
            let node = unsafe { &*n };
            if user_key(&node.key) != ukey {
                return None;
            }
            // Versions newer than the snapshot sort before `target`, so the
            // first node at or after it is the one we want.
            return match crate::key::decode_trailer(&node.key) {
                Some((seq, Kind::Put)) => Some((seq, Some(node.value.to_vec()))),
                Some((seq, Kind::Delete)) => Some((seq, None)),
                None => {
                    n = node.next[0].load(AO::Acquire);
                    continue;
                }
            };
        }
        None
    }

    pub fn iter(self: &Arc<Self>) -> MemIter {
        MemIter {
            table: self.clone(),
            node: ptr::null_mut(),
        }
    }
}

/// Forward iterator over internal keys. Owns an `Arc` to the memtable so the
/// nodes it points at stay alive.
pub struct MemIter {
    table: Arc<MemTable>,
    node: *mut Node,
}

unsafe impl Send for MemIter {}

#[allow(clippy::should_implement_trait)]
impl MemIter {
    pub fn seek_to_first(&mut self) {
        self.node = unsafe { (*self.table.head).next[0].load(AO::Acquire) };
    }

    pub fn seek(&mut self, internal_key: &[u8]) {
        self.node = self.table.find_greater_or_equal(internal_key, None);
    }

    pub fn valid(&self) -> bool {
        !self.node.is_null()
    }

    pub fn key(&self) -> &[u8] {
        debug_assert!(self.valid());
        unsafe { &(*self.node).key }
    }

    pub fn value(&self) -> &[u8] {
        debug_assert!(self.valid());
        unsafe { &(*self.node).value }
    }

    pub fn next(&mut self) {
        debug_assert!(self.valid());
        self.node = unsafe { (*self.node).next[0].load(AO::Acquire) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::make_internal_key;

    #[test]
    fn insert_get_and_versions() {
        let m = MemTable::new(1);
        assert!(m.is_empty());
        m.insert(&make_internal_key(b"k", 1, Kind::Put), b"v1", 1);
        m.insert(&make_internal_key(b"k", 3, Kind::Put), b"v3", 3);
        m.insert(&make_internal_key(b"k", 2, Kind::Delete), b"", 2);
        assert_eq!(m.get(b"k", u64::MAX >> 8), Some(Some(b"v3".to_vec())));
        assert_eq!(m.get(b"k", 2), Some(None));
        assert_eq!(m.get(b"k", 1), Some(Some(b"v1".to_vec())));
        assert_eq!(m.get(b"j", 100), None);
        assert_eq!(m.len(), 3);
        assert_eq!(m.max_seq(), 3);
    }

    #[test]
    fn iterates_in_internal_order() {
        let m = Arc::new(MemTable::new(1));
        let mut keys: Vec<Vec<u8>> = Vec::new();
        for i in (0..2000u32).rev() {
            let k = make_internal_key(
                format!("{:05}", i * 7 % 2000).as_bytes(),
                i as u64,
                Kind::Put,
            );
            m.insert(&k, b"x", i as u64);
            keys.push(k);
        }
        keys.sort_by(|a, b| internal_cmp(a, b));
        let mut it = m.iter();
        it.seek_to_first();
        for k in &keys {
            assert!(it.valid());
            assert_eq!(it.key(), k.as_slice());
            it.next();
        }
        assert!(!it.valid());
        it.seek(&crate::key::seek_key(b"01000"));
        assert_eq!(user_key(it.key()), b"01000");
    }

    #[test]
    fn concurrent_readers_see_prefix() {
        let m = Arc::new(MemTable::new(1));
        let n = 20_000u32;
        let writer = {
            let m = m.clone();
            std::thread::spawn(move || {
                for i in 0..n {
                    m.insert(
                        &make_internal_key(&i.to_be_bytes(), i as u64 + 1, Kind::Put),
                        &i.to_le_bytes(),
                        i as u64 + 1,
                    );
                }
            })
        };
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let m = m.clone();
                std::thread::spawn(move || {
                    for _ in 0..200 {
                        let mut it = m.iter();
                        it.seek_to_first();
                        let mut expect = 0u32;
                        while it.valid() {
                            let k = u32::from_be_bytes(user_key(it.key()).try_into().unwrap());
                            assert_eq!(k, expect);
                            assert_eq!(it.value(), k.to_le_bytes());
                            expect += 1;
                            it.next();
                        }
                    }
                })
            })
            .collect();
        writer.join().unwrap();
        for r in readers {
            r.join().unwrap();
        }
        assert_eq!(m.len(), n as usize);
    }
}
