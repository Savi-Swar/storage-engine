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
use std::alloc::{alloc, dealloc, handle_alloc_error, Layout};
use std::cmp::Ordering;
use std::ptr;
use std::slice;
use std::sync::atomic::{AtomicPtr, AtomicU64, AtomicUsize, Ordering as AO};
use std::sync::Arc;

const MAX_HEIGHT: usize = 12;
const BRANCHING: u32 = 4;

/// A node is one allocation, `NODE_ALIGN`-aligned:
///
/// | offset                  | field                                  |
/// |-------------------------|----------------------------------------|
/// | 0                       | key length, value length (u32 each)    |
/// | `HEADER`                | the internal key's bytes               |
/// | `next_offset(key len)`  | `MAX_HEIGHT` next pointers             |
/// | after them              | the value's bytes                      |
///
/// The key comes first so that a search step, which compares a node's key
/// and then reads one of its next pointers, stays in the node's first cache
/// line at the low levels (results/fillbench/2026-12-14-inline-key).
/// Only `Node::new` makes one and only `Node::free` frees it; the lengths,
/// the key and the value never change after `new`.
#[repr(C)]
struct Node {
    key_len: u32,
    value_len: u32,
}

const HEADER: usize = std::mem::size_of::<Node>();
const NODE_ALIGN: usize = 64;
const PTR: usize = std::mem::size_of::<AtomicPtr<Node>>();

/// What `approximate_bytes` charges a record beyond its key and value: the
/// size of the node before keys moved inline (two boxed slices and the next
/// pointers). Kept, so that a memtable still holds the same records and the
/// engine flushes at the same points.
const NODE_CHARGE: usize = 2 * std::mem::size_of::<Box<[u8]>>() + MAX_HEIGHT * PTR;

impl Node {
    fn next_offset(key_len: usize) -> usize {
        (HEADER + key_len).next_multiple_of(PTR)
    }

    fn layout(key_len: usize, value_len: usize) -> Layout {
        let size = Self::next_offset(key_len) + MAX_HEIGHT * PTR + value_len;
        Layout::from_size_align(size, NODE_ALIGN).expect("memtable node layout")
    }

    fn new(key: &[u8], value: &[u8]) -> *mut Node {
        let key_len = u32::try_from(key.len()).expect("memtable key over 4 GiB");
        let value_len = u32::try_from(value.len()).expect("memtable value over 4 GiB");
        let layout = Self::layout(key.len(), value.len());
        // SAFETY: the layout's size is at least HEADER + the pointers, so not
        // zero; every write below is inside it (offsets from `layout`), and
        // the pointers are aligned: the base is NODE_ALIGN-aligned and
        // next_offset is a multiple of PTR.
        unsafe {
            let p = alloc(layout);
            if p.is_null() {
                handle_alloc_error(layout);
            }
            ptr::write(p.cast::<Node>(), Node { key_len, value_len });
            ptr::copy_nonoverlapping(key.as_ptr(), p.add(HEADER), key.len());
            let next = p
                .add(Self::next_offset(key.len()))
                .cast::<AtomicPtr<Node>>();
            for i in 0..MAX_HEIGHT {
                ptr::write(next.add(i), AtomicPtr::new(ptr::null_mut()));
            }
            ptr::copy_nonoverlapping(
                value.as_ptr(),
                next.add(MAX_HEIGHT).cast::<u8>(),
                value.len(),
            );
            p.cast::<Node>()
        }
    }

    /// # Safety
    /// `n` came from `Node::new` and has not been freed, and the returned
    /// slice is not used after it is.
    unsafe fn key<'a>(n: *const Node) -> &'a [u8] {
        unsafe { slice::from_raw_parts(n.cast::<u8>().add(HEADER), (*n).key_len as usize) }
    }

    /// # Safety
    /// As for `key`, and `level < MAX_HEIGHT`.
    unsafe fn next<'a>(n: *const Node, level: usize) -> &'a AtomicPtr<Node> {
        debug_assert!(level < MAX_HEIGHT);
        unsafe {
            let base = n.cast::<u8>().add(Self::next_offset((*n).key_len as usize));
            &*base.cast::<AtomicPtr<Node>>().add(level)
        }
    }

    /// # Safety
    /// As for `key`.
    unsafe fn value<'a>(n: *const Node) -> &'a [u8] {
        unsafe {
            let off = Self::next_offset((*n).key_len as usize) + MAX_HEIGHT * PTR;
            slice::from_raw_parts(n.cast::<u8>().add(off), (*n).value_len as usize)
        }
    }

    /// # Safety
    /// `n` came from `Node::new`, is freed once, and nothing uses it after.
    unsafe fn free(n: *mut Node) {
        unsafe {
            let layout = Self::layout((*n).key_len as usize, (*n).value_len as usize);
            dealloc(n.cast::<u8>(), layout);
        }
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
            let next = unsafe { Node::next(p, 0).load(AO::Relaxed) };
            unsafe { Node::free(p) };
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
            let next = unsafe { Node::next(x, level).load(AO::Acquire) };
            let after =
                !next.is_null() && internal_cmp(unsafe { Node::key(next) }, key) == Ordering::Less;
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
            x.is_null() || internal_cmp(unsafe { Node::key(x) }, internal_key) != Ordering::Equal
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
                let succ = Node::next(*p, i).load(AO::Relaxed);
                Node::next(node, i).store(succ, AO::Relaxed);
                Node::next(*p, i).store(node, AO::Release);
            }
        }
        self.approx_bytes
            .fetch_add(internal_key.len() + value.len() + NODE_CHARGE, AO::Relaxed);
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
            let key = unsafe { Node::key(n) };
            if user_key(key) != ukey {
                return None;
            }
            // Versions newer than the snapshot sort before `target`, so the
            // first node at or after it is the one we want.
            return match crate::key::decode_trailer(key) {
                Some((seq, Kind::Put)) => Some((seq, Some(unsafe { Node::value(n) }.to_vec()))),
                Some((seq, Kind::Delete)) => Some((seq, None)),
                None => {
                    n = unsafe { Node::next(n, 0).load(AO::Acquire) };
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
        self.node = unsafe { Node::next(self.table.head, 0).load(AO::Acquire) };
    }

    pub fn seek(&mut self, internal_key: &[u8]) {
        self.node = self.table.find_greater_or_equal(internal_key, None);
    }

    pub fn valid(&self) -> bool {
        !self.node.is_null()
    }

    pub fn key(&self) -> &[u8] {
        debug_assert!(self.valid());
        unsafe { Node::key(self.node) }
    }

    pub fn value(&self) -> &[u8] {
        debug_assert!(self.valid());
        unsafe { Node::value(self.node) }
    }

    pub fn next(&mut self) {
        debug_assert!(self.valid());
        self.node = unsafe { Node::next(self.node, 0).load(AO::Acquire) };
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
        let n = if cfg!(miri) { 200u32 } else { 2000 };
        for i in (0..n).rev() {
            let k = make_internal_key(format!("{:05}", i * 7 % n).as_bytes(), i as u64, Kind::Put);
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
        let mid = format!("{:05}", n / 2);
        it.seek(&crate::key::seek_key(mid.as_bytes()));
        assert_eq!(user_key(it.key()), mid.as_bytes());
    }

    #[test]
    fn keys_and_values_of_every_length_come_back_whole() {
        let m = Arc::new(MemTable::new(1));
        let lens = [0usize, 1, 7, 8, 9, 15, 16, 17, 55, 56, 57, 63, 64, 65, 300];
        let mut want = Vec::new();
        for (i, &kl) in lens.iter().enumerate() {
            for (j, &vl) in lens.iter().enumerate() {
                let ukey: Vec<u8> = (0..kl).map(|b| (b * 31 + i) as u8).collect();
                let ukey = [ukey, vec![i as u8, j as u8]].concat();
                let value: Vec<u8> = (0..vl).map(|b| (b * 17 + j) as u8).collect();
                let seq = (i * lens.len() + j + 1) as u64;
                let ikey = make_internal_key(&ukey, seq, Kind::Put);
                m.insert(&ikey, &value, seq);
                want.push((ikey, value));
            }
        }
        for (ikey, value) in &want {
            assert_eq!(
                m.get(user_key(ikey), u64::MAX >> 8),
                Some(Some(value.clone()))
            );
            let mut it = m.iter();
            it.seek(ikey);
            assert_eq!((it.key(), it.value()), (ikey.as_slice(), value.as_slice()));
        }
        want.sort_by(|a, b| internal_cmp(&a.0, &b.0));
        let mut it = m.iter();
        it.seek_to_first();
        for (ikey, value) in &want {
            assert_eq!((it.key(), it.value()), (ikey.as_slice(), value.as_slice()));
            it.next();
        }
        assert!(!it.valid());
    }

    #[test]
    fn a_node_keeps_its_key_before_its_pointers_in_one_aligned_block() {
        // The fill's 28-byte internal key: key at 8..36, next pointers 0 to
        // 2 at 40..64, all in the node's first 64 bytes.
        assert_eq!(HEADER, 8);
        assert_eq!(Node::next_offset(28), 40);
        assert_eq!(Node::next_offset(0), 8);
        assert_eq!(Node::next_offset(1), 16);
        let l = Node::layout(28, 100);
        assert_eq!((l.size(), l.align()), (40 + 96 + 100, 64));
        let n = Node::new(&[7u8; 28], &[9u8; 100]);
        assert_eq!(n as usize % 64, 0);
        unsafe {
            assert_eq!(Node::key(n), &[7u8; 28]);
            assert_eq!(Node::value(n), &[9u8; 100]);
            assert_eq!(Node::next(n, 2) as *const _ as usize - n as usize, 56);
            assert!(Node::next(n, MAX_HEIGHT - 1).load(AO::Relaxed).is_null());
            Node::free(n);
        }
    }

    #[test]
    fn a_record_is_charged_what_it_was_before_keys_moved_inline() {
        // Two boxed slices and twelve pointers: the old node, 128 bytes on a
        // 64-bit target. The memtable rotates on this charge.
        assert_eq!(NODE_CHARGE, 128);
        let m = MemTable::new(1);
        m.insert(
            &make_internal_key(b"user0001", 1, Kind::Put),
            &[0u8; 100],
            1,
        );
        assert_eq!(m.approximate_bytes(), 16 + 100 + 128);
    }

    #[test]
    fn concurrent_readers_see_prefix() {
        let m = Arc::new(MemTable::new(1));
        // Miri runs this too (results/fillbench/2026-12-14-inline-key/job.sh).
        let (n, scans) = if cfg!(miri) {
            (300u32, 5)
        } else {
            (20_000u32, 200)
        };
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
                    for _ in 0..scans {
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
