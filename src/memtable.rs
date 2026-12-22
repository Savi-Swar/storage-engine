//! Skiplist memtable: lock-free concurrent writers and readers.
//!
//! Forward pointers are `AtomicPtr`s published with a `Release`
//! compare-and-swap and loaded with `Acquire`, so a reader (or writer) that
//! observes a node pointer also observes the node's fully written key and
//! value. A writer links its node bottom level first, one CAS per level;
//! a failed CAS means another node landed in the same gap, and the writer
//! finds the gap again at that level and retries (as RocksDB's
//! `InlineSkipList::InsertConcurrently`). Nodes are
//! never removed or modified after insertion; the whole list is freed when
//! the memtable is dropped, which can only happen once every reader has
//! dropped its `Arc<MemTable>`.

use crate::key::{internal_cmp, user_key, Kind};
use std::alloc::{alloc, dealloc, handle_alloc_error, Layout};
use std::cmp::Ordering;
use std::ptr;
use std::slice;
// The loom model (`cargo test` with RUSTFLAGS="--cfg lsm_loom") swaps in
// loom's atomics so that it can explore the interleavings of concurrent
// inserts; everything else is the same code.
#[cfg(lsm_loom)]
use loom::sync::atomic::{AtomicPtr, AtomicU64, AtomicUsize, Ordering as AO};
#[cfg(not(lsm_loom))]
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
            let next = n
                .cast::<u8>()
                .add(Self::next_offset((*n).key_len as usize))
                .cast::<AtomicPtr<Node>>();
            for i in 0..MAX_HEIGHT {
                // A no-op for std's atomics; loom's are objects it tracks.
                ptr::drop_in_place(next.add(i));
            }
            let layout = Self::layout((*n).key_len as usize, (*n).value_len as usize);
            dealloc(n.cast::<u8>(), layout);
        }
    }
}

pub struct MemTable {
    head: *mut Node,
    max_height: AtomicUsize,
    /// Mixed into each node's sequence number to pick its height.
    salt: u64,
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
            salt: 0x9e37_79b9_7f4a_7c15 ^ log_number,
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

    /// A node's height: 1, then one more level with probability
    /// 1 / BRANCHING each, up to MAX_HEIGHT. Drawn from a hash of the
    /// node's sequence number (unique within a memtable) so that
    /// concurrent writers share no generator state.
    fn height_for(&self, seq: u64) -> usize {
        // splitmix64
        let mut z = seq
            .wrapping_add(self.salt)
            .wrapping_mul(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let mut h = 1;
        while h < MAX_HEIGHT && (z & u64::from(BRANCHING - 1)) == 0 {
            z >>= 2;
            h += 1;
        }
        h
    }

    /// First node with key >= `key`, filling `prev` with the predecessors at
    /// each level. Returns null if none.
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

    /// At `level`, starting from `before` (whose key is < `key`), the last
    /// node with key < `key` and the node after it (null at the end).
    fn splice_at(&self, key: &[u8], mut before: *mut Node, level: usize) -> (*mut Node, *mut Node) {
        loop {
            let next = unsafe { Node::next(before, level).load(AO::Acquire) };
            if !next.is_null() && internal_cmp(unsafe { Node::key(next) }, key) == Ordering::Less {
                before = next;
            } else {
                return (before, next);
            }
        }
    }

    /// Insert an internal key. Safe to call from many threads at once and
    /// alongside readers; each internal key must be inserted only once
    /// (sequence numbers are unique, so they are).
    pub fn insert(&self, internal_key: &[u8], value: &[u8], seq: u64) {
        let height = self.height_for(seq);
        let mut cur = self.max_height.load(AO::Relaxed);
        while height > cur {
            // Readers that see the new height before the node's pointers
            // find null (or an older node) at the new levels: harmless.
            match self
                .max_height
                .compare_exchange(cur, height, AO::AcqRel, AO::Relaxed)
            {
                Ok(_) => break,
                Err(now) => cur = now,
            }
        }
        let mut prev: [*mut Node; MAX_HEIGHT] = [self.head; MAX_HEIGHT];
        let x = self.find_greater_or_equal(internal_key, Some(&mut prev[..]));
        debug_assert!(
            x.is_null() || internal_cmp(unsafe { Node::key(x) }, internal_key) != Ordering::Equal
        );
        let node = Node::new(internal_key, value);
        for (level, before) in prev.iter_mut().enumerate().take(height) {
            let (mut p, mut succ) = self.splice_at(internal_key, *before, level);
            loop {
                // SAFETY: `node` is ours until the CAS below publishes it at
                // this level; `p` is a live node (nodes are never freed
                // while the memtable is alive).
                unsafe {
                    Node::next(node, level).store(succ, AO::Relaxed);
                    match Node::next(p, level).compare_exchange(
                        succ,
                        node,
                        AO::Release,
                        AO::Relaxed,
                    ) {
                        Ok(_) => break,
                        // Another node landed between `p` and `succ`; find
                        // this level's gap again from `p`, still before us.
                        Err(_) => (p, succ) = self.splice_at(internal_key, p, level),
                    }
                }
            }
            *before = p;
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

#[cfg(all(test, not(lsm_loom)))]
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

    /// Many writers insert at once (as groups do outside the writer lock)
    /// while readers scan: every scan is sorted with intact values, and in
    /// the end the list holds exactly the inserted records, in order.
    fn concurrent_inserts(stride_keys: bool) {
        let m = Arc::new(MemTable::new(7));
        let (writers, each, scans) = if cfg!(miri) {
            (3u32, 40u32, 3)
        } else {
            (8, 5_000, 50)
        };
        // Random-ish keys spread the writers over the list; strided keys
        // (writer w takes w, w + writers, ...) put them all at one tail, as
        // fillseq does, where their CASes collide.
        let key = move |w: u32, i: u32| -> u32 {
            if stride_keys {
                i * writers + w
            } else {
                (i * writers + w).wrapping_mul(2_654_435_761)
            }
        };
        let hs: Vec<_> = (0..writers)
            .map(|w| {
                let m = m.clone();
                std::thread::spawn(move || {
                    for i in 0..each {
                        let k = key(w, i);
                        let seq = u64::from(i * writers + w) + 1;
                        m.insert(
                            &make_internal_key(&k.to_be_bytes(), seq, Kind::Put),
                            &k.to_le_bytes(),
                            seq,
                        );
                    }
                })
            })
            .collect();
        let rs: Vec<_> = (0..2)
            .map(|_| {
                let m = m.clone();
                std::thread::spawn(move || {
                    for _ in 0..scans {
                        let mut it = m.iter();
                        it.seek_to_first();
                        let mut last: Option<Vec<u8>> = None;
                        while it.valid() {
                            let k = user_key(it.key()).to_vec();
                            assert_eq!(
                                it.value(),
                                u32::from_be_bytes(k.clone().try_into().unwrap()).to_le_bytes()
                            );
                            if let Some(l) = &last {
                                assert!(*l < k, "scan out of order");
                            }
                            last = Some(k);
                            it.next();
                        }
                    }
                })
            })
            .collect();
        for h in hs.into_iter().chain(rs) {
            h.join().unwrap();
        }
        let mut want: Vec<u32> = (0..writers)
            .flat_map(|w| (0..each).map(move |i| key(w, i)))
            .collect();
        want.sort_unstable();
        let mut it = m.iter();
        it.seek_to_first();
        for k in &want {
            assert!(it.valid());
            assert_eq!(user_key(it.key()), k.to_be_bytes());
            it.next();
        }
        assert!(!it.valid());
        assert_eq!(m.len(), want.len());
        assert_eq!(m.max_seq(), u64::from(writers * each));
        // Every inserted key is found by a point lookup too.
        for k in want.iter().step_by(7) {
            assert_eq!(
                m.get(&k.to_be_bytes(), u64::MAX >> 8),
                Some(Some(k.to_le_bytes().to_vec()))
            );
        }
    }

    #[test]
    fn pipelined_concurrent_inserts_at_spread_keys_match_a_sorted_model() {
        concurrent_inserts(false);
    }

    #[test]
    fn pipelined_concurrent_inserts_at_one_tail_match_a_sorted_model() {
        concurrent_inserts(true);
    }

    #[test]
    fn pipelined_heights_follow_the_branching_factor() {
        let m = MemTable::new(3);
        let n = if cfg!(miri) { 4_000 } else { 400_000 };
        let mut at_least = [0u64; MAX_HEIGHT + 1];
        for seq in 1..=n {
            let h = m.height_for(seq);
            assert!((1..=MAX_HEIGHT).contains(&h));
            for c in at_least.iter_mut().take(h + 1) {
                *c += 1;
            }
        }
        // P(height >= h) = 4^-(h-1), for h = 2, 3, 4: within 4 standard
        // deviations of the binomial count (Miri's 4,000 draws expect only
        // 62.5 at h = 4, too few for a fixed 10%).
        for (h, &count) in at_least.iter().enumerate().skip(2).take(3) {
            let p = 1.0 / 4f64.powi(h as i32 - 1);
            let want = n as f64 * p;
            let sd = (n as f64 * p * (1.0 - p)).sqrt();
            let got = count as f64;
            assert!(
                (got - want).abs() < 4.0 * sd,
                "height >= {h}: {got} of {n}, want {want} +- {}",
                4.0 * sd
            );
        }
    }
}

/// loom models (`RUSTFLAGS="--cfg lsm_loom" cargo test --release --lib loom_`):
/// every interleaving loom explores, within its preemption bound, of
/// concurrent inserts into this skiplist, and of groups that insert in
/// parallel and publish a visible sequence in order, as `Db::write_ops`
/// does. The publish model mirrors `DbInner::publish` and `wait_visible`
/// with loom's mutex and condition variable; it is a model of that
/// protocol, not the database code itself.
#[cfg(all(test, lsm_loom))]
mod loom_tests {
    use super::*;
    use crate::key::make_internal_key;
    use loom::sync::atomic::AtomicU64;
    use loom::sync::{Arc as LArc, Condvar, Mutex};
    use loom::thread;

    fn ikey(k: u8, seq: u64) -> Vec<u8> {
        make_internal_key(&[k], seq, Kind::Put)
    }

    /// The first sequence numbers at or after `from` whose node is at least
    /// two levels high in this memtable, so the model races on an upper
    /// level as well as the bottom one.
    fn tall_seqs(m: &MemTable, from: u64, n: usize) -> Vec<u64> {
        (from..).filter(|&s| m.height_for(s) >= 2).take(n).collect()
    }

    fn sorted_keys(m: &MemTable) -> Vec<u8> {
        let mut out = Vec::new();
        let mut x = unsafe { Node::next(m.head, 0).load(AO::Acquire) };
        while !x.is_null() {
            out.push(user_key(unsafe { Node::key(x) })[0]);
            x = unsafe { Node::next(x, 0).load(AO::Acquire) };
        }
        out
    }

    #[test]
    fn loom_two_inserters_and_a_reader() {
        loom::model(|| {
            let m = LArc::new(MemTable::new(1));
            let s = tall_seqs(&m, 1, 3);
            // A node already between the two new keys' gaps.
            m.insert(&ikey(20, s[0]), b"m", s[0]);
            let ws: Vec<_> = [(10u8, s[1]), (30u8, s[2])]
                .into_iter()
                .map(|(k, seq)| {
                    let m = m.clone();
                    thread::spawn(move || m.insert(&ikey(k, seq), &[k], seq))
                })
                .collect();
            let r = {
                let m = m.clone();
                thread::spawn(move || {
                    let ks = sorted_keys(&m);
                    assert!(ks.windows(2).all(|w| w[0] < w[1]), "{ks:?}");
                    assert!(ks.contains(&20));
                })
            };
            for h in ws {
                h.join().unwrap();
            }
            r.join().unwrap();
            assert_eq!(sorted_keys(&m), vec![10, 20, 30]);
            assert_eq!(m.get(&[30], u64::MAX >> 8), Some(Some(vec![30])));
        });
    }

    #[test]
    fn loom_two_inserters_into_the_same_gap() {
        loom::model(|| {
            let m = LArc::new(MemTable::new(2));
            let s = tall_seqs(&m, 1, 2);
            let ws: Vec<_> = [(1u8, s[0]), (2u8, s[1])]
                .into_iter()
                .map(|(k, seq)| {
                    let m = m.clone();
                    thread::spawn(move || m.insert(&ikey(k, seq), &[k], seq))
                })
                .collect();
            for h in ws {
                h.join().unwrap();
            }
            assert_eq!(sorted_keys(&m), vec![1, 2]);
            // Both are linked at every level they claim.
            for k in [1u8, 2] {
                assert_eq!(m.get(&[k], u64::MAX >> 8), Some(Some(vec![k])));
            }
        });
    }

    /// The publish protocol of `DbInner::publish` / `wait_visible`.
    struct Visible {
        seq: AtomicU64,
        mu: Mutex<()>,
        cv: Condvar,
    }

    impl Visible {
        fn wait(&self, seq: u64) {
            if self.seq.load(AO::Acquire) >= seq {
                return;
            }
            let mut g = self.mu.lock().unwrap();
            while self.seq.load(AO::Acquire) < seq {
                g = self.cv.wait(g).unwrap();
            }
        }

        fn publish(&self, base: u64, last: u64, in_order: bool) {
            if in_order {
                self.wait(base);
                self.seq.store(last, AO::Release);
            } else {
                self.seq.fetch_max(last, AO::Release);
            }
            let _g = self.mu.lock().unwrap();
            self.cv.notify_all();
        }
    }

    /// Two groups, logged in order (sequences 1 and 2), insert in parallel
    /// and publish; a reader that sees `visible` = v should find every
    /// sequence up to v in the memtable. Returns whether any explored
    /// interleaving broke that (recorded in a flag rather than a panic:
    /// loom aborts the process when a model thread panics). With
    /// `in_order` false, the `publish-out-of-order` negative control, some
    /// interleaving must.
    fn publish_model(in_order: bool) -> bool {
        let broke = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = broke.clone();
        loom::model(move || {
            let broke = flag.clone();
            let m = LArc::new(MemTable::new(3));
            let v = LArc::new(Visible {
                seq: AtomicU64::new(0),
                mu: Mutex::new(()),
                cv: Condvar::new(),
            });
            let groups: Vec<_> = [1u64, 2]
                .into_iter()
                .map(|seq| {
                    let (m, v) = (m.clone(), v.clone());
                    thread::spawn(move || {
                        m.insert(&ikey(seq as u8, seq), b"v", seq);
                        v.publish(seq - 1, seq, in_order);
                    })
                })
                .collect();
            let reader = {
                let (m, v) = (m.clone(), v.clone());
                thread::spawn(move || {
                    let seen = v.seq.load(AO::Acquire);
                    for s in 1..=seen {
                        if m.get(&[s as u8], seen) != Some(Some(b"v".to_vec())) {
                            broke.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                })
            };
            for g in groups {
                g.join().unwrap();
            }
            reader.join().unwrap();
            assert_eq!(v.seq.load(AO::SeqCst), 2);
        });
        broke.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[test]
    fn loom_groups_publish_in_order() {
        assert!(
            !publish_model(true),
            "a reader saw a visible sequence whose group was not in the memtable"
        );
    }

    #[test]
    fn loom_out_of_order_publish_is_caught() {
        assert!(
            publish_model(false),
            "no interleaving showed a later group visible before an earlier one"
        );
    }

    /// One group of two writers, as `DbInner::write_ops` runs it since each
    /// writer inserts its own records: each inserts its record, counts
    /// itself done (`DbInner::finish_insert`), and the one that finishes
    /// last publishes the group; both then wait until it is visible. A
    /// reader that sees the group visible must find both records, and so
    /// must each writer once its wait returns. With `last_publishes` false,
    /// the first writer to finish publishes instead, and some interleaving
    /// must show the group visible with a record missing.
    fn group_model(last_publishes: bool) -> bool {
        let broke = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = broke.clone();
        loom::model(move || {
            let m = LArc::new(MemTable::new(3));
            let v = LArc::new(Visible {
                seq: AtomicU64::new(0),
                mu: Mutex::new(()),
                cv: Condvar::new(),
            });
            let inserting = LArc::new(AtomicUsize::new(2));
            let check = |m: &MemTable, seen: u64, broke: &std::sync::atomic::AtomicBool| {
                for s in 1..=seen {
                    if m.get(&[s as u8], seen) != Some(Some(b"v".to_vec())) {
                        broke.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                }
            };
            let writers: Vec<_> = [1u64, 2]
                .into_iter()
                .map(|seq| {
                    let (m, v, inserting, broke) =
                        (m.clone(), v.clone(), inserting.clone(), flag.clone());
                    thread::spawn(move || {
                        m.insert(&ikey(seq as u8, seq), b"v", seq);
                        let left = inserting.fetch_sub(1, AO::AcqRel);
                        if (last_publishes && left == 1) || (!last_publishes && left == 2) {
                            v.publish(0, 2, true);
                        }
                        v.wait(2);
                        check(&m, v.seq.load(AO::Acquire), &broke);
                    })
                })
                .collect();
            let reader = {
                let (m, v, broke) = (m.clone(), v.clone(), flag.clone());
                thread::spawn(move || check(&m, v.seq.load(AO::Acquire), &broke))
            };
            for w in writers {
                w.join().unwrap();
            }
            reader.join().unwrap();
            assert_eq!(v.seq.load(AO::SeqCst), 2);
        });
        broke.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[test]
    fn loom_the_last_writer_of_a_group_publishes_it() {
        assert!(
            !group_model(true),
            "a group was visible before both of its writers had inserted"
        );
    }

    #[test]
    fn loom_a_group_published_by_its_first_finisher_is_caught() {
        assert!(
            group_model(false),
            "no interleaving showed the group visible with a record missing"
        );
    }
}
