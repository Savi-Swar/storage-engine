//! Skiplist memtable: single writer (serialized by the database write lock),
//! lock-free concurrent readers.
//!
//! Forward pointers are `AtomicPtr`s stored with `Release` and loaded with
//! `Acquire`, so a reader that observes a node pointer also observes the
//! node's fully written key and value (the LevelDB discipline). Nodes are
//! never removed or modified after insertion; the whole list is freed when
//! the memtable is dropped, which can only happen once every reader has
//! dropped its `Arc<MemTable>`.

use crate::key::{encode_trailer, internal_cmp, user_key, Kind, TRAILER_LEN};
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

    /// A node whose key is the internal key of `(ukey, seq, kind)`, written
    /// straight into the node: no key buffer on the way.
    fn new_internal(ukey: &[u8], seq: u64, kind: Kind, value: &[u8]) -> *mut Node {
        let klen = ukey.len() + TRAILER_LEN;
        let key_len = u32::try_from(klen).expect("memtable key over 4 GiB");
        let value_len = u32::try_from(value.len()).expect("memtable value over 4 GiB");
        let layout = Self::layout(klen, value.len());
        // SAFETY: as in `new`; the key's bytes are the user key and then the
        // trailer, `klen` in all, inside the layout.
        unsafe {
            let p = alloc(layout);
            if p.is_null() {
                handle_alloc_error(layout);
            }
            ptr::write(p.cast::<Node>(), Node { key_len, value_len });
            ptr::copy_nonoverlapping(ukey.as_ptr(), p.add(HEADER), ukey.len());
            let trailer = encode_trailer(seq, kind);
            ptr::copy_nonoverlapping(trailer.as_ptr(), p.add(HEADER + ukey.len()), TRAILER_LEN);
            let next = p.add(Self::next_offset(klen)).cast::<AtomicPtr<Node>>();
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

/// How many searches `insert_many` runs in step with one another.
const STEP: usize = 8;

/// Ask the CPU to start loading `n`'s first cache line (its lengths, its
/// key, and its low next pointers). A hint only: it reads nothing, and a
/// null or stale address is harmless.
#[inline(always)]
fn prefetch(n: *const Node) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: a prefetch never faults, whatever the address.
    unsafe {
        use std::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
        _mm_prefetch::<_MM_HINT_T0>(n.cast::<i8>());
    }
    #[cfg(target_arch = "aarch64")]
    // SAFETY: `prfm` never faults, whatever the address.
    unsafe {
        std::arch::asm!("prfm pldl1keep, [{p}]", p = in(reg) n, options(nostack, preserves_flags, readonly));
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = n;
}

/// Where a new version of one user key goes in one memtable: at every
/// level, a node that sorts before every version of the key.
///
/// A writer makes one with [`MemTable::hint`] before it queues for the
/// database write lock, on its own core, as a reader of the list. The
/// group leader hands it to [`MemTable::insert_many`], which then skips
/// that key's search and only steps forward past whatever was inserted
/// since. Nodes are never removed, so a hint only goes stale by being
/// further back than it could be, never by pointing at nothing.
pub struct Hint {
    /// `MemTable::id` of the table whose nodes `prev` points into.
    table: u64,
    prev: [*mut Node; MAX_HEIGHT],
}

// SAFETY: `prev` is only read by `insert_many` of the memtable that made
// the hint (matched by `table`, an id no other memtable ever has), whose
// nodes live until it is dropped.
unsafe impl Send for Hint {}
unsafe impl Sync for Hint {}

/// Source of `MemTable::id`.
static NEXT_TABLE_ID: AtomicU64 = AtomicU64::new(1);

/// One write for [`MemTable::insert_many`]: user key, sequence, kind,
/// value, and the writer's hint if it made one.
pub type Item<'a> = (&'a [u8], u64, Kind, &'a [u8], Option<&'a Hint>);

pub struct MemTable {
    /// Unique in this process, for `Hint`.
    id: u64,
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
            id: NEXT_TABLE_ID.fetch_add(1, AO::Relaxed),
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

    /// Where a new version of `ukey` goes, as of now: at each level the last
    /// node whose user key sorts before `ukey`. Any thread may call this
    /// beside the writer, as any reader may search.
    pub fn hint(&self, ukey: &[u8]) -> Hint {
        let mut prev = [self.head; MAX_HEIGHT];
        let mut x = self.head;
        let mut level = self.max_height.load(AO::Acquire) - 1;
        loop {
            let next = unsafe { Node::next(x, level).load(AO::Acquire) };
            if !next.is_null() && user_key(unsafe { Node::key(next) }) < ukey {
                x = next;
            } else {
                prev[level] = x;
                if level == 0 {
                    break;
                }
                level -= 1;
            }
        }
        Hint {
            table: self.id,
            prev,
        }
    }

    /// Insert every `(user key, seq, kind, value)` of `items`, in order. The
    /// same contract as `insert`: one writer, readers may run beside it, and
    /// no internal key is already present or repeated.
    ///
    /// The list ends up exactly as `insert` called on each item in turn
    /// would leave it, node heights included (the heights are drawn in item
    /// order). What differs is the search: up to `STEP` keys walk the list
    /// in step, each asking for its next node a round before it reads it,
    /// so the cache misses of one group of writes overlap instead of
    /// queueing behind one another (results/fillbench/2026-12-24-fill-500k-retry).
    /// An item that comes with a hint made by this table for its user key
    /// is not searched for at all; a hint from another table is ignored.
    pub fn insert_many<'a>(&self, items: impl IntoIterator<Item = Item<'a>>) {
        let mut state = self.writer.lock();
        let mut it = items.into_iter();
        loop {
            let mut nodes = [ptr::null_mut::<Node>(); STEP];
            let mut hints: [Option<&Hint>; STEP] = [None; STEP];
            let (mut n, mut bytes, mut max_seq) = (0, 0usize, 0u64);
            while n < STEP {
                let Some((ukey, seq, kind, value, hint)) = it.next() else {
                    break;
                };
                nodes[n] = Node::new_internal(ukey, seq, kind, value);
                hints[n] = hint.filter(|h| h.table == self.id);
                bytes += ukey.len() + TRAILER_LEN + value.len() + NODE_CHARGE;
                max_seq = max_seq.max(seq);
                n += 1;
            }
            if n == 0 {
                return;
            }
            self.link(&mut state, &nodes[..n], &hints[..n]);
            self.approx_bytes.fetch_add(bytes, AO::Relaxed);
            self.entries.fetch_add(n, AO::Relaxed);
            self.max_seq.fetch_max(max_seq, AO::Relaxed);
        }
    }

    /// Link `nodes` (at most `STEP`, none in the list yet) in order.
    /// `hints[j]`, if any, is a hint of this table for `nodes[j]`'s user key.
    fn link(&self, state: &mut WriterState, nodes: &[*mut Node], hints: &[Option<&Hint>]) {
        let n = nodes.len();
        debug_assert!((1..=STEP).contains(&n));
        debug_assert_eq!(hints.len(), n);
        // Phase 1: every key's predecessors in the list as it is now. A
        // level the search never visits (above the current height) keeps
        // the head.
        let top = self.max_height.load(AO::Relaxed) - 1;
        let mut prev = [[self.head; MAX_HEIGHT]; STEP];
        let mut x = [self.head; STEP];
        let mut level = [top; STEP];
        let mut next = [ptr::null_mut::<Node>(); STEP];
        let first = unsafe { Node::next(self.head, top).load(AO::Relaxed) };
        prefetch(first);
        next[..n].fill(first);
        let mut searching = n;
        let mut done = [false; STEP];
        for j in 0..n {
            // A hinted key starts phase 2 from its writer's own search.
            if let Some(h) = hints[j] {
                prev[j] = h.prev;
                done[j] = true;
                searching -= 1;
            }
        }
        while searching > 0 {
            for j in 0..n {
                if done[j] {
                    continue;
                }
                let key = unsafe { Node::key(nodes[j]) };
                let nx = next[j];
                if !nx.is_null() && internal_cmp(unsafe { Node::key(nx) }, key) == Ordering::Less {
                    x[j] = nx;
                } else {
                    prev[j][level[j]] = x[j];
                    if level[j] == 0 {
                        done[j] = true;
                        searching -= 1;
                        continue;
                    }
                    level[j] -= 1;
                }
                next[j] = unsafe { Node::next(x[j], level[j]).load(AO::Relaxed) };
                prefetch(next[j]);
            }
        }
        // Phase 2: link one node at a time. An earlier node of this batch
        // may have landed between a predecessor found above and this key,
        // so each level first steps forward past any such node.
        for (j, &node) in nodes.iter().enumerate() {
            let key = unsafe { Node::key(node) };
            let height = Self::random_height(state);
            if height > self.max_height.load(AO::Relaxed) {
                // As in `insert`: a reader that sees the new height first
                // finds null at the new levels and drops down.
                self.max_height.store(height, AO::Release);
            }
            for (i, &found) in prev[j].iter().enumerate().take(height) {
                let mut p = found;
                unsafe {
                    loop {
                        let succ = Node::next(p, i).load(AO::Relaxed);
                        if !succ.is_null() && internal_cmp(Node::key(succ), key) == Ordering::Less {
                            p = succ;
                            continue;
                        }
                        debug_assert!(
                            succ.is_null() || internal_cmp(Node::key(succ), key) != Ordering::Equal
                        );
                        Node::next(node, i).store(succ, AO::Relaxed);
                        Node::next(p, i).store(node, AO::Release);
                        break;
                    }
                }
            }
        }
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

    /// Every level of the list as (key, value) pairs, top level first.
    fn levels(m: &MemTable) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
        (0..MAX_HEIGHT)
            .rev()
            .map(|l| {
                let mut out = Vec::new();
                let mut n = unsafe { Node::next(m.head, l).load(AO::Relaxed) };
                while !n.is_null() {
                    unsafe {
                        out.push((Node::key(n).to_vec(), Node::value(n).to_vec()));
                        n = Node::next(n, l).load(AO::Relaxed);
                    }
                }
                out
            })
            .collect()
    }

    fn xorshift(s: &mut u64) -> u64 {
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        *s
    }

    /// `insert_many` leaves the list `insert` leaves, level by level, for
    /// batches of every size around `STEP`: random keys, runs of
    /// neighbouring keys (so that a batch's nodes land between one
    /// another's predecessors), and several versions of one key in a batch.
    #[test]
    fn insert_many_builds_the_list_insert_builds() {
        let total = if cfg!(miri) { 400 } else { 20_000 };
        for seed in [1u64, 2, 3] {
            let (one, many) = (MemTable::new(7), MemTable::new(7));
            let mut s = seed;
            let mut seq = 0u64;
            let mut made = 0;
            let mut sizes = Vec::new();
            while made < total {
                let size = match xorshift(&mut s) % 6 {
                    0 => 0,
                    1 => 1,
                    2 => STEP,
                    3 => STEP + 1,
                    4 => 3 * STEP + 2,
                    _ => 1 + (xorshift(&mut s) % (2 * STEP as u64)) as usize,
                };
                sizes.push(size);
                let shape = xorshift(&mut s) % 3;
                let start = xorshift(&mut s) % 50_000;
                let batch: Vec<(Vec<u8>, u64, Kind, Vec<u8>)> = (0..size as u64)
                    .map(|i| {
                        let k = match shape {
                            0 => xorshift(&mut s) % 50_000,
                            1 => start + i / 2,
                            _ => start.wrapping_sub(i) % 50_000,
                        };
                        seq += 1;
                        let kind = if seq.is_multiple_of(11) {
                            Kind::Delete
                        } else {
                            Kind::Put
                        };
                        let vlen = (xorshift(&mut s) % 40) as usize;
                        (
                            format!("key{k:08}").into_bytes(),
                            seq,
                            kind,
                            vec![seq as u8; vlen],
                        )
                    })
                    .collect();
                for (k, q, kind, v) in &batch {
                    one.insert(&make_internal_key(k, *q, *kind), v, *q);
                }
                many.insert_many(
                    batch
                        .iter()
                        .map(|(k, q, kind, v)| (k.as_slice(), *q, *kind, v.as_slice(), None)),
                );
                made += size;
            }
            assert!(sizes.contains(&0) && sizes.contains(&1) && sizes.contains(&(STEP + 1)));
            let (a, b) = (levels(&one), levels(&many));
            assert_eq!(a.len(), b.len());
            for (l, (x, y)) in a.iter().zip(&b).enumerate() {
                assert!(x == y, "seed {seed}: level {} differs", MAX_HEIGHT - 1 - l);
            }
            assert_eq!(a[MAX_HEIGHT - 1].len(), made, "level 0 holds every record");
            assert!(a[MAX_HEIGHT - 1]
                .windows(2)
                .all(|w| internal_cmp(&w[0].0, &w[1].0) == Ordering::Less));
            assert!(a.iter().filter(|l| !l.is_empty()).count() >= 4 || cfg!(miri));
            assert_eq!(one.len(), many.len());
            assert_eq!(one.approximate_bytes(), many.approximate_bytes());
            assert_eq!(one.max_seq(), many.max_seq());
            assert_eq!(
                one.max_height.load(AO::Relaxed),
                many.max_height.load(AO::Relaxed)
            );
        }
    }

    /// Readers scanning beside `insert_many` see keys in order with their
    /// own values, never a node whose key or links are half written.
    #[test]
    fn concurrent_readers_see_ordered_keys_beside_insert_many() {
        let m = Arc::new(MemTable::new(1));
        let (n, scans) = if cfg!(miri) {
            (300u32, 5)
        } else {
            (40_000u32, 200)
        };
        let writer = {
            let m = m.clone();
            std::thread::spawn(move || {
                let mut s = 9u64;
                let mut i = 0u32;
                while i < n {
                    let size = 1 + (xorshift(&mut s) % 13) as u32;
                    let keys: Vec<(u32, [u8; 4])> = (i..(i + size).min(n))
                        // Spread the keys so that batches interleave with
                        // what is already there.
                        .map(|j| (j.wrapping_mul(2_654_435_761), j.to_le_bytes()))
                        .collect();
                    let bytes: Vec<[u8; 4]> = keys.iter().map(|(k, _)| k.to_be_bytes()).collect();
                    m.insert_many(keys.iter().zip(&bytes).map(|((_, v), k)| {
                        (
                            &k[..],
                            1u64 + u32::from_le_bytes(*v) as u64,
                            Kind::Put,
                            &v[..],
                            None,
                        )
                    }));
                    i += size;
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
                        let mut last: Option<u32> = None;
                        while it.valid() {
                            let k = u32::from_be_bytes(user_key(it.key()).try_into().unwrap());
                            assert!(last.is_none_or(|l| l < k), "out of order");
                            let j = u32::from_le_bytes(it.value().try_into().unwrap());
                            assert_eq!(j.wrapping_mul(2_654_435_761), k, "a value of another key");
                            last = Some(k);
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
        for j in (0..n).step_by(97) {
            let k = j.wrapping_mul(2_654_435_761).to_be_bytes();
            assert_eq!(
                m.get(&k, u64::MAX >> 8),
                Some(Some(j.to_le_bytes().to_vec()))
            );
        }
    }
    /// One write of a test batch: user key, sequence, kind, value.
    type Write = (Vec<u8>, u64, Kind, Vec<u8>);

    /// Batches for the hint tests: random keys, runs of neighbours, and
    /// repeats of one key, with rising sequence numbers.
    fn hint_batches(seed: u64, total: usize) -> Vec<Vec<Write>> {
        let mut s = seed;
        let (mut seq, mut made, mut out) = (0u64, 0, Vec::new());
        while made < total {
            let size = 1 + (xorshift(&mut s) % (2 * STEP as u64 + 3)) as usize;
            let shape = xorshift(&mut s) % 4;
            let start = xorshift(&mut s) % 30_000;
            let batch: Vec<_> = (0..size as u64)
                .map(|i| {
                    let k = match shape {
                        0 => xorshift(&mut s) % 30_000,
                        1 => start + i / 2,
                        2 => start,
                        _ => start.wrapping_sub(i) % 30_000,
                    };
                    seq += 1;
                    let kind = if seq % 13 == 0 {
                        Kind::Delete
                    } else {
                        Kind::Put
                    };
                    (
                        format!("key{k:08}").into_bytes(),
                        seq,
                        kind,
                        vec![seq as u8; (seq % 9) as usize],
                    )
                })
                .collect();
            made += size;
            out.push(batch);
        }
        out
    }

    /// With hints, `insert_many` still leaves the list `insert` leaves,
    /// level by level. Each key gets no hint, a hint made just before its
    /// batch, a hint made one batch or six batches earlier (so other keys,
    /// its neighbours and older versions of itself among them, have gone in
    /// since), or a hint made by another table, which must be ignored.
    #[test]
    fn hinted_inserts_build_the_list_insert_builds() {
        let total = if cfg!(miri) { 300 } else { 20_000 };
        for seed in [4u64, 5, 6] {
            let batches = hint_batches(seed, total);
            let (one, hinted, other) = (MemTable::new(7), MemTable::new(7), MemTable::new(7));
            assert_ne!(hinted.id, other.id);
            let mut s = seed ^ 0xabcdef;
            // The way each key is hinted, drawn up front.
            let modes: Vec<Vec<u64>> = batches
                .iter()
                .map(|b| b.iter().map(|_| xorshift(&mut s) % 5).collect())
                .collect();
            let mut early: Vec<Vec<Option<Hint>>> = batches
                .iter()
                .map(|b| b.iter().map(|_| None).collect())
                .collect();
            let mut used = [0usize; 5];
            for (bi, batch) in batches.iter().enumerate() {
                // Hints for later batches, made before this one goes in.
                for (ahead, mode) in [(1usize, 2u64), (6, 3)] {
                    if let Some(later) = batches.get(bi + ahead) {
                        for (i, (k, ..)) in later.iter().enumerate() {
                            if modes[bi + ahead][i] == mode {
                                early[bi + ahead][i] = Some(hinted.hint(k));
                            }
                        }
                    }
                }
                let hints: Vec<Option<Hint>> = batch
                    .iter()
                    .enumerate()
                    .map(|(i, (k, ..))| {
                        used[modes[bi][i] as usize] += 1;
                        match modes[bi][i] {
                            0 => None,
                            1 => Some(hinted.hint(k)),
                            4 => Some(other.hint(k)),
                            // The first batches have no earlier batch to
                            // have made theirs.
                            _ => early[bi][i].take(),
                        }
                    })
                    .collect();
                for (k, q, kind, v) in batch {
                    one.insert(&make_internal_key(k, *q, *kind), v, *q);
                    // `other` holds different nodes for the same keys, so a
                    // hint of its that was followed would corrupt the list.
                    other.insert(&make_internal_key(k, *q + 1_000_000, *kind), v, *q);
                }
                hinted.insert_many(batch.iter().zip(&hints).map(|((k, q, kind, v), h)| {
                    (k.as_slice(), *q, *kind, v.as_slice(), h.as_ref())
                }));
            }
            assert!(used.iter().all(|&u| u > 20 || cfg!(miri)), "{used:?}");
            let (a, b) = (levels(&one), levels(&hinted));
            for (l, (x, y)) in a.iter().zip(&b).enumerate() {
                assert!(x == y, "seed {seed}: level {} differs", MAX_HEIGHT - 1 - l);
            }
            let made: usize = batches.iter().map(Vec::len).sum();
            assert_eq!(b[MAX_HEIGHT - 1].len(), made, "level 0 holds every record");
            assert_eq!(one.len(), hinted.len());
            assert_eq!(one.max_seq(), hinted.max_seq());
        }
    }

    /// A hint is the last node before the key's user key at every level,
    /// and the head where the level has none: checked against the levels
    /// read back.
    #[test]
    fn a_hint_is_the_last_node_before_the_key_at_every_level() {
        let m = MemTable::new(1);
        let total = if cfg!(miri) { 200u64 } else { 5_000 };
        for i in 0..total {
            let k = format!("key{:08}", (i * 7919) % 100_003).into_bytes();
            m.insert(&make_internal_key(&k, i + 1, Kind::Put), b"v", i + 1);
        }
        let ls = levels(&m);
        for probe in [0u64, 1, 50_000, 99_999, 100_002, 200_000] {
            let k = format!("key{probe:08}").into_bytes();
            let h = m.hint(&k);
            assert_eq!(h.table, m.id);
            for level in 0..MAX_HEIGHT {
                let want = ls[MAX_HEIGHT - 1 - level]
                    .iter()
                    .rev()
                    .find(|(nk, _)| user_key(nk) < k.as_slice())
                    .map(|(nk, _)| nk.clone());
                let got =
                    (h.prev[level] != m.head).then(|| unsafe { Node::key(h.prev[level]) }.to_vec());
                assert_eq!(got, want, "probe {probe} level {level}");
            }
        }
    }

    /// Four threads make hints while one writer links what they hinted, in
    /// groups, and readers scan: every key ends up in the list once, in
    /// order, with its own value, and every level is a sorted part of the
    /// level below.
    #[test]
    fn hints_made_beside_the_writer_link_every_key_in_order() {
        let m = Arc::new(MemTable::new(1));
        let per: u32 = if cfg!(miri) { 60 } else { 15_000 };
        let (tx, rx) = std::sync::mpsc::channel::<(u32, Hint)>();
        let hinters: Vec<_> = (0..4u32)
            .map(|t| {
                let (m, tx) = (m.clone(), tx.clone());
                std::thread::spawn(move || {
                    for i in 0..per {
                        let j = t * per + i;
                        let k = j.wrapping_mul(2_654_435_761).to_be_bytes();
                        tx.send((j, m.hint(&k))).unwrap();
                    }
                })
            })
            .collect();
        drop(tx);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let (m, stop) = (m.clone(), stop.clone());
                std::thread::spawn(move || {
                    while !stop.load(AO::Relaxed) {
                        let mut it = m.iter();
                        it.seek_to_first();
                        let mut last: Option<u32> = None;
                        while it.valid() {
                            let k = u32::from_be_bytes(user_key(it.key()).try_into().unwrap());
                            assert!(last.is_none_or(|l| l < k), "out of order");
                            last = Some(k);
                            it.next();
                        }
                    }
                })
            })
            .collect();
        let mut group: Vec<(u32, Hint)> = Vec::new();
        let mut seq = 0u64;
        let mut flush = |group: &mut Vec<(u32, Hint)>| {
            let keys: Vec<[u8; 4]> = group
                .iter()
                .map(|(j, _)| j.wrapping_mul(2_654_435_761).to_be_bytes())
                .collect();
            let vals: Vec<[u8; 4]> = group.iter().map(|(j, _)| j.to_le_bytes()).collect();
            m.insert_many(group.iter().zip(&keys).zip(&vals).map(|(((_, h), k), v)| {
                seq += 1;
                (&k[..], seq, Kind::Put, &v[..], Some(h))
            }));
            group.clear();
        };
        for item in rx {
            group.push(item);
            if group.len() == 5 {
                flush(&mut group);
            }
        }
        flush(&mut group);
        for h in hinters {
            h.join().unwrap();
        }
        stop.store(true, AO::Relaxed);
        for r in readers {
            r.join().unwrap();
        }
        let n = 4 * per;
        assert_eq!(m.len(), n as usize);
        let ls = levels(&m);
        assert_eq!(ls[MAX_HEIGHT - 1].len(), n as usize);
        for (k, v) in &ls[MAX_HEIGHT - 1] {
            let j = u32::from_le_bytes(v.as_slice().try_into().unwrap());
            assert_eq!(user_key(k), j.wrapping_mul(2_654_435_761).to_be_bytes());
        }
        for w in ls.windows(2) {
            let (upper, lower) = (&w[0], &w[1]);
            assert!(upper
                .windows(2)
                .all(|p| internal_cmp(&p[0].0, &p[1].0) == Ordering::Less));
            let mut it = lower.iter();
            assert!(
                upper.iter().all(|u| it.any(|l| l == u)),
                "a level holds a node the level below does not, or out of its order"
            );
        }
    }
}
