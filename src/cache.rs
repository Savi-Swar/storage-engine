//! A sharded LRU cache. Used for data blocks (keyed by file number and block
//! offset) and for open table handles (keyed by file number).
//!
//! With the `cache-stats` feature, each cache counts lookups, hits and
//! inserts by who asked ([`Source`], set per thread with [`with_source`]),
//! evictions per shard, and how often and how long a caller waited for a
//! shard's lock. Without it the counting compiles away.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, RandomState};
use std::sync::Arc;

const NIL: usize = usize::MAX;

/// Who is using the cache on this thread, for `cache-stats`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Source {
    Other = 0,
    /// A point read (`Db::get`).
    Point = 1,
    /// A scan's iterator (`DbIterator`).
    Scan = 2,
    /// A compaction reading its inputs.
    Compaction = 3,
}

/// The names of the sources, in index order.
pub const SOURCES: [&str; 4] = ["other", "point", "scan", "compaction"];

thread_local! {
    static SOURCE: std::cell::Cell<Source> = const { std::cell::Cell::new(Source::Other) };
}

/// Run `f` with this thread's cache source set to `s`, then restore it.
/// Without `cache-stats` this is just `f()`.
#[inline]
pub fn with_source<R>(s: Source, f: impl FnOnce() -> R) -> R {
    if cfg!(feature = "cache-stats") {
        let prev = SOURCE.with(|c| c.replace(s));
        let r = f();
        SOURCE.with(|c| c.set(prev));
        r
    } else {
        f()
    }
}

/// Set this thread's cache source for the rest of its life (a background
/// thread that only does one kind of work).
pub fn set_thread_source(s: Source) {
    if cfg!(feature = "cache-stats") {
        SOURCE.with(|c| c.set(s));
    }
}

#[inline]
fn source() -> usize {
    SOURCE.with(|c| c.get()) as usize
}

/// One shard's counts, kept under its lock.
#[derive(Clone, Default, Debug, serde::Serialize, PartialEq, Eq)]
pub struct ShardCounts {
    /// Per source (index as [`SOURCES`]).
    pub lookups: [u64; 4],
    pub hits: [u64; 4],
    pub inserts: [u64; 4],
    pub evictions: u64,
    pub evicted_charge: u64,
}

/// A snapshot of one cache's counts.
#[derive(Clone, Default, Debug, serde::Serialize, PartialEq, Eq)]
pub struct CacheStats {
    pub shards: usize,
    pub capacity_per_shard: usize,
    /// Per shard, with its usage and entry count at the snapshot.
    pub per_shard: Vec<ShardCounts>,
    pub usage: Vec<usize>,
    pub entries: Vec<usize>,
    /// Lock acquisitions that found the shard's lock held, per source,
    /// and the nanoseconds they then waited.
    pub contended: [u64; 4],
    pub contended_wait_ns: [u64; 4],
}

struct Entry<K, V> {
    key: K,
    /// `None` while the slot is free: a value leaves with its entry, not
    /// when the slot is next used (an open table holds a descriptor, its
    /// index and its filter).
    value: Option<Arc<V>>,
    charge: usize,
    prev: usize,
    next: usize,
}

/// Single-threaded LRU with an intrusive doubly linked list over a slab.
struct LruShard<K, V> {
    map: HashMap<K, usize>,
    slab: Vec<Entry<K, V>>,
    free: Vec<usize>,
    head: usize, // most recently used
    tail: usize, // least recently used
    usage: usize,
    capacity: usize,
    counts: ShardCounts,
}

impl<K: Hash + Eq + Clone, V> LruShard<K, V> {
    fn new(capacity: usize) -> Self {
        LruShard {
            map: HashMap::new(),
            slab: Vec::new(),
            free: Vec::new(),
            head: NIL,
            tail: NIL,
            usage: 0,
            capacity,
            counts: ShardCounts::default(),
        }
    }

    fn unlink(&mut self, i: usize) {
        let (p, n) = (self.slab[i].prev, self.slab[i].next);
        if p != NIL {
            self.slab[p].next = n;
        } else {
            self.head = n;
        }
        if n != NIL {
            self.slab[n].prev = p;
        } else {
            self.tail = p;
        }
    }

    fn push_front(&mut self, i: usize) {
        self.slab[i].prev = NIL;
        self.slab[i].next = self.head;
        if self.head != NIL {
            self.slab[self.head].prev = i;
        }
        self.head = i;
        if self.tail == NIL {
            self.tail = i;
        }
    }

    fn get(&mut self, key: &K) -> Option<Arc<V>> {
        if cfg!(feature = "cache-stats") {
            self.counts.lookups[source()] += 1;
        }
        let &i = self.map.get(key)?;
        if cfg!(feature = "cache-stats") {
            self.counts.hits[source()] += 1;
        }
        self.unlink(i);
        self.push_front(i);
        self.slab[i].value.clone()
    }

    fn insert(&mut self, key: K, value: Arc<V>, charge: usize) {
        if cfg!(feature = "cache-stats") {
            self.counts.inserts[source()] += 1;
        }
        if let Some(&i) = self.map.get(&key) {
            self.usage -= self.slab[i].charge;
            self.slab[i].value = Some(value);
            self.slab[i].charge = charge;
            self.usage += charge;
            self.unlink(i);
            self.push_front(i);
        } else {
            let entry = Entry {
                key: key.clone(),
                value: Some(value),
                charge,
                prev: NIL,
                next: NIL,
            };
            let i = if let Some(i) = self.free.pop() {
                self.slab[i] = entry;
                i
            } else {
                self.slab.push(entry);
                self.slab.len() - 1
            };
            self.map.insert(key, i);
            self.push_front(i);
            self.usage += charge;
        }
        while self.usage > self.capacity && self.tail != NIL && self.tail != self.head {
            let t = self.tail;
            self.unlink(t);
            self.map.remove(&self.slab[t].key);
            self.usage -= self.slab[t].charge;
            self.slab[t].value = None;
            self.free.push(t);
            if cfg!(feature = "cache-stats") {
                self.counts.evictions += 1;
                self.counts.evicted_charge += self.slab[t].charge as u64;
            }
        }
    }

    fn remove(&mut self, key: &K) -> Option<Arc<V>> {
        let i = self.map.remove(key)?;
        self.unlink(i);
        self.usage -= self.slab[i].charge;
        self.free.push(i);
        self.slab[i].value.take()
    }
}

pub struct ShardedLru<K, V> {
    shards: Vec<Mutex<LruShard<K, V>>>,
    hasher: RandomState,
    per: usize,
    contended: [std::sync::atomic::AtomicU64; 4],
    contended_wait_ns: [std::sync::atomic::AtomicU64; 4],
}

impl<K: Hash + Eq + Clone, V> ShardedLru<K, V> {
    /// `capacity` is the total charge across all shards.
    pub fn new(capacity: usize, shards: usize) -> Self {
        let shards = shards.max(1);
        let per = capacity.div_ceil(shards);
        ShardedLru {
            shards: (0..shards)
                .map(|_| Mutex::new(LruShard::new(per)))
                .collect(),
            hasher: RandomState::new(),
            per,
            contended: Default::default(),
            contended_wait_ns: Default::default(),
        }
    }

    fn shard(&self, key: &K) -> &Mutex<LruShard<K, V>> {
        &self.shards[(self.hasher.hash_one(key) as usize) % self.shards.len()]
    }

    /// The shard's lock; with `cache-stats`, counts a held lock and the wait.
    #[inline]
    fn lock<'a>(
        &self,
        m: &'a Mutex<LruShard<K, V>>,
    ) -> parking_lot::MutexGuard<'a, LruShard<K, V>> {
        if cfg!(feature = "cache-stats") {
            if let Some(g) = m.try_lock() {
                return g;
            }
            let t = std::time::Instant::now();
            let g = m.lock();
            let s = source();
            use std::sync::atomic::Ordering::Relaxed;
            self.contended[s].fetch_add(1, Relaxed);
            self.contended_wait_ns[s].fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
            g
        } else {
            m.lock()
        }
    }

    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        self.lock(self.shard(key)).get(key)
    }

    pub fn insert(&self, key: K, value: Arc<V>, charge: usize) {
        self.lock(self.shard(&key)).insert(key, value, charge)
    }

    pub fn remove(&self, key: &K) {
        // Dropped after the shard's lock is released: closing a deleted
        // file gives its blocks back, which can take a while.
        let removed = self.lock(self.shard(key)).remove(key);
        drop(removed);
    }

    /// The counts so far (all zero without `cache-stats`).
    pub fn stats(&self) -> CacheStats {
        use std::sync::atomic::Ordering::Relaxed;
        let mut s = CacheStats {
            shards: self.shards.len(),
            capacity_per_shard: self.per,
            ..Default::default()
        };
        for m in &self.shards {
            let g = m.lock();
            s.per_shard.push(g.counts.clone());
            s.usage.push(g.usage);
            s.entries.push(g.map.len());
        }
        for i in 0..4 {
            s.contended[i] = self.contended[i].load(Relaxed);
            s.contended_wait_ns[i] = self.contended_wait_ns[i].load(Relaxed);
        }
        s
    }

    /// Zero the counts (contents stay), e.g. at the start of a timed phase.
    pub fn reset_stats(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        for m in &self.shards {
            m.lock().counts = ShardCounts::default();
        }
        for i in 0..4 {
            self.contended[i].store(0, Relaxed);
            self.contended_wait_ns[i].store(0, Relaxed);
        }
    }

    pub fn usage(&self) -> usize {
        self.shards.iter().map(|s| s.lock().usage).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A value leaves with its entry, not when the entry's slot is next used.
    #[test]
    fn an_evicted_or_removed_value_is_dropped_at_once() {
        let c: ShardedLru<u32, u32> = ShardedLru::new(2, 1);
        let values: Vec<_> = (0..3).map(Arc::new).collect();
        let weak: Vec<_> = values.iter().map(Arc::downgrade).collect();
        for (i, v) in values.into_iter().enumerate() {
            c.insert(i as u32, v, 1);
        }
        assert!(weak[0].upgrade().is_none(), "evicted");
        assert!(weak[1].upgrade().is_some() && weak[2].upgrade().is_some());
        c.remove(&2);
        assert!(weak[2].upgrade().is_none(), "removed");
        assert_eq!(*c.get(&1).unwrap(), 1);
        assert_eq!(c.usage(), 1);
        // And its slot is used again: removals do not grow the slab.
        for i in 3..100 {
            c.insert(i, Arc::new(i), 1);
            c.remove(&i);
        }
        assert!(c.shards[0].lock().slab.len() <= 3);
    }

    #[test]
    fn evicts_least_recently_used() {
        let c: ShardedLru<u32, u32> = ShardedLru::new(3, 1);
        c.insert(1, Arc::new(1), 1);
        c.insert(2, Arc::new(2), 1);
        c.insert(3, Arc::new(3), 1);
        assert_eq!(*c.get(&1).unwrap(), 1); // 1 is now most recent
        c.insert(4, Arc::new(4), 1); // evicts 2
        assert!(c.get(&2).is_none());
        assert!(c.get(&1).is_some());
        assert!(c.get(&3).is_some());
        assert!(c.get(&4).is_some());
        assert_eq!(c.usage(), 3);
    }

    #[test]
    fn charge_based_eviction_and_remove() {
        let c: ShardedLru<u32, u32> = ShardedLru::new(100, 1);
        c.insert(1, Arc::new(1), 60);
        c.insert(2, Arc::new(2), 60); // evicts 1
        assert!(c.get(&1).is_none());
        c.remove(&2);
        assert!(c.get(&2).is_none());
        assert_eq!(c.usage(), 0);
        // An over-capacity single entry is kept (never evict the only entry).
        c.insert(3, Arc::new(3), 1000);
        assert!(c.get(&3).is_some());
    }

    #[cfg(feature = "cache-stats")]
    #[test]
    fn counts_by_source_and_shard() {
        let c: ShardedLru<u32, u32> = ShardedLru::new(2, 1);
        with_source(Source::Scan, || {
            c.insert(1, Arc::new(1), 1);
            assert!(c.get(&1).is_some());
            assert!(c.get(&9).is_none());
        });
        with_source(Source::Point, || {
            c.insert(2, Arc::new(2), 1);
            c.insert(3, Arc::new(3), 1); // evicts 1
        });
        assert!(c.get(&2).is_some()); // source Other again
        let s = c.stats();
        assert_eq!((s.shards, s.capacity_per_shard), (1, 2));
        let k = &s.per_shard[0];
        assert_eq!(k.lookups, [1, 0, 2, 0]);
        assert_eq!(k.hits, [1, 0, 1, 0]);
        assert_eq!(k.inserts, [0, 2, 1, 0]);
        assert_eq!((k.evictions, k.evicted_charge), (1, 1));
        assert_eq!((s.usage[0], s.entries[0]), (2, 2));
        c.reset_stats();
        assert_eq!(c.stats().per_shard[0], ShardCounts::default());
        assert_eq!(c.stats().entries[0], 2);
    }

    #[cfg(feature = "cache-stats")]
    #[test]
    fn a_held_lock_is_counted_as_contended() {
        let c: Arc<ShardedLru<u32, u32>> = Arc::new(ShardedLru::new(10, 1));
        let g = c.shards[0].lock();
        let c2 = c.clone();
        let t = std::thread::spawn(move || with_source(Source::Point, || c2.get(&1)));
        std::thread::sleep(std::time::Duration::from_millis(50));
        drop(g);
        assert!(t.join().unwrap().is_none());
        let s = c.stats();
        assert_eq!(s.contended, [0, 1, 0, 0]);
        assert!(
            s.contended_wait_ns[1] >= 40_000_000,
            "{}",
            s.contended_wait_ns[1]
        );
    }

    #[cfg(not(feature = "cache-stats"))]
    #[test]
    fn without_the_feature_nothing_is_counted() {
        let c: ShardedLru<u32, u32> = ShardedLru::new(2, 1);
        with_source(Source::Scan, || {
            c.insert(1, Arc::new(1), 1);
            c.get(&1);
        });
        assert_eq!(c.stats().per_shard[0], ShardCounts::default());
    }
}
