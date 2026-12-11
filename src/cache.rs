//! A sharded LRU cache. Used for data blocks (keyed by file number and block
//! offset) and for open table handles (keyed by file number).

use parking_lot::Mutex;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, RandomState};
use std::sync::Arc;

const NIL: usize = usize::MAX;

struct Entry<K, V> {
    key: K,
    /// `None` once the entry is evicted or removed: the value leaves the
    /// slab at once, so a free slot holds no block.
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
        let &i = self.map.get(key)?;
        self.unlink(i);
        self.push_front(i);
        self.slab[i].value.clone()
    }

    /// Returns the values that left the cache (a replaced value and the
    /// evicted ones). The caller drops them after releasing the shard's lock,
    /// so freeing a block never happens inside the critical section.
    #[must_use]
    fn insert(&mut self, key: K, value: Arc<V>, charge: usize) -> Vec<Arc<V>> {
        let mut out = Vec::new();
        if let Some(&i) = self.map.get(&key) {
            self.usage -= self.slab[i].charge;
            out.extend(self.slab[i].value.replace(value));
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
            out.extend(self.slab[t].value.take());
            self.free.push(t);
        }
        out
    }

    #[must_use]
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
        }
    }

    fn shard(&self, key: &K) -> &Mutex<LruShard<K, V>> {
        &self.shards[(self.hasher.hash_one(key) as usize) % self.shards.len()]
    }

    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        self.shard(key).lock().get(key)
    }

    pub fn insert(&self, key: K, value: Arc<V>, charge: usize) {
        let gone = self.shard(&key).lock().insert(key, value, charge);
        // The guard was a temporary and is released: the blocks that left
        // the cache are freed here, outside the shard's lock.
        drop(gone);
    }

    pub fn remove(&self, key: &K) {
        let gone = self.shard(key).lock().remove(key);
        drop(gone);
    }

    pub fn usage(&self) -> usize {
        self.shards.iter().map(|s| s.lock().usage).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    /// A value that records whether any shard's lock was held when it was
    /// dropped.
    struct Probe {
        cache: &'static ShardedLru<u32, Probe>,
        dropped: Arc<std::sync::atomic::AtomicUsize>,
        under_lock: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            use std::sync::atomic::Ordering::Relaxed;
            self.dropped.fetch_add(1, Relaxed);
            if self.cache.shards.iter().any(|s| s.is_locked()) {
                self.under_lock.fetch_add(1, Relaxed);
            }
        }
    }

    #[test]
    fn values_leaving_the_cache_are_dropped_outside_the_shard_lock() {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        let cache: &'static ShardedLru<u32, Probe> = Box::leak(Box::new(ShardedLru::new(4, 1)));
        let dropped = Arc::new(AtomicUsize::new(0));
        let under_lock = Arc::new(AtomicUsize::new(0));
        let probe = || {
            Arc::new(Probe {
                cache,
                dropped: dropped.clone(),
                under_lock: under_lock.clone(),
            })
        };
        for k in 0..20 {
            cache.insert(k, probe(), 1); // evicts once full
        }
        cache.insert(19, probe(), 1); // replaces a value
        cache.remove(&18);
        // 20 inserted, 4 fit: 16 evicted, 1 replaced, 1 removed.
        assert_eq!(dropped.load(Relaxed), 18);
        assert_eq!(
            under_lock.load(Relaxed),
            0,
            "a value was dropped under a shard lock"
        );
        assert_eq!(cache.usage(), 3);
    }
}
