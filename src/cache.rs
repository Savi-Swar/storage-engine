//! A sharded LRU cache. Used for data blocks (keyed by file number and block
//! offset) and for open table handles (keyed by file number).

// std's Mutex, not parking_lot's: on Linux it spins briefly and then sleeps
// on a futex, where parking_lot's spin-wait calls sched_yield up to seven
// times first (results/2026-12-11-c-offcpu).
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, RandomState};
use std::sync::Arc;
use std::sync::{Mutex, MutexGuard};

const NIL: usize = usize::MAX;

struct Entry<K, V> {
    key: K,
    value: Arc<V>,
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
        Some(self.slab[i].value.clone())
    }

    fn insert(&mut self, key: K, value: Arc<V>, charge: usize) {
        if let Some(&i) = self.map.get(&key) {
            self.usage -= self.slab[i].charge;
            self.slab[i].value = value;
            self.slab[i].charge = charge;
            self.usage += charge;
            self.unlink(i);
            self.push_front(i);
        } else {
            let entry = Entry {
                key: key.clone(),
                value,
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
            self.free.push(t);
        }
    }

    fn remove(&mut self, key: &K) {
        if let Some(i) = self.map.remove(key) {
            self.unlink(i);
            self.usage -= self.slab[i].charge;
            self.free.push(i);
        }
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

    /// A panic inside a shard leaves it consistent (every method finishes its
    /// list and map updates before anything can panic), so a poisoned lock is
    /// used as is.
    fn lock(m: &Mutex<LruShard<K, V>>) -> MutexGuard<'_, LruShard<K, V>> {
        m.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        Self::lock(self.shard(key)).get(key)
    }

    pub fn insert(&self, key: K, value: Arc<V>, charge: usize) {
        Self::lock(self.shard(&key)).insert(key, value, charge)
    }

    pub fn remove(&self, key: &K) {
        Self::lock(self.shard(key)).remove(key)
    }

    pub fn usage(&self) -> usize {
        self.shards.iter().map(|s| Self::lock(s).usage).sum()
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
}
