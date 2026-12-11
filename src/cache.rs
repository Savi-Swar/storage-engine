//! A sharded LRU cache. Used for data blocks (keyed by file number and block
//! offset) and for open table handles (keyed by file number).

use parking_lot::RwLock;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, RandomState};
use std::sync::Arc;

const NIL: usize = usize::MAX;

struct Entry<K, V> {
    key: K,
    value: Arc<V>,
    charge: usize,
    prev: usize,
    next: usize,
    /// `LruShard::pushes` when this entry last went to the front.
    pushed_at: u64,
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
    /// Moves to the front so far; an entry's age is how many came after it.
    pushes: u64,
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
            pushes: 0,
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
        self.pushes += 1;
        self.slab[i].pushed_at = self.pushes;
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

    /// A hit under the read lock: the value, and whether the entry has
    /// drifted out of the front quarter of the list (more than a quarter of
    /// the entries went to the front after it), so it is worth moving.
    fn peek(&self, key: &K) -> Option<(Arc<V>, bool)> {
        let &i = self.map.get(key)?;
        let age = self.pushes - self.slab[i].pushed_at;
        Some((
            self.slab[i].value.clone(),
            age > (self.map.len() / 4) as u64,
        ))
    }

    fn promote(&mut self, key: &K) {
        if let Some(&i) = self.map.get(key) {
            self.unlink(i);
            self.push_front(i);
        }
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
                pushed_at: 0,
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

/// Each shard is behind a read-write lock: a hit takes it shared, so readers
/// do not wait on each other, and moves the entry to the front only if the
/// entry has aged out of the front quarter and the lock is free for writing
/// right then (`try_write`, which never waits). Inserts and removes take it
/// exclusively.
pub struct ShardedLru<K, V> {
    shards: Vec<RwLock<LruShard<K, V>>>,
    hasher: RandomState,
}

impl<K: Hash + Eq + Clone, V> ShardedLru<K, V> {
    /// `capacity` is the total charge across all shards.
    pub fn new(capacity: usize, shards: usize) -> Self {
        let shards = shards.max(1);
        let per = capacity.div_ceil(shards);
        ShardedLru {
            shards: (0..shards)
                .map(|_| RwLock::new(LruShard::new(per)))
                .collect(),
            hasher: RandomState::new(),
        }
    }

    fn shard(&self, key: &K) -> &RwLock<LruShard<K, V>> {
        &self.shards[(self.hasher.hash_one(key) as usize) % self.shards.len()]
    }

    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        let shard = self.shard(key);
        let (value, stale) = shard.read().peek(key)?;
        if stale {
            if let Some(mut w) = shard.try_write() {
                w.promote(key);
            }
        }
        Some(value)
    }

    pub fn insert(&self, key: K, value: Arc<V>, charge: usize) {
        self.shard(&key).write().insert(key, value, charge)
    }

    pub fn remove(&self, key: &K) {
        self.shard(key).write().remove(key)
    }

    pub fn usage(&self) -> usize {
        self.shards.iter().map(|s| s.read().usage).sum()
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

    #[test]
    fn a_hit_near_the_front_is_not_moved_and_one_further_back_is() {
        let c: ShardedLru<u32, u32> = ShardedLru::new(8, 1);
        for k in 0..8 {
            c.insert(k, Arc::new(k), 1);
        }
        // 7 is the newest: a hit leaves the list alone.
        let pushes = c.shards[0].read().pushes;
        assert_eq!(*c.get(&7).unwrap(), 7);
        assert_eq!(c.shards[0].read().pushes, pushes);
        // 0 is the oldest: a hit moves it to the front, so the next insert
        // evicts 1 instead.
        assert_eq!(*c.get(&0).unwrap(), 0);
        assert_eq!(c.shards[0].read().pushes, pushes + 1);
        c.insert(8, Arc::new(8), 1);
        assert!(c.get(&0).is_some());
        assert!(c.get(&1).is_none());
    }
}
