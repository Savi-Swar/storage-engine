//! Two caches with the same interface. `ShardedLru`, a sharded LRU, holds
//! open table handles (keyed by file number). `ClockCache`, a CLOCK cache
//! whose hits take no lock, holds data blocks (keyed by file number and block
//! offset).

use parking_lot::Mutex;
// Lock variant: the CLOCK cache's rings and the sharded LRU (table cache) both use std's Mutex.
// std's Mutex on Linux spins briefly, then sleeps on a futex; parking_lot's
// spin-wait calls sched_yield before it parks.
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hash, RandomState};
use std::sync::atomic::{AtomicBool, Ordering};
#[allow(unused_imports)]
use std::sync::Mutex as StdMutex;
use std::sync::{Arc, Weak};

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
    shards: Vec<StdMutex<LruShard<K, V>>>,
    hasher: RandomState,
}

impl<K: Hash + Eq + Clone, V> ShardedLru<K, V> {
    /// `capacity` is the total charge across all shards.
    pub fn new(capacity: usize, shards: usize) -> Self {
        let shards = shards.max(1);
        let per = capacity.div_ceil(shards);
        ShardedLru {
            shards: (0..shards)
                .map(|_| StdMutex::new(LruShard::new(per)))
                .collect(),
            hasher: RandomState::new(),
        }
    }

    fn shard(&self, key: &K) -> std::sync::MutexGuard<'_, LruShard<K, V>> {
        // A panic inside a shard leaves it consistent, so a poisoned lock is used as is.
        let m = self.shard_of(key);
        m.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn shard_of(&self, key: &K) -> &StdMutex<LruShard<K, V>> {
        &self.shards[(self.hasher.hash_one(key) as usize) % self.shards.len()]
    }

    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        self.shard(key).get(key)
    }

    pub fn insert(&self, key: K, value: Arc<V>, charge: usize) {
        self.shard(&key).insert(key, value, charge)
    }

    pub fn remove(&self, key: &K) {
        self.shard(key).remove(key)
    }

    pub fn usage(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.lock().unwrap_or_else(|e| e.into_inner()).usage)
            .sum()
    }
}

struct Slot<V> {
    value: Arc<V>,
    charge: usize,
    referenced: AtomicBool,
}

/// One shard's clock: the entries it holds, oldest first, and their charge.
/// Every change to the map for this shard's keys happens under its mutex,
/// so the ring and the map agree; hits read the map without it.
struct Ring<K, V> {
    entries: VecDeque<(K, Weak<Slot<V>>)>,
    usage: usize,
    capacity: usize,
    live: usize,
}

/// A CLOCK cache (second chance). A hit is a lock-free map lookup that sets
/// the entry's reference bit; inserts, removals and eviction take the
/// shard's mutex. Eviction sweeps the shard's ring from the oldest entry:
/// an entry with its bit set gets the bit cleared and goes to the back; one
/// without is evicted. The ring holds weak references, so an entry removed
/// or replaced in the map is dropped from the ring when the sweep reaches
/// it, without keeping its value alive.
pub struct ClockCache<K, V> {
    map: papaya::HashMap<K, Arc<Slot<V>>>,
    rings: Vec<StdMutex<Ring<K, V>>>,
    hasher: RandomState,
}

impl<K, V> ClockCache<K, V>
where
    K: Hash + Eq + Clone + Send + Sync,
    V: Send + Sync,
{
    /// `capacity` is the total charge across all shards.
    pub fn new(capacity: usize, shards: usize) -> Self {
        let shards = shards.max(1);
        let per = capacity.div_ceil(shards);
        ClockCache {
            map: papaya::HashMap::new(),
            rings: (0..shards)
                .map(|_| {
                    StdMutex::new(Ring {
                        entries: VecDeque::new(),
                        usage: 0,
                        capacity: per,
                        live: 0,
                    })
                })
                .collect(),
            hasher: RandomState::new(),
        }
    }

    fn ring(&self, key: &K) -> &StdMutex<Ring<K, V>> {
        &self.rings[(self.hasher.hash_one(key) as usize) % self.rings.len()]
    }

    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        let map = self.map.pin();
        let slot = map.get(key)?;
        // Write the bit only when it changes, so hot entries stay shared in
        // every reader's cache.
        if !slot.referenced.load(Ordering::Relaxed) {
            slot.referenced.store(true, Ordering::Relaxed);
        }
        Some(slot.value.clone())
    }

    pub fn insert(&self, key: K, value: Arc<V>, charge: usize) {
        let slot = Arc::new(Slot {
            value,
            charge,
            referenced: AtomicBool::new(false),
        });
        let weak = Arc::downgrade(&slot);
        let mut ring = self.ring(&key).lock().unwrap();
        let map = self.map.pin();
        match map.insert(key.clone(), slot) {
            Some(old) => ring.usage -= old.charge,
            None => ring.live += 1,
        }
        ring.usage += charge;
        ring.entries.push_back((key, weak));
        self.evict(&mut ring, &map);
    }

    pub fn remove(&self, key: &K) {
        let mut ring = self.ring(key).lock().unwrap();
        if let Some(old) = self.map.pin().remove(key) {
            ring.usage -= old.charge;
            ring.live -= 1;
        }
    }

    /// Whether this ring entry is still the map's current slot for its key.
    fn current<'g>(
        map: &'g papaya::HashMapRef<'_, K, Arc<Slot<V>>, RandomState, impl papaya::Guard>,
        key: &K,
        weak: &Weak<Slot<V>>,
    ) -> Option<&'g Arc<Slot<V>>> {
        map.get(key)
            .filter(|s| Weak::ptr_eq(weak, &Arc::downgrade(s)))
    }

    fn evict(
        &self,
        ring: &mut Ring<K, V>,
        map: &papaya::HashMapRef<'_, K, Arc<Slot<V>>, RandomState, impl papaya::Guard>,
    ) {
        // Two passes over the ring clear every bit, so the sweep ends.
        let mut budget = 2 * ring.entries.len() + 1;
        while ring.usage > ring.capacity && ring.live > 1 && budget > 0 {
            budget -= 1;
            let Some((key, weak)) = ring.entries.pop_front() else {
                break;
            };
            let Some(slot) = Self::current(map, &key, &weak) else {
                continue; // removed or replaced since: drop the stale entry
            };
            if slot.referenced.swap(false, Ordering::Relaxed) {
                ring.entries.push_back((key, weak));
            } else {
                ring.usage -= slot.charge;
                ring.live -= 1;
                map.remove(&key);
            }
        }
        // Stale entries are dropped by the sweep, which runs only when the
        // shard is full; compact the ring if they pile up before that.
        if ring.entries.len() > 2 * ring.live + 64 {
            ring.entries
                .retain(|(k, w)| Self::current(map, k, w).is_some());
        }
    }

    pub fn usage(&self) -> usize {
        self.rings.iter().map(|r| r.lock().unwrap().usage).sum()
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
    fn clock_gives_referenced_entries_a_second_chance() {
        let c: ClockCache<u32, u32> = ClockCache::new(3, 1);
        c.insert(1, Arc::new(1), 1);
        c.insert(2, Arc::new(2), 1);
        c.insert(3, Arc::new(3), 1);
        assert_eq!(*c.get(&1).unwrap(), 1); // 1 referenced
        c.insert(4, Arc::new(4), 1); // 1 gets a second chance; 2 is evicted
        assert!(c.get(&2).is_none());
        assert!(c.get(&1).is_some());
        assert!(c.get(&3).is_some());
        assert!(c.get(&4).is_some());
        assert_eq!(c.usage(), 3);
    }

    #[test]
    fn clock_evicts_by_charge_and_removes() {
        let c: ClockCache<u32, u32> = ClockCache::new(100, 1);
        c.insert(1, Arc::new(1), 60);
        c.insert(2, Arc::new(2), 60); // evicts 1
        assert!(c.get(&1).is_none());
        c.remove(&2);
        assert!(c.get(&2).is_none());
        assert_eq!(c.usage(), 0);
        // An over-capacity single entry is kept (never evict the only entry).
        c.insert(3, Arc::new(3), 1000);
        assert!(c.get(&3).is_some());
        assert_eq!(c.usage(), 1000);
    }

    #[test]
    fn clock_replacing_a_key_keeps_one_entry_and_the_new_charge() {
        let c: ClockCache<u32, u32> = ClockCache::new(10, 1);
        c.insert(1, Arc::new(1), 4);
        c.insert(1, Arc::new(11), 6);
        assert_eq!(*c.get(&1).unwrap(), 11);
        assert_eq!(c.usage(), 6);
        // The stale ring entry for the first insert is dropped by the sweep,
        // not evicted as if it were live.
        c.insert(2, Arc::new(2), 4);
        // Over by 4: the sweep drops the stale entry, gives 1 (referenced
        // by the get above) a second chance, and evicts 2.
        c.insert(3, Arc::new(3), 4);
        assert_eq!(c.usage(), 10);
        assert!(c.get(&2).is_none());
        assert_eq!(*c.get(&1).unwrap(), 11);
        assert!(c.get(&3).is_some());
    }

    #[test]
    fn clock_ring_does_not_grow_with_removed_entries() {
        let c: ClockCache<u32, u32> = ClockCache::new(1 << 20, 1);
        for i in 0..10_000 {
            c.insert(i, Arc::new(i), 1);
            c.remove(&i);
        }
        let ring = c.rings[0].lock().unwrap();
        assert_eq!(ring.live, 0);
        assert!(ring.entries.len() <= 64 + 1, "ring {}", ring.entries.len());
    }

    #[test]
    fn clock_stays_within_capacity_and_correct_under_threads() {
        let c: Arc<ClockCache<u32, u32>> = Arc::new(ClockCache::new(256, 4));
        let handles: Vec<_> = (0..8u32)
            .map(|t| {
                let c = c.clone();
                std::thread::spawn(move || {
                    let mut x = t.wrapping_mul(2_654_435_761) | 1;
                    for _ in 0..50_000 {
                        x ^= x << 13;
                        x ^= x >> 17;
                        x ^= x << 5;
                        let k = x % 1024;
                        match c.get(&k) {
                            Some(v) => assert_eq!(*v, k * 7),
                            None => c.insert(k, Arc::new(k * 7), 1 + (k % 3) as usize),
                        }
                        if x % 97 == 0 {
                            c.remove(&k);
                        }
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        // Each of the 4 shards holds at most its 64 of charge once the
        // threads stop: eviction runs under the shard's lock after each
        // insert.
        assert!(c.usage() <= 256, "usage {}", c.usage());
        let live: usize = c.rings.iter().map(|r| r.lock().unwrap().live).sum();
        assert_eq!(live, c.map.pin().len());
    }
}
