"""Make a lock variant of the CLOCK arm's src/cache.rs (404af07).
usage: lockvariant.py <ring:pl|std> <table:pl|std> < cache.rs > cache.rs"""
import sys
ring, table = sys.argv[1], sys.argv[2]
t = sys.stdin.read()
def sub(a, b, n=1):
    global t
    assert t.count(a) == n, (a, t.count(a))
    t = t.replace(a, b)
note = {
    ("std", "pl"): "the CLOCK cache's rings use std's Mutex; the sharded LRU (table cache) keeps parking_lot's",
    ("pl", "std"): "the sharded LRU (table cache) uses std's Mutex; the CLOCK cache's rings keep parking_lot's",
    ("std", "std"): "the CLOCK cache's rings and the sharded LRU (table cache) both use std's Mutex",
}[(ring, table)]
sub("use parking_lot::Mutex;\n",
    "use parking_lot::Mutex;\n// Lock variant: " + note + ".\n// std's Mutex on Linux spins briefly, then sleeps on a futex; parking_lot's\n// spin-wait calls sched_yield before it parks.\n#[allow(unused_imports)]\nuse std::sync::Mutex as StdMutex;\n")
if table == "std":
    sub("    shards: Vec<Mutex<LruShard<K, V>>>,", "    shards: Vec<StdMutex<LruShard<K, V>>>,")
    sub("                .map(|_| Mutex::new(LruShard::new(per)))", "                .map(|_| StdMutex::new(LruShard::new(per)))")
    sub("    fn shard(&self, key: &K) -> &Mutex<LruShard<K, V>> {",
        "    fn shard(&self, key: &K) -> std::sync::MutexGuard<'_, LruShard<K, V>> {\n        // A panic inside a shard leaves it consistent, so a poisoned lock is used as is.\n        let m = self.shard_of(key);\n        m.lock().unwrap_or_else(|e| e.into_inner())\n    }\n\n    fn shard_of(&self, key: &K) -> &StdMutex<LruShard<K, V>> {")
    sub("        self.shard(key).lock().get(key)", "        self.shard(key).get(key)")
    sub("        self.shard(&key).lock().insert(key, value, charge)", "        self.shard(&key).insert(key, value, charge)")
    sub("        self.shard(key).lock().remove(key)", "        self.shard(key).remove(key)")
    sub("        self.shards.iter().map(|s| s.lock().usage).sum()", "        self.shards\n            .iter()\n            .map(|s| s.lock().unwrap_or_else(|e| e.into_inner()).usage)\n            .sum()")
if ring == "std":
    sub("    rings: Vec<Mutex<Ring<K, V>>>,", "    rings: Vec<StdMutex<Ring<K, V>>>,")
    sub("                    Mutex::new(Ring {", "                    StdMutex::new(Ring {")
    sub("    fn ring(&self, key: &K) -> &Mutex<Ring<K, V>> {", "    fn ring(&self, key: &K) -> &StdMutex<Ring<K, V>> {")
    sub("self.ring(&key).lock();", "self.ring(&key).lock().unwrap();")
    sub("self.ring(key).lock();", "self.ring(key).lock().unwrap();")
    sub("r.lock().usage", "r.lock().unwrap().usage")
    sub("c.rings[0].lock();", "c.rings[0].lock().unwrap();")
    sub("r.lock().live", "r.lock().unwrap().live")
sys.stdout.write(t)
