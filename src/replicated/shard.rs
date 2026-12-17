//! Shard map: which key range lives in which Raft group, and where that
//! group's replicas listen. See `docs/sharding.md`.
//!
//! Addresses follow a convention instead of a meta group for now: node `n`
//! has a base address `host:port`, and its replica of shard `s` listens on
//! `host:(port + s)`. Every replica can therefore name the new shard's
//! addresses when it applies a split, and a client that gets `WrongShard`
//! learns the new descriptor from the reply itself.

use crate::raft::NodeId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardDesc {
    pub id: u64,
    #[serde(with = "hex_bytes")]
    pub start: Vec<u8>,
    #[serde(with = "hex_bytes")]
    pub end: Vec<u8>,
    /// Replica node ids (addresses come from the node bases).
    pub replicas: Vec<NodeId>,
}

impl ShardDesc {
    pub fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && (self.end.is_empty() || key < self.end.as_slice())
    }
}

/// A structural change an admin has claimed in the meta group's map and is
/// carrying out on the cluster (`super::meta_admin`). While one is pending
/// no other structural change starts, and its shard id is reserved.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MapOp {
    /// Split `shard` at `at`; the upper half becomes `new_shard`.
    Split {
        shard: u64,
        #[serde(with = "hex_bytes")]
        at: Vec<u8>,
        new_shard: u64,
    },
    /// Fold `right` (the shard starting at `left`'s end) into `left`.
    Merge { left: u64, right: u64 },
    /// Move `shard`'s replica on node `from` to node `to`.
    Move {
        shard: u64,
        from: NodeId,
        to: NodeId,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMap {
    pub epoch: u64,
    /// Node id -> `host:base_port`.
    pub nodes: BTreeMap<NodeId, String>,
    /// Sorted by `start`, non-overlapping, covering the key space.
    pub shards: Vec<ShardDesc>,
    /// Ids below this were handed out once and are never reused, so that
    /// a stale admin or client can never mistake a new shard for a merged
    /// one (or send a retired shard's requests to it).
    #[serde(default)]
    pub next_id: u64,
    /// The structural change under way, if any (meta group only; a map
    /// file never has one, and it is not written when absent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<MapOp>,
}

impl ShardMap {
    /// One shard over the whole key space on every node.
    pub fn single(nodes: BTreeMap<NodeId, String>) -> ShardMap {
        let replicas = nodes.keys().copied().collect();
        ShardMap {
            epoch: 1,
            nodes,
            shards: vec![ShardDesc {
                id: 0,
                start: vec![],
                end: vec![],
                replicas,
            }],
            next_id: 1,
            pending: None,
        }
    }

    pub fn load(path: &Path) -> std::io::Result<ShardMap> {
        let bytes = std::fs::read(path)?;
        serde_json::from_slice(&bytes).map_err(std::io::Error::other)
    }

    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        let tmp = path.with_extension("tmp");
        std::fs::write(
            &tmp,
            serde_json::to_vec_pretty(self).map_err(std::io::Error::other)?,
        )?;
        std::fs::rename(&tmp, path)
    }

    pub fn locate(&self, key: &[u8]) -> Option<&ShardDesc> {
        self.shards.iter().find(|s| s.contains(key))
    }

    pub fn get(&self, id: u64) -> Option<&ShardDesc> {
        self.shards.iter().find(|s| s.id == id)
    }

    pub fn next_shard_id(&self) -> u64 {
        self.shards
            .iter()
            .map(|s| s.id.saturating_add(1))
            .max()
            .unwrap_or(1)
            .max(self.next_id)
    }

    fn saw_id(&mut self, id: u64) {
        // Saturating: an id of `u64::MAX` (the meta group's, which no data
        // shard has) must not overflow a client that is told of one.
        self.next_id = self.next_id.max(id.saturating_add(1));
    }

    /// Address of node `n`'s replica of shard `shard`.
    pub fn shard_addr(&self, n: NodeId, shard: u64) -> Option<String> {
        shard_addr(self.nodes.get(&n)?, shard)
    }

    pub fn shard_addrs(&self, s: &ShardDesc) -> Vec<String> {
        s.replicas
            .iter()
            .filter_map(|n| self.shard_addr(*n, s.id))
            .collect()
    }

    /// Record a split of `shard` at `at` into `new_shard` (idempotent).
    pub fn apply_split(&mut self, shard: u64, at: &[u8], new_shard: u64) {
        if self.get(new_shard).is_some() {
            return;
        }
        let Some(i) = self.shards.iter().position(|s| s.id == shard) else {
            return;
        };
        let parent = &mut self.shards[i];
        if !parent.contains(at) || at == parent.start.as_slice() {
            return;
        }
        let child = ShardDesc {
            id: new_shard,
            start: at.to_vec(),
            end: parent.end.clone(),
            replicas: parent.replicas.clone(),
        };
        parent.end = at.to_vec();
        self.shards.insert(i + 1, child);
        self.saw_id(new_shard);
        self.epoch += 1;
    }

    /// `right` (the shard starting at `left`'s end) was merged into `left`.
    pub fn apply_merge(&mut self, left: u64, right: u64) {
        let Some(r) = self.get(right).cloned() else {
            return;
        };
        if let Some(l) = self.shards.iter_mut().find(|s| s.id == left) {
            if l.end == r.start {
                l.end = r.end;
                self.shards.retain(|s| s.id != right);
                self.saw_id(right);
                self.epoch += 1;
            }
        }
    }

    /// Record that `shard`'s replica moved from node `from` to node `to`.
    pub fn move_replica(&mut self, shard: u64, from: NodeId, to: NodeId) {
        if let Some(s) = self.shards.iter_mut().find(|s| s.id == shard) {
            s.replicas.retain(|n| *n != from);
            if !s.replicas.contains(&to) {
                s.replicas.push(to);
                s.replicas.sort_unstable();
            }
            self.epoch += 1;
        }
    }

    /// Record `op` as done, with the transition the file-based admin makes
    /// for it (each is idempotent).
    pub fn apply_op(&mut self, op: &MapOp) {
        match op {
            MapOp::Split {
                shard,
                at,
                new_shard,
            } => self.apply_split(*shard, at, *new_shard),
            MapOp::Merge { left, right } => self.apply_merge(*left, *right),
            MapOp::Move { shard, from, to } => self.move_replica(*shard, *from, *to),
        }
    }

    /// Replicas per node, every known node included.
    pub fn replica_counts(&self) -> BTreeMap<NodeId, usize> {
        let mut c: BTreeMap<NodeId, usize> = self.nodes.keys().map(|n| (*n, 0)).collect();
        for s in &self.shards {
            for n in &s.replicas {
                *c.entry(*n).or_default() += 1;
            }
        }
        c
    }

    /// Replace or insert a descriptor learned from a `WrongShard` reply,
    /// trimming any shard it overlaps.
    pub fn learn(&mut self, d: ShardDesc) {
        self.saw_id(d.id);
        self.shards.retain(|s| s.id != d.id);
        let mut drop = Vec::new();
        for s in &mut self.shards {
            // Overlap on the right of s: cut s.
            if s.start < d.start && (s.end.is_empty() || s.end > d.start) {
                s.end = d.start.clone();
            }
            // Overlap on the left of s: cut s from the left, or drop it when
            // d covers it entirely (d open-ended, or s ends inside d).
            if s.start >= d.start && (d.end.is_empty() || s.start < d.end) {
                if d.end.is_empty() || (!s.end.is_empty() && s.end <= d.end) {
                    drop.push(s.id);
                } else {
                    s.start = d.end.clone();
                }
            }
        }
        for id in &drop {
            self.saw_id(*id);
        }
        self.shards.retain(|s| !drop.contains(&s.id));
        self.shards.push(d);
        self.shards.sort_by(|a, b| a.start.cmp(&b.start));
        self.epoch += 1;
    }
}

/// The shard id of the meta group, the Raft group that stores the shard
/// map (`super::meta`). Never handed out to a data shard: ids are
/// allocated upwards from 0 (`ShardMap::next_shard_id`), and a server
/// refuses a split or a hosting request that names this one.
///
/// The meta group does not follow the `base_port + shard` convention: its
/// replicas listen on addresses of their own, given explicitly, and
/// [`shard_addr`] returns the address it is given unchanged for it.
pub const META_SHARD: u64 = u64::MAX;

/// Node `base`'s replica of `shard`: `host:(port + shard)`, or `base`
/// itself for the meta group ([`META_SHARD`]). `None` for a base that is
/// not `host:port` or a port past the end of the range.
pub fn shard_addr(base: &str, shard: u64) -> Option<String> {
    if shard == META_SHARD {
        return Some(base.to_string());
    }
    let (host, port) = base.rsplit_once(':')?;
    let port: u64 = port.parse().ok()?;
    Some(format!("{host}:{}", port.checked_add(shard)?))
}

mod hex_bytes {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.iter().map(|b| format!("{b:02x}")).collect::<String>())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(serde::de::Error::custom))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes() -> BTreeMap<NodeId, String> {
        (1..=3)
            .map(|i| (i, format!("127.0.0.1:{}", 7000 + i * 100)))
            .collect()
    }

    #[test]
    fn split_and_locate() {
        let mut m = ShardMap::single(nodes());
        m.apply_split(0, b"m", 1);
        assert_eq!(m.shards.len(), 2);
        assert_eq!(m.locate(b"a").unwrap().id, 0);
        assert_eq!(m.locate(b"m").unwrap().id, 1);
        assert_eq!(m.locate(b"zzz").unwrap().id, 1);
        assert_eq!(m.shard_addr(2, 1).unwrap(), "127.0.0.1:7201");
        // Idempotent.
        m.apply_split(0, b"m", 1);
        assert_eq!(m.shards.len(), 2);
        m.apply_split(1, b"t", 2);
        assert_eq!(
            m.shards.iter().map(|s| s.id).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        let json = serde_json::to_string(&m).unwrap();
        assert_eq!(serde_json::from_str::<ShardMap>(&json).unwrap(), m);
    }

    #[test]
    fn the_meta_group_keeps_its_own_address_and_no_port_overflows() {
        assert_eq!(
            shard_addr("127.0.0.1:7100", META_SHARD).as_deref(),
            Some("127.0.0.1:7100")
        );
        assert_eq!(
            shard_addr("127.0.0.1:7100", 3).as_deref(),
            Some("127.0.0.1:7103")
        );
        assert_eq!(shard_addr("127.0.0.1:7100", u64::MAX - 1), None);
    }

    #[test]
    fn a_descriptor_with_the_largest_id_does_not_overflow_the_allocator() {
        let mut m = ShardMap::single(nodes());
        m.learn(ShardDesc {
            id: u64::MAX,
            start: b"m".to_vec(),
            end: vec![],
            replicas: vec![1],
        });
        assert_eq!(m.next_id, u64::MAX);
        assert_eq!(m.next_shard_id(), u64::MAX);
    }

    #[test]
    fn a_pending_op_round_trips_and_a_map_without_one_is_written_as_before() {
        let m = ShardMap::single(nodes());
        let json = serde_json::to_string(&m).unwrap();
        assert!(!json.contains("pending"), "{json}");
        // A file written before the field existed reads as "none pending".
        assert_eq!(serde_json::from_str::<ShardMap>(&json).unwrap(), m);
        for op in [
            MapOp::Split {
                shard: 0,
                at: b"m\x00".to_vec(),
                new_shard: 1,
            },
            MapOp::Merge { left: 0, right: 1 },
            MapOp::Move {
                shard: 1,
                from: 2,
                to: 4,
            },
        ] {
            let mut p = m.clone();
            p.pending = Some(op);
            let json = serde_json::to_string(&p).unwrap();
            assert_eq!(serde_json::from_str::<ShardMap>(&json).unwrap(), p);
        }
        let mut a = m.clone();
        a.apply_op(&MapOp::Split {
            shard: 0,
            at: b"m".to_vec(),
            new_shard: 1,
        });
        let mut b = m.clone();
        b.apply_split(0, b"m", 1);
        assert_eq!(a, b);
    }

    #[test]
    fn learn_trims_overlaps() {
        let mut m = ShardMap::single(nodes());
        m.learn(ShardDesc {
            id: 1,
            start: b"m".to_vec(),
            end: vec![],
            replicas: vec![1, 2, 3],
        });
        assert_eq!(m.shards[0].end, b"m".to_vec());
        assert_eq!(m.locate(b"q").unwrap().id, 1);
        m.learn(ShardDesc {
            id: 2,
            start: b"t".to_vec(),
            end: vec![],
            replicas: vec![1, 2, 3],
        });
        assert_eq!(m.shards.len(), 3);
        assert_eq!(m.shards[1].end, b"t".to_vec());
    }

    #[test]
    fn learn_drops_shards_a_merge_absorbed() {
        let mut m = ShardMap::single(nodes());
        m.apply_split(0, b"g", 1);
        m.apply_split(1, b"p", 2);
        // Shard 0 absorbed 1 (bounded merge): 1 disappears, 2 stays.
        m.learn(ShardDesc {
            id: 0,
            start: vec![],
            end: b"p".to_vec(),
            replicas: vec![1, 2, 3],
        });
        assert_eq!(
            m.shards.iter().map(|s| s.id).collect::<Vec<_>>(),
            vec![0, 2]
        );
        // Shard 0 absorbed 2 as well (open-ended): only 0 is left.
        m.learn(ShardDesc {
            id: 0,
            start: vec![],
            end: vec![],
            replicas: vec![1, 2, 3],
        });
        assert_eq!(m.shards.len(), 1);
        assert_eq!(m.locate(b"zzz").unwrap().id, 0);
        // A partial overlap still trims rather than drops.
        let mut m = ShardMap::single(nodes());
        m.apply_split(0, b"g", 1);
        m.learn(ShardDesc {
            id: 0,
            start: vec![],
            end: b"k".to_vec(),
            replicas: vec![1, 2, 3],
        });
        assert_eq!(m.locate(b"h").unwrap().id, 0);
        assert_eq!(m.locate(b"x").unwrap().id, 1);
        assert_eq!(m.get(1).unwrap().start, b"k".to_vec());
    }
}
