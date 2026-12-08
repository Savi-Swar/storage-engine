//! Range sharding end to end: three nodes, each hosting one server per
//! shard; a split goes through the shard's Raft log, the new shard's
//! servers come up on `base_port + id`, clients learn the new map from
//! `WrongShard` replies, scans cross shards, and everything survives a
//! restart or a replica that was down for the split.

use lsm::replicated::{Client, Node, NodeConfig, ShardMap, ShardedClient};
use lsm::Options;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

mod common;
use common::free_bases;

struct Cluster {
    dir: tempfile::TempDir,
    nodes: BTreeMap<u64, String>,
    running: BTreeMap<u64, Node>,
    snapshot_threshold: u64,
}

impl Cluster {
    fn start(n: usize, snapshot_threshold: u64) -> Cluster {
        let nodes = free_bases(n, 4);
        let mut c = Cluster {
            dir: tempfile::tempdir().unwrap(),
            nodes,
            running: BTreeMap::new(),
            snapshot_threshold,
        };
        for id in c.nodes.keys().copied().collect::<Vec<_>>() {
            c.start_node(id);
        }
        c
    }

    fn start_node(&mut self, id: u64) {
        let mut cfg = NodeConfig::new(
            id,
            self.dir.path().join(format!("n{id}")),
            self.nodes.clone(),
        );
        cfg.tick = Duration::from_millis(5);
        cfg.election_tick = 10;
        cfg.snapshot_threshold = self.snapshot_threshold;
        cfg.sync = false;
        cfg.db_options = Options::small_for_tests();
        cfg.request_timeout_ticks = 400;
        let node = Node::start(cfg).unwrap();
        self.running.insert(id, node);
    }

    fn stop(&mut self, id: u64) {
        self.running.remove(&id).unwrap().stop();
    }

    fn client(&self) -> ShardedClient {
        let mut c = ShardedClient::new(ShardMap::single(self.nodes.clone()));
        c.timeout = Duration::from_secs(20);
        c
    }

    fn shards_of(&self, id: u64) -> Vec<u64> {
        self.running[&id].shards()
    }

    fn wait_shards(&self, id: u64, want: &[u64]) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.shards_of(id) != want {
            assert!(
                Instant::now() < deadline,
                "node {id} shards {:?}, want {want:?}",
                self.shards_of(id)
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("k{i:04}").into_bytes()
}

fn val(i: usize, gen: u32) -> Vec<u8> {
    format!("v{i}-{gen}").into_bytes()
}

#[test]
fn split_routes_scans_and_survives_restart() {
    let mut cl = Cluster::start(3, 10_000);
    let mut c = cl.client();
    for i in 0..200 {
        c.put(&key(i), &val(i, 0)).unwrap();
    }

    // A second client built from the pre-split map stays stale on purpose.
    let mut stale = cl.client();
    assert_eq!(stale.get(&key(150)).unwrap(), Some(val(150, 0)));
    assert_eq!(stale.map().shards.len(), 1);

    let new_id = c.split(&key(100)).unwrap();
    assert_eq!(new_id, 1);
    assert_eq!(c.map().shards.len(), 2);
    assert_eq!(c.map().locate(&key(99)).unwrap().id, 0);
    assert_eq!(c.map().locate(&key(100)).unwrap().id, 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }

    // Every key is still readable, through the right shard.
    for i in 0..200 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(val(i, 0)), "key {i}");
    }
    // Writes land on both sides.
    for i in (0..200).step_by(7) {
        c.put(&key(i), &val(i, 1)).unwrap();
    }
    for i in (0..200).step_by(7) {
        assert_eq!(c.get(&key(i)).unwrap(), Some(val(i, 1)));
    }
    // The stale client is redirected and learns the new shard.
    assert_eq!(stale.get(&key(150)).unwrap(), Some(val(150, 0)));
    assert_eq!(stale.map().shards.len(), 2);
    stale.put(&key(199), b"late").unwrap();
    assert_eq!(c.get(&key(199)).unwrap(), Some(b"late".to_vec()));

    // A scan that crosses the split boundary is complete and ordered.
    let kvs = c.scan(b"", None, 1000).unwrap();
    assert_eq!(kvs.len(), 200);
    for (i, (k, _)) in kvs.iter().enumerate() {
        assert_eq!(k, &key(i));
    }
    let kvs = c.scan(&key(90), Some(&key(110)), 1000).unwrap();
    assert_eq!(kvs.len(), 20);
    assert_eq!(kvs[0].0, key(90));
    assert_eq!(kvs[19].0, key(109));
    let kvs = c.scan(&key(95), None, 8).unwrap();
    assert_eq!(kvs.len(), 8);

    // Split the upper half again; three shards in order.
    let id2 = c.split(&key(150)).unwrap();
    assert_eq!(id2, 2);
    let ids: Vec<u64> = c.map().shards.iter().map(|s| s.id).collect();
    assert_eq!(ids, vec![0, 1, 2]);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    assert_eq!(c.get(&key(175)).unwrap(), Some(val(175, 1)));
    // The stale client only knows two shards; the chain of WrongShard
    // replies gets it to the right one.
    assert_eq!(stale.get(&key(175)).unwrap(), Some(val(175, 1)));
    assert_eq!(stale.map().shards.len(), 3);
    assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 200);

    // Full restart: every node reopens all three shards, data intact.
    for id in 1..=3 {
        cl.stop(id);
    }
    for id in 1..=3 {
        cl.start_node(id);
        assert_eq!(cl.shards_of(id), vec![0, 1, 2]);
    }
    let mut c = cl.client();
    for i in 0..200 {
        let want = if i == 199 {
            b"late".to_vec()
        } else if i % 7 == 0 {
            val(i, 1)
        } else {
            val(i, 0)
        };
        assert_eq!(c.get(&key(i)).unwrap(), Some(want), "key {i} after restart");
    }
    assert_eq!(c.map().shards.len(), 3);
}

/// A split retried after a lost reply reaches the parent, which redirects
/// it to the child the split already made. The client picked that child's
/// id, so it reports the split done instead of asking the child to split at
/// its own start (`Rejected("split key equals shard start")`, CI run
/// 47376633611). A second client built from the same pre-split map picks
/// the same id, so it takes that path without losing a reply.
#[test]
fn split_redirected_to_its_own_child_returns_success() {
    let cl = Cluster::start(3, 10_000);
    let mut a = cl.client();
    let mut b = cl.client();
    for i in 0..50 {
        a.put(&key(i), &val(i, 0)).unwrap();
    }
    let id = a.split(&key(25)).unwrap();
    for n in 1..=3 {
        cl.wait_shards(n, &[0, 1]);
    }
    assert_eq!(b.map().shards.len(), 1, "b has not seen the split");
    assert_eq!(b.split(&key(25)).unwrap(), id);
    assert_eq!(b.map().locate(&key(25)).unwrap().id, id);
    assert_eq!(b.get(&key(30)).unwrap(), Some(val(30, 0)));
    b.put(&key(30), &val(30, 1)).unwrap();
    assert_eq!(a.get(&key(30)).unwrap(), Some(val(30, 1)));
}

#[test]
fn replica_down_during_split_bootstraps_child_from_snapshots() {
    // Small threshold so the parent compacts its log past the split and
    // the returning replica has to take a snapshot.
    let mut cl = Cluster::start(3, 40);
    let mut c = cl.client();
    for i in 0..50 {
        c.put(&key(i), &val(i, 0)).unwrap();
    }
    cl.stop(3);
    // Writes may need a leader re-election first; the client retries.
    c.split(&key(25)).unwrap();
    for i in 0..50 {
        c.put(&key(i), &val(i, 1)).unwrap();
    }
    for i in 50..100 {
        c.put(&key(i), &val(i, 0)).unwrap();
    }
    cl.start_node(3);
    cl.wait_shards(3, &[0, 1]);

    // Node 3's shard-1 replica started empty; its leader must have sent a
    // real snapshot. Read through node 3 alone (ReadIndex via the leader,
    // served from node 3's own engine).
    let addr1 = c.map().shard_addr(3, 1).unwrap();
    let mut via3 = Client::new(vec![addr1]);
    via3.timeout = Duration::from_secs(20);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match via3.get(&key(75)) {
            Ok(Some(v)) if v == val(75, 0) => break,
            other => {
                assert!(
                    Instant::now() < deadline,
                    "node 3 shard 1 never caught up: {other:?}"
                );
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
    for i in [25, 40, 49, 60, 99] {
        let want = if i < 50 { val(i, 1) } else { val(i, 0) };
        assert_eq!(via3.get(&key(i)).unwrap(), Some(want), "key {i} via node 3");
    }
    let addr0 = c.map().shard_addr(3, 0).unwrap();
    let mut via3_0 = Client::new(vec![addr0]);
    via3_0.timeout = Duration::from_secs(20);
    assert_eq!(via3_0.get(&key(10)).unwrap(), Some(val(10, 1)));

    // Now the two nodes that did the split go away; node 3 plus one of them
    // must still serve both shards from durable state.
    cl.stop(1);
    let mut c = cl.client();
    assert_eq!(c.get(&key(10)).unwrap(), Some(val(10, 1)));
    assert_eq!(c.get(&key(80)).unwrap(), Some(val(80, 0)));
    assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 100);
}
