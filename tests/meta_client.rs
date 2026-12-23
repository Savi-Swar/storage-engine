//! `ShardedClient::connect`: a client that fetches its shard map from the
//! meta group, and fetches it again when a shard's reply says the map is
//! stale (`docs/sharding.md`, "Meta group, PR 3").
//!
//! - a client whose map predates a split, a merge or a replica move gets
//!   the new map and its request succeeds, with one fetch, and later
//!   requests make none;
//! - with the meta group down, a client whose map is right is served, and
//!   one whose map is stale follows the shards' `WrongShard` replies;
//! - while a split or merge is pending (the map still lists the ranges
//!   from before it), requests on both sides succeed;
//! - the epoch of the client's map never goes down, whatever the meta
//!   group answers;
//! - scans and transactions cross a split the client had not heard of.

mod common;

use common::{free_bases, Cluster};
use lsm::replicated::{
    Admin, Client, ClientError, MapOp, MetaAdmin, RequestKind, ResponseBody, Resumed, Server,
    ServerConfig, ServerHandle, ShardMap, ShardedClient, META_SHARD,
};
use lsm::Options;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// A three-replica meta group in this process, which a test can stop,
/// start again, or replace with an empty one on the same addresses.
struct Meta {
    dir: tempfile::TempDir,
    addrs: BTreeMap<u64, String>,
    handles: Vec<ServerHandle>,
    /// Bumped by `wipe`: each generation has directories of its own.
    generation: u32,
    /// The cluster id its replicas check (0: unchecked).
    cluster: u64,
}

impl Meta {
    fn start() -> Meta {
        Meta::start_in(0)
    }

    fn start_in(cluster: u64) -> Meta {
        let mut m = Meta {
            dir: common::test_dir(),
            addrs: free_bases(3, 1),
            handles: Vec::new(),
            generation: 0,
            cluster,
        };
        m.start_all();
        m
    }

    fn start_all(&mut self) {
        for (id, addr) in &self.addrs {
            // The port may still be closing right after a stop.
            let deadline = Instant::now() + Duration::from_secs(10);
            let listener = loop {
                match TcpListener::bind(addr) {
                    Ok(l) => break l,
                    Err(_) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(20))
                    }
                    Err(e) => panic!("bind {addr}: {e}"),
                }
            };
            let dir = self
                .dir
                .path()
                .join(format!("gen{}-meta{id}", self.generation));
            let mut cfg = ServerConfig::new(*id, dir, listener, self.addrs.clone());
            cfg.shard = META_SHARD;
            cfg.tick = Duration::from_millis(5);
            cfg.election_tick = 10;
            cfg.sync = false;
            cfg.db_options = Options::small_for_tests();
            cfg.request_timeout_ticks = 400;
            cfg.cluster_id = self.cluster;
            self.handles.push(Server::start(cfg).unwrap());
        }
    }

    fn stop_all(&mut self) {
        for h in self.handles.drain(..) {
            h.stop();
        }
    }

    /// Replace the group with an empty one on the same addresses, as a
    /// meta group restored from nothing would be.
    fn wipe(&mut self) {
        self.stop_all();
        self.generation += 1;
        self.start_all();
    }

    fn list(&self) -> Vec<String> {
        self.addrs.values().cloned().collect()
    }

    fn admin(&self) -> MetaAdmin {
        let mut a = MetaAdmin::new(self.list(), 0);
        a.timeout = Duration::from_secs(20);
        a
    }

    /// A client of this meta group. `probe` is raised to the whole
    /// timeout, so that a shard slow to answer on a busy machine never
    /// causes a fetch and the tests can count fetches exactly; tests of
    /// the probe lower it again.
    fn connect(&self) -> ShardedClient {
        let mut c = ShardedClient::connect(self.list(), 0).expect("connect to the meta group");
        c.timeout = Duration::from_secs(20);
        c.probe = c.timeout;
        c
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("k{i:03}").into_bytes()
}

fn val(i: usize) -> Vec<u8> {
    format!("v{i}").into_bytes()
}

/// Three data nodes and a meta group holding their one-shard map.
fn start(reserve: u16) -> (Cluster, Meta, BTreeMap<u64, String>) {
    let nodes = free_bases(3, reserve);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let meta = Meta::start();
    meta.admin().init(nodes.clone()).expect("install the map");
    (cl, meta, nodes)
}

fn load(c: &mut ShardedClient, n: usize) {
    for i in 0..n {
        c.put(&key(i), &val(i)).unwrap();
    }
}

fn ranges(m: &ShardMap) -> Vec<(u64, Vec<u8>, Vec<u8>)> {
    m.shards
        .iter()
        .map(|s| (s.id, s.start.clone(), s.end.clone()))
        .collect()
}

fn rkv(args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_rkv"))
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "rkv {args:?}: {}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn connect_needs_a_map_and_a_meta_client_does_not_split() {
    // What `docs/sharding.md` says the knobs are unless set.
    let d = ShardedClient::new(ShardMap::single(BTreeMap::new()));
    assert_eq!(
        (d.probe, d.meta_timeout, d.meta_pause, d.meta_down_pause),
        (
            Duration::from_secs(2),
            Duration::from_secs(2),
            Duration::from_secs(1),
            Duration::from_secs(10)
        )
    );
    assert_eq!(
        lsm::replicated::client::META_CONNECT_TIMEOUT,
        Duration::from_secs(20)
    );
    // Nothing listens at these addresses: connect gives up, in its own
    // time (meanwhile the rest of this test runs).
    let nobody: Vec<String> = free_bases(3, 1).into_values().collect();
    let unanswered = std::thread::spawn(move || {
        let t = Instant::now();
        let r = ShardedClient::connect(nobody, 0).map(|_| ());
        (r, t.elapsed())
    });

    // A meta group of cluster 7 is not asked by a client of cluster 8.
    let seven = Meta::start_in(7);
    MetaAdmin::new(seven.list(), 7)
        .init(free_bases(3, 2))
        .unwrap();
    let c7 = ShardedClient::connect(seven.list(), 7).expect("the same cluster connects");
    assert_eq!((c7.cluster, c7.map().epoch), (7, 1));
    let list = seven.list();
    let foreign = std::thread::spawn(move || ShardedClient::connect(list, 8).map(|_| ()));

    let mut meta = Meta::start();
    let e = match ShardedClient::connect(meta.list(), 0) {
        Ok(_) => panic!("connected to a meta group with no map"),
        Err(e) => e.to_string(),
    };
    assert!(e.contains("holds no shard map yet"), "{e}");
    let out = Command::new(env!("CARGO_BIN_EXE_rkv"))
        .args(["get", "--meta", &meta.list().join(","), "k"])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "rkv get --meta with no map succeeded"
    );
    assert!(stderr.contains("holds no shard map yet"), "{stderr}");
    let nodes = free_bases(3, 2);
    meta.admin().init(nodes.clone()).unwrap();
    let mut c = meta.connect();
    assert_eq!(c.map(), &ShardMap::single(nodes));
    assert_eq!((c.map_stats.fetches, c.map_stats.adopted), (1, 1));
    // The split would take its id from this client's map and never reach
    // the meta group's: refused before anything is sent (no data node is
    // even running here).
    let e = c.split(b"m").unwrap_err().to_string();
    assert!(e.contains("rkv split --meta"), "{e}");
    meta.stop_all();

    let r = foreign.join().unwrap();
    assert!(matches!(r, Err(ClientError::WrongCluster(_))), "{r:?}");
    let (r, took) = unanswered.join().unwrap();
    assert!(matches!(r, Err(ClientError::Unavailable(_))), "{r:?}");
    assert!(
        took >= Duration::from_secs(19) && took < Duration::from_secs(60),
        "connect gave up after {took:?}"
    );
}

#[test]
fn a_stale_client_fetches_the_map_once_after_a_split() {
    let (cl, meta, _nodes) = start(6);
    let mut c = meta.connect();
    load(&mut c, 100);
    // A map that is right is never fetched again.
    assert_eq!(c.map_stats.fetches, 1);
    assert_eq!(c.map().epoch, 1);

    assert_eq!(meta.admin().split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let now = meta.admin().map().unwrap();
    assert_eq!(now.epoch, 3, "claim and record");

    // The left half is still where the client's map says: no reply calls
    // the map stale, so nothing is fetched.
    assert_eq!(c.get(&key(10)).unwrap(), Some(val(10)));
    assert_eq!((c.map_stats.fetches, c.map().epoch), (1, 1));
    // The right half moved: the parent's `WrongShard` makes one fetch.
    assert_eq!(c.get(&key(75)).unwrap(), Some(val(75)));
    assert_eq!(
        c.map_stats,
        lsm::replicated::MapStats {
            fetches: 2,
            adopted: 2,
            failed: 0,
            retired_hints: 0
        }
    );
    assert_eq!(c.map(), &now, "the client holds the meta group's map");
    // And none after it, on either side, reads or writes.
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(val(i)), "key {i}");
    }
    for i in (0..100).step_by(9) {
        c.put(&key(i), b"again").unwrap();
        assert_eq!(c.get(&key(i)).unwrap(), Some(b"again".to_vec()));
    }
    assert_eq!(c.map_stats.fetches, 2);
    drop(cl);
}

#[test]
fn a_stale_client_fetches_the_map_after_a_merge_without_waiting_out_its_timeout() {
    let (cl, meta, _nodes) = start(6);
    let mut admin = meta.admin();
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    // Connected with two shards in the map, and both used.
    let mut c = meta.connect();
    c.timeout = Duration::from_secs(60);
    c.probe = Duration::from_secs(1);
    load(&mut c, 100);
    assert_eq!((c.map().shards.len(), c.map().epoch), (2, 3));
    assert_eq!(c.map_stats.adopted, 1);
    // A second client whose probe is its whole (short) timeout.
    let mut slow = meta.connect();
    slow.timeout = Duration::from_secs(5);
    slow.probe = slow.timeout;
    assert_eq!(slow.get(&key(75)).unwrap(), Some(val(75)));

    assert_eq!(admin.merge(0).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0]);
    }
    let now = admin.map().unwrap();
    assert_eq!((now.shards.len(), now.epoch), (1, 5));

    // The right shard is gone: nothing answers at its addresses. After
    // `probe` the client asks the meta group, and is routed by its map.
    let t = Instant::now();
    assert_eq!(c.get(&key(75)).unwrap(), Some(val(75)));
    let took = t.elapsed();
    assert!(
        took < Duration::from_secs(30),
        "took {took:?}: the client waited out its 60 s timeout instead of asking after its probe"
    );
    assert_eq!(c.map(), &now);
    assert_eq!(c.map_stats.adopted, 2);
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(val(i)), "key {i}");
    }
    c.put(&key(75), b"after").unwrap();
    assert_eq!(c.map_stats.adopted, 2);

    // `slow` has used up its timeout on the dead shard by the time it
    // asks. Adopting a newer map counts as progress, as learning from a
    // reply does, so the request is routed again instead of failing.
    let t = Instant::now();
    assert_eq!(slow.get(&key(75)).unwrap(), Some(b"after".to_vec()));
    assert!(t.elapsed() >= Duration::from_secs(4), "{:?}", t.elapsed());
    assert_eq!(slow.map(), &now);
    drop(cl);
}

#[test]
fn a_stale_client_fetches_the_map_after_a_shards_replicas_all_moved() {
    // Six nodes; shard 1 moves from nodes 1-3 to nodes 4-6, so none of
    // the addresses an older map lists for it answers, and the addresses
    // its parent's `WrongShard` names (the parent's own members') do not
    // either. Only the meta group's map says where it is.
    let all = free_bases(6, 6);
    let three: BTreeMap<u64, String> = all
        .iter()
        .filter(|(id, _)| **id <= 3)
        .map(|(k, v)| (*k, v.clone()))
        .collect();
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, three.clone(), false);
    }
    for id in 4..=6 {
        cl.start_node(id, all.clone(), true);
    }
    let meta = Meta::start();
    let mut admin = meta.admin();
    admin.init(three).unwrap();
    for id in 4..=6 {
        admin.add_node(id, &all[&id]).unwrap();
    }
    // `early` connects before the split, `mid` after it and before the moves.
    let mut early = meta.connect();
    load(&mut early, 100);
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let mut mid = meta.connect();
    mid.timeout = Duration::from_secs(60);
    mid.probe = Duration::from_secs(1);
    assert_eq!(mid.get(&key(75)).unwrap(), Some(val(75)));
    assert_eq!(mid.map().get(1).unwrap().replicas, vec![1, 2, 3]);

    for (from, to) in [(1, 4), (2, 5), (3, 6)] {
        admin.move_replica(1, from, to).unwrap();
    }
    for id in 1..=3 {
        cl.wait_shards(id, &[0]);
    }
    let now = admin.map().unwrap();
    assert_eq!(now.get(1).unwrap().replicas, vec![4, 5, 6]);

    // `mid` asks the addresses it has for shard 1: all gone. After `probe`
    // it fetches the map and finds the shard on nodes 4-6.
    let t = Instant::now();
    assert_eq!(mid.get(&key(75)).unwrap(), Some(val(75)));
    let took = t.elapsed();
    assert!(
        took < Duration::from_secs(30),
        "took {took:?}: waited out the timeout"
    );
    assert_eq!(mid.map(), &now);
    assert_eq!(mid.map_stats.adopted, 2);
    mid.put(&key(80), b"moved").unwrap();

    // `early` asks shard 0, whose `WrongShard` names shard 1 at shard 0's
    // members (nodes 1-3). The fetched map lists shard 1 with that range
    // and its real replicas, and is what the client goes by.
    assert_eq!(early.get(&key(80)).unwrap(), Some(b"moved".to_vec()));
    assert_eq!(early.map(), &now);
    assert_eq!((early.map_stats.fetches, early.map_stats.adopted), (2, 2));
    drop(cl);
}

#[test]
fn with_the_meta_group_down_a_right_map_serves_and_a_stale_one_follows_wrong_shard() {
    let (cl, mut meta, _nodes) = start(6);
    let mut stale = meta.connect();
    stale.meta_timeout = Duration::from_secs(1);
    stale.meta_down_pause = Duration::from_secs(600);
    load(&mut stale, 100);
    assert_eq!(meta.admin().split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let mut fresh = meta.connect();
    let map = fresh.map().clone();
    assert_eq!(map.shards.len(), 2);

    meta.stop_all();

    // A cached map that is right: every read and write goes through, and
    // the meta group is never asked.
    for i in 0..100 {
        assert_eq!(fresh.get(&key(i)).unwrap(), Some(val(i)), "key {i}");
    }
    for i in (0..100).step_by(7) {
        fresh.put(&key(i), b"down").unwrap();
    }
    assert_eq!(fresh.scan(b"", None, 1000).unwrap().len(), 100);
    assert_eq!(fresh.map_stats.fetches, 1);

    // A stale map: the parent's `WrongShard` is followed as before. One
    // fetch is tried and fails; it does not fail the request.
    assert_eq!(stale.map().shards.len(), 1);
    let t = Instant::now();
    assert_eq!(stale.get(&key(77)).unwrap(), Some(b"down".to_vec()));
    let took = t.elapsed();
    assert!(
        took < Duration::from_secs(10),
        "took {took:?}: the request waited for the meta group beyond meta_timeout (1 s)"
    );
    assert_eq!(
        (stale.map_stats.fetches, stale.map_stats.failed),
        (2, 1),
        "one fetch tried, unanswered"
    );
    assert_eq!(ranges(stale.map()), ranges(&map));
    assert_eq!(stale.map().epoch, 1, "a hint is not a newer map");
    stale.put(&key(78), b"still").unwrap();

    // A second split, made on the cluster with the meta group still down:
    // the stale client follows that one too, and does not try the meta
    // group again so soon after it went unanswered.
    let mut direct = Admin::new(map.clone());
    assert_eq!(direct.split(&key(90)).unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    // (A short probe from here on, for the merge below. It cannot cause
    // a fetch: the meta group is not asked again for meta_down_pause.)
    stale.probe = Duration::from_secs(1);
    assert_eq!(stale.get(&key(95)).unwrap(), Some(val(95)));
    assert_eq!(stale.map().shards.len(), 3);
    assert_eq!(
        (stale.map_stats.fetches, stale.map_stats.failed),
        (2, 1),
        "asked again within meta_down_pause"
    );
    assert_eq!(stale.scan(b"", None, 1000).unwrap().len(), 100);

    // And a merge, the meta group still down: shard 2 is gone, and its
    // left neighbour describes the range it took over (`Describe`).
    assert_eq!(direct.merge(1).unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    assert_eq!(stale.get(&key(95)).unwrap(), Some(val(95)));
    assert_eq!(ranges(stale.map()), ranges(&map));
    assert_eq!((stale.map_stats.fetches, stale.map_stats.failed), (2, 1));
    drop(cl);
}

#[test]
fn requests_succeed_on_both_sides_of_a_pending_split() {
    let (cl, meta, _nodes) = start(6);
    let mut before = meta.connect();
    load(&mut before, 100);

    // An admin claims the split in the map, carries it out on the cluster,
    // and stops before recording it: the map keeps the one-shard layout
    // and names the split as pending.
    let mut boss = meta.admin();
    let op = MapOp::Split {
        shard: 0,
        at: key(50),
        new_shard: 1,
    };
    let mut claimed = boss.map().unwrap();
    claimed.pending = Some(op.clone());
    claimed.epoch = 2;
    boss.meta.cas(1, &claimed).unwrap();
    Admin::new(claimed.clone())
        .split_at(0, &key(50), 1)
        .unwrap();
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let split: Vec<(u64, Vec<u8>, Vec<u8>)> = vec![(0, vec![], key(50)), (1, key(50), vec![])];

    // A client from before the claim: the left side needs nothing. On the
    // right side it fetches (the map is newer, epoch 2) and finds the old
    // ranges, so the parent's reply is what it goes by.
    assert_eq!(before.get(&key(25)).unwrap(), Some(val(25)));
    assert_eq!(before.map_stats.fetches, 1);
    assert_eq!(before.get(&key(75)).unwrap(), Some(val(75)));
    assert_eq!((before.map_stats.fetches, before.map_stats.adopted), (2, 2));
    assert_eq!(before.map().epoch, 2);
    assert_eq!(before.map().pending, Some(op.clone()));
    assert_eq!(ranges(before.map()), split);

    // A client that connects while it is pending is handed the old ranges.
    // Its fetch brings the same map, and it too goes by the reply.
    let mut during = meta.connect();
    assert_eq!(ranges(during.map()), vec![(0, vec![], vec![])]);
    during.put(&key(25), b"left").unwrap();
    assert_eq!(during.map_stats.fetches, 1);
    during.put(&key(75), b"right").unwrap();
    assert_eq!(
        (during.map_stats.fetches, during.map_stats.adopted),
        (2, 1),
        "one fetch, of a map no newer"
    );
    assert_eq!(ranges(during.map()), split);
    assert_eq!(during.map().epoch, 2);

    // Both keep working on both sides without asking again.
    for c in [&mut before, &mut during] {
        assert_eq!(c.get(&key(25)).unwrap(), Some(b"left".to_vec()));
        assert_eq!(c.get(&key(75)).unwrap(), Some(b"right".to_vec()));
        c.put(&key(60), b"x").unwrap();
        c.put(&key(40), b"y").unwrap();
        assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 100);
        assert_eq!(c.map_stats.fetches, 2);
    }

    // The CLI's data commands, each a fresh client, while it is pending.
    let m = meta.list().join(",");
    assert_eq!(rkv(&["get", "--meta", &m, "k075"]).trim(), "right");
    assert_eq!(rkv(&["get", "--meta", &m, "k025"]).trim(), "left");
    rkv(&["put", "--meta", &m, "k076", "cli"]);
    assert_eq!(before.get(&key(76)).unwrap(), Some(b"cli".to_vec()));
    rkv(&["del", "--meta", &m, "k076"]);
    assert_eq!(before.get(&key(76)).unwrap(), None);
    assert_eq!(
        rkv(&["scan", "--meta", &m, "--limit", "1000"])
            .lines()
            .count(),
        99
    );

    // Recorded at last (epoch 3). Nothing tells the clients, and nothing
    // needs to: their maps route every key to the shard that owns it.
    assert_eq!(boss.resume(false).unwrap(), Resumed::Finished(op));
    assert_eq!(boss.map().unwrap().epoch, 3);
    assert_eq!(before.get(&key(75)).unwrap(), Some(b"right".to_vec()));
    assert_eq!((before.map_stats.fetches, before.map().epoch), (2, 2));
    drop(cl);
}

#[test]
fn requests_succeed_on_both_sides_of_a_pending_merge() {
    let (cl, meta, _nodes) = start(6);
    let mut boss = meta.admin();
    assert_eq!(boss.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let mut c = meta.connect();
    c.probe = Duration::from_secs(1);
    load(&mut c, 100);
    assert_eq!((c.map().shards.len(), c.map().epoch), (2, 3));

    // Claimed, merged on the cluster, not recorded: the map still lists
    // shard 1, which no longer exists.
    let op = MapOp::Merge { left: 0, right: 1 };
    let mut claimed = boss.map().unwrap();
    claimed.pending = Some(op.clone());
    claimed.epoch = 4;
    boss.meta.cas(3, &claimed).unwrap();
    assert_eq!(Admin::new(claimed.clone()).merge(0).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0]);
    }

    assert_eq!(c.get(&key(25)).unwrap(), Some(val(25)));
    assert_eq!(c.map_stats.fetches, 1);
    // Shard 1 does not answer. The fetched map (epoch 4) still lists it,
    // so the client asks the left neighbour to describe itself, as a map
    // file's client does, and learns that it took the range over.
    assert_eq!(c.get(&key(75)).unwrap(), Some(val(75)));
    assert_eq!(c.map().epoch, 4);
    assert_eq!(c.map_stats.adopted, 2);
    assert_eq!(ranges(c.map()), vec![(0, vec![], vec![])]);
    c.put(&key(75), b"merged").unwrap();
    c.put(&key(25), b"merged").unwrap();
    assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 100);

    assert_eq!(boss.resume(false).unwrap(), Resumed::Finished(op));
    assert_eq!(boss.map().unwrap().epoch, 5);
    assert_eq!(c.get(&key(75)).unwrap(), Some(b"merged".to_vec()));
    drop(cl);
}

#[test]
fn the_clients_epoch_never_goes_down() {
    let (cl, mut meta, nodes) = start(8);
    let mut c = meta.connect();
    c.meta_pause = Duration::ZERO;
    load(&mut c, 100);
    let mut epochs = vec![c.map().epoch];
    assert_eq!(meta.admin().split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    assert_eq!(c.get(&key(75)).unwrap(), Some(val(75)));
    epochs.push(c.map().epoch);
    assert_eq!(epochs, vec![1, 3]);
    let mut truth = Admin::new(c.map().clone());

    // The meta group is replaced by an empty one holding another map at
    // epoch 1: other nodes, one shard. (A meta group restored from an old
    // copy would look like this.) Then a split on the cluster, so the
    // client is told its map is stale and asks.
    meta.wipe();
    let elsewhere = free_bases(3, 1);
    let mut admin = meta.admin();
    admin.init(elsewhere.clone()).unwrap();
    assert_eq!(truth.split(&key(75)).unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    assert_eq!(c.get(&key(80)).unwrap(), Some(val(80)));
    epochs.push(c.map().epoch);
    assert_eq!(c.map_stats.fetches, 3, "the stale map was asked about");
    assert_eq!(c.map_stats.adopted, 2, "an older map was adopted");
    assert_eq!(c.map().nodes, nodes);
    assert_eq!(ranges(c.map()), ranges(&truth.map));

    // The same epoch as the client's, and still the other map: not
    // adopted either.
    let mut same = ShardMap::single(elsewhere.clone());
    same.epoch = 3;
    admin.meta.cas(1, &same).unwrap();
    assert_eq!(truth.split(&key(90)).unwrap(), 3);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2, 3]);
    }
    assert_eq!(c.get(&key(95)).unwrap(), Some(val(95)));
    epochs.push(c.map().epoch);
    assert_eq!((c.map_stats.fetches, c.map_stats.adopted), (4, 2));
    assert_eq!(c.map().nodes, nodes);
    assert_eq!(c.get(&key(10)).unwrap(), Some(val(10)));

    // A higher epoch is adopted: the cluster's real layout, as of now.
    let mut newer = truth.map.clone();
    newer.epoch = 4;
    admin.meta.cas(3, &newer).unwrap();
    assert_eq!(truth.split(&key(20)).unwrap(), 4);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2, 3, 4]);
    }
    assert_eq!(c.get(&key(30)).unwrap(), Some(val(30)));
    epochs.push(c.map().epoch);
    assert_eq!((c.map_stats.fetches, c.map_stats.adopted), (5, 3));
    assert_eq!(epochs, vec![1, 3, 3, 3, 4]);
    // Shard 4 came from the reply, on top of the adopted map.
    assert_eq!(ranges(c.map()), ranges(&truth.map));
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(val(i)), "key {i}");
    }
    assert_eq!(c.map_stats.fetches, 5);
    drop(cl);
}

#[test]
fn a_frozen_shard_whose_neighbour_serves_its_range_is_found_through_describe() {
    let (cl, meta, _nodes) = start(6);
    let mut admin = meta.admin();
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let mut c = meta.connect();
    load(&mut c, 100);

    // A merge by hand up to its last step but one: shard 0 serves the
    // whole range, shard 1 is frozen and not yet retired, and the meta
    // group's map, which nobody told, still lists both.
    let map = admin.map().unwrap();
    let mut left = Client::new(map.shard_addrs(map.get(0).unwrap()));
    let mut right = Client::new(map.shard_addrs(map.get(1).unwrap()));
    left.timeout = Duration::from_secs(20);
    right.timeout = Duration::from_secs(20);
    let ok = ResponseBody::Ok;
    assert_eq!(right.call(RequestKind::Freeze { into: 0 }).unwrap(), ok);
    let begin = RequestKind::MergeBegin {
        right: 1,
        end: Vec::new(),
    };
    assert_eq!(left.call(begin).unwrap(), ok);
    let export = RequestKind::Export {
        start: key(50),
        end: Vec::new(),
        limit: 1000,
    };
    let ResponseBody::Kvs(rows) = right.call(export).unwrap() else {
        panic!("export");
    };
    assert_eq!(rows.len(), 50);
    assert_eq!(left.call(RequestKind::Ingest { kvs: rows }).unwrap(), ok);
    assert_eq!(left.call(RequestKind::MergeEnd { right: 1 }).unwrap(), ok);

    // Shard 1 says `Frozen`; the fetch brings nothing newer; the left
    // neighbour's `Describe` does, and the request is answered there.
    assert_eq!(c.get(&key(75)).unwrap(), Some(val(75)));
    assert_eq!((c.map_stats.fetches, c.map_stats.adopted), (2, 1));
    assert_eq!(ranges(c.map()), vec![(0, Vec::new(), Vec::new())]);
    assert_eq!(c.map().epoch, map.epoch);
    assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 100);
    assert_eq!(c.map_stats.fetches, 2);
    drop(cl);
}

#[test]
fn a_shard_that_keeps_saying_frozen_does_not_make_a_fetch_per_retry() {
    let (cl, meta, _nodes) = start(6);
    let mut admin = meta.admin();
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let mut c = meta.connect();
    c.timeout = Duration::from_secs(4);
    c.probe = c.timeout;
    load(&mut c, 100);
    assert_eq!(c.map_stats.fetches, 1);

    // The first step of a merge, by hand: shard 1 answers every request
    // `Frozen` from here on, and the map (rightly) still lists it.
    let map = admin.map().unwrap();
    let mut right = Client::new(map.shard_addrs(map.get(1).unwrap()));
    right.timeout = Duration::from_secs(20);
    assert_eq!(
        right.call(RequestKind::Freeze { into: 0 }).unwrap(),
        ResponseBody::Ok
    );

    // The request retries until its deadline and then fails: the loop is
    // bounded. Each retry is a reason to ask the meta group, but a fetch
    // that brought no newer map is not repeated for `meta_pause` (1 s).
    let t = Instant::now();
    let e = c.get(&key(75)).unwrap_err();
    let took = t.elapsed();
    assert!(matches!(e, ClientError::Unavailable(_)), "{e}");
    assert!(
        took >= Duration::from_secs(3) && took < Duration::from_secs(20),
        "took {took:?} with a 4 s timeout"
    );
    let asked = c.map_stats.fetches - 1;
    assert!(
        (1..=8).contains(&asked),
        "{asked} fetches in {took:?}: about one a second expected"
    );
    assert_eq!(c.map_stats.adopted, 1);
    // The left side is served meanwhile.
    assert_eq!(c.get(&key(25)).unwrap(), Some(val(25)));

    // The merge runs to its end and is recorded; the client finds the
    // range again.
    assert_eq!(admin.merge(0).unwrap(), 1);
    c.timeout = Duration::from_secs(20);
    assert_eq!(c.get(&key(75)).unwrap(), Some(val(75)));
    assert_eq!(c.map(), &admin.map().unwrap());
    drop(cl);
}

#[test]
fn a_shard_without_a_quorum_for_longer_than_the_probe_is_tried_until_it_answers() {
    let (mut cl, meta, _nodes) = start(4);
    let mut c = meta.connect();
    c.timeout = Duration::from_secs(60);
    c.probe = Duration::from_millis(500);
    c.meta_pause = Duration::from_millis(200);
    load(&mut c, 10);
    assert_eq!(c.map_stats.fetches, 1);

    // Fetches this client starts (only this test sets the hook).
    static FETCHES: AtomicU64 = AtomicU64::new(0);
    c.on_fetch = Some(|| {
        FETCHES.fetch_add(1, Ordering::SeqCst);
    });
    cl.stop(2);
    cl.stop(3);
    let writer = std::thread::spawn(move || {
        let r = c.put(&key(5), b"late");
        (r, c)
    });
    // Until the silent shard has sent the writer back to the meta group
    // twice (a probe, 500 ms, each), so it kept trying the same shard after
    // the first answer said nothing moved. A fixed 3 s sleep assumed so.
    let deadline = Instant::now() + Duration::from_secs(30);
    while FETCHES.load(Ordering::SeqCst) < 2 {
        assert!(
            !writer.is_finished(),
            "the write ended, done or given up, after {} fetches while the shard had no quorum",
            FETCHES.load(Ordering::SeqCst)
        );
        assert!(
            Instant::now() < deadline,
            "the writer asked the meta group {} times in 30 s",
            FETCHES.load(Ordering::SeqCst)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !writer.is_finished(),
        "the write ended, done or given up, while the shard had no quorum"
    );
    cl.restart(2);
    cl.restart(3);
    let (r, mut c) = writer.join().unwrap();
    // The map was right all along: the meta group said so each time it
    // was asked, and the client kept trying the same shard.
    r.expect("the write goes through once the quorum is back");
    assert!(c.map_stats.fetches >= 3, "{:?}", c.map_stats);
    assert_eq!((c.map_stats.adopted, c.map().epoch), (1, 1));
    assert_eq!(c.get(&key(5)).unwrap(), Some(b"late".to_vec()));

    // And not for ever: with every node down the request fails once the
    // client's own timeout is up.
    for id in 1..=3 {
        cl.stop(id);
    }
    c.timeout = Duration::from_secs(3);
    let t = Instant::now();
    let e = c.get(&key(5)).unwrap_err();
    let took = t.elapsed();
    assert!(matches!(e, ClientError::Unavailable(_)), "{e}");
    // At its timeout, give or take one probe (500 ms here) and one map
    // fetch (`meta_timeout`, 2 s): a request that ran to twice its timeout
    // fails here.
    eprintln!("all nodes down: failed after {took:?} with a 3 s timeout");
    assert!(
        took >= Duration::from_secs(2) && took < Duration::from_millis(5_500),
        "took {took:?} with a 3 s timeout"
    );
    drop(cl);
}

#[test]
fn a_scan_and_a_transaction_cross_a_split_the_client_had_not_heard_of() {
    let (cl, meta, _nodes) = start(6);
    let mut c = meta.connect();
    load(&mut c, 100);
    let num =
        |v: Option<Vec<u8>>| -> i64 { String::from_utf8(v.unwrap()).unwrap().parse().unwrap() };
    // Five accounts of 100 each, spread over the ranges split below.
    let acct = |i: usize| format!("k{i:03}/acct").into_bytes();
    let accounts = [10usize, 51, 60, 70, 80];
    let total = |c: &mut ShardedClient| -> i64 {
        let t = c.begin().unwrap();
        accounts
            .iter()
            .map(|i| num(c.txn_get(&t, &acct(*i)).unwrap()))
            .sum()
    };

    // A scan over the whole key space through the one-shard map.
    let mut admin = meta.admin();
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let rows = c.scan(b"", None, 1000).unwrap();
    assert_eq!(rows.len(), 100, "the scan stopped at the split");
    assert_eq!(
        rows.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
        (0..100).map(key).collect::<Vec<_>>()
    );
    assert_eq!((c.map_stats.fetches, c.map().epoch), (2, 3));
    let mut t = c.begin().unwrap();
    for i in accounts {
        t.put(&acct(i), b"100");
    }
    c.commit(t).unwrap();

    // A transfer between a key that stays in shard 1, one that a second
    // split moves to shard 2 and one in shard 0, through the two-shard map.
    assert_eq!(admin.split(&key(75)).unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    let (a, b, z) = (acct(60), acct(80), acct(10));
    let mut t = c.begin().unwrap();
    let got = c
        .txn_get_many(&t, &[a.clone(), b.clone(), z.clone()])
        .unwrap();
    let (va, vb, vz) = (
        num(got[0].clone()),
        num(got[1].clone()),
        num(got[2].clone()),
    );
    assert_eq!((va, vb, vz), (100, 100, 100));
    t.put(&a, (va - 30).to_string().as_bytes());
    t.put(&b, (vb + 20).to_string().as_bytes());
    t.put(&z, (vz + 10).to_string().as_bytes());
    c.commit(t).expect("commit across the split");
    assert_eq!(c.map(), &admin.map().unwrap());
    assert_eq!(c.map_stats.adopted, 3);

    // Read back through a client that never saw the old maps.
    let mut fresh = meta.connect();
    assert_eq!(fresh.map().shards.len(), 3);
    let t = fresh.begin().unwrap();
    assert_eq!(num(fresh.txn_get(&t, &a).unwrap()), 70);
    assert_eq!(num(fresh.txn_get(&t, &b).unwrap()), 120);
    assert_eq!(num(fresh.txn_get(&t, &z).unwrap()), 110);
    assert_eq!(total(&mut fresh), 500);
    assert_eq!(fresh.map_stats.fetches, 1);

    // And a commit whose keys a split parts after they were read: both in
    // shard 1 when the transaction began, one in shard 3 when it commits.
    let (p, q) = (acct(51), acct(70));
    let mut t = c.begin().unwrap();
    let vp = num(c.txn_get(&t, &p).unwrap());
    let vq = num(c.txn_get(&t, &q).unwrap());
    assert_eq!(admin.split(&key(65)).unwrap(), 3);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2, 3]);
    }
    t.put(&p, (vp - 5).to_string().as_bytes());
    t.put(&q, (vq + 5).to_string().as_bytes());
    let t0 = Instant::now();
    c.commit(t).expect("commit whose keys a split parted");
    let took = t0.elapsed();
    // The batch is given up at once for one request per key, not sent
    // until the timeout runs out (tests/txn.rs has the map-file case).
    assert!(
        took < Duration::from_secs(10),
        "the commit took {took:?} with a 20 s timeout"
    );
    let t = fresh.begin().unwrap();
    assert_eq!(num(fresh.txn_get(&t, &p).unwrap()), 95);
    assert_eq!(num(fresh.txn_get(&t, &q).unwrap()), 105);
    assert_eq!(total(&mut fresh), 500);
    assert_eq!(c.map(), &admin.map().unwrap());
    drop(cl);
}

#[test]
fn a_batch_read_survives_its_shard_leaving_the_map_under_it() {
    // Three shards. A client groups a batch read by shard, and the first
    // group's reply makes it fetch a map in which the second group's
    // shard no longer exists (merged away): that group is read key by
    // key through the new map.
    let (cl, meta, _nodes) = start(8);
    let mut admin = meta.admin();
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    assert_eq!(admin.split(&key(75)).unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    let acct = |i: usize| format!("k{i:03}/acct").into_bytes();
    let keys: Vec<Vec<u8>> = [10usize, 30, 80, 90].iter().map(|i| acct(*i)).collect();
    // Rows for the two keys of shard 0 only: the other two are read as
    // absent. (Shard 2 holds no transactional row, because a merge cannot
    // copy one yet: `Ingest` refuses its key.)
    let mut seed = meta.connect();
    let mut t = seed.begin().unwrap();
    for k in &keys[..2] {
        t.put(k, b"v");
    }
    seed.commit(t).unwrap();

    // Never talks to shard 2 before the map changes.
    let mut c = meta.connect();
    assert_eq!(c.map().shards.len(), 3);
    assert_eq!(admin.merge(1).unwrap(), 2);
    assert_eq!(admin.split(&key(20)).unwrap(), 3);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 3]);
    }
    let now = admin.map().unwrap();
    assert_eq!(
        ranges(&now),
        vec![
            (0, vec![], key(20)),
            (3, key(20), key(50)),
            (1, key(50), vec![])
        ]
    );

    // Grouped by the old map: [k010, k030] for shard 0, [k080, k090] for
    // shard 2. Shard 0 answers `WrongShard` for k030.
    let t = c.begin().unwrap();
    assert_eq!(
        c.txn_get_many(&t, &keys).unwrap(),
        vec![Some(b"v".to_vec()), Some(b"v".to_vec()), None, None]
    );
    assert_eq!(c.map(), &now);
    assert_eq!((c.map_stats.fetches, c.map_stats.adopted), (2, 2));
    drop(cl);
}

/// A follower that has not applied a merge yet still describes the
/// merged-away shard: as the split's parent it names its old child for a
/// key past its own (pre-merge) end. A client that fetched the merged map
/// must not take that shard back (results/2026-12-19-stale-descriptor:
/// before the fix it did, and every request for the absorbed range failed
/// while the follower lagged).
#[test]
fn a_follower_lagging_a_merge_does_not_bring_back_the_merged_away_shard() {
    use lsm::replicated::shard::shard_addr;
    let (cl, meta, nodes) = start(6);
    let mut admin = meta.admin();
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let mut w = meta.connect();
    load(&mut w, 100);

    // Shard 0's leader (which `is_leader` reports only once caught up) is not node 1.
    let status = |n: u64| {
        let mut c = Client::new(vec![shard_addr(&nodes[&n], 0).unwrap()]);
        c.timeout = Duration::from_secs(2);
        match c.call(RequestKind::Status) {
            Ok(ResponseBody::Status(s)) => Some(*s),
            _ => None,
        }
    };
    // Node 1 must not lead shard 0 while it holds its applies: a held
    // leader applies nothing, so the merge and every read below would time
    // out. `hold_apply` leaves it electable, and a loaded runner holds
    // elections (PR 184's CI run 51352764504: node 1 won shard 0 at term 5
    // mid-merge, and the merge timed out on it). While held, node 1
    // exchanges no Raft message with nodes 2 and 3 on shard 0 (the chaos
    // partition drops both directions), so it can win no vote and receives
    // no appends; it still answers clients from its frozen pre-merge
    // state. With no pre-vote, its term rises while cut off, so lifting
    // the partition can force one more election before it catches up.
    let partition = |to: Vec<u64>| {
        let mut c = Client::new(vec![shard_addr(&nodes[&1], 0).unwrap()]);
        c.timeout = Duration::from_secs(2);
        c.chaos(to, 0).unwrap();
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let l = (1..=3).filter_map(status).find(|s| s.is_leader);
        match l {
            Some(s) if s.id != 1 => {
                partition(vec![2, 3]);
                // The lead may have moved to node 1 in between.
                let l = (1..=3).filter_map(status).find(|s| s.is_leader);
                if l.is_some_and(|s| s.id != 1) {
                    break;
                }
                partition(vec![]);
            }
            Some(s) => {
                let mut c = Client::new(vec![shard_addr(&nodes[&s.id], 0).unwrap()]);
                c.timeout = Duration::from_secs(2);
                let _ = c.call(RequestKind::TransferLeader { to: 2 });
            }
            None => {}
        }
        assert!(Instant::now() < deadline, "node 1 kept shard 0's lead");
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(cl.running[&1].hold_apply(0, true));
    // A client connected before the merge: its first map lists shard 1.
    let mut early = meta.connect();
    early.timeout = Duration::from_secs(10);
    early.probe = Duration::from_secs(1);
    assert_eq!(early.get(&key(75)).unwrap(), Some(val(75)));

    assert_eq!(admin.merge(0).unwrap(), 1);
    for id in 2..=3 {
        cl.wait_shards(id, &[0]);
    }
    let now = admin.map().unwrap();
    println!(
        "P1 meta map after merge: epoch {} ranges {:?}",
        now.epoch,
        ranges(&now)
    );

    let mut c = meta.connect();
    c.timeout = Duration::from_secs(10);
    println!(
        "P1 client map at connect: epoch {} ranges {:?}",
        c.map().epoch,
        ranges(c.map())
    );
    let t = Instant::now();
    let got = c.get(&key(75));
    println!(
        "P1 get(k075) while node 1 holds: {:?} in {:?}; map after: epoch {} ranges {:?}; adopted {}",
        got.as_ref().map(|v| v.as_ref().map(|b| String::from_utf8_lossy(b).into_owned())),
        t.elapsed(),
        c.map().epoch,
        ranges(c.map()),
        c.map_stats.adopted
    );
    assert_eq!(got.unwrap(), Some(val(75)));
    assert!(c.map_stats.retired_hints >= 1, "{:?}", c.map_stats);
    let regressed = c.map().shards.len() != now.shards.len()
        || c.map()
            .shards
            .iter()
            .zip(&now.shards)
            .any(|(a, b)| (&a.start, &a.end) != (&b.start, &b.end));
    println!("P1 regressed: {regressed}");
    assert!(!regressed, "{:?}", ranges(c.map()));
    let t = Instant::now();
    let scan = c.scan(&key(0), None, 1000);
    println!(
        "P1 scan(k000..) while node 1 holds: {} in {:?}",
        match &scan {
            Ok(rows) => format!("ok, {} rows", rows.len()),
            Err(e) => format!("error: {e}"),
        },
        t.elapsed()
    );
    assert_eq!(scan.unwrap().len(), 100);
    // `early` finds shard 1 gone, fetches the merged map after its probe,
    // and is then told of shard 1 again by node 1: the fetched map, not
    // the one it connected with, says shard 1 was retired.
    let t = Instant::now();
    let got = early.get(&key(75));
    println!(
        "P1 early get(k075): {:?} in {:?}; adopted {}; retired hints {}",
        got.as_ref().map(|v| v.is_some()),
        t.elapsed(),
        early.map_stats.adopted,
        early.map_stats.retired_hints
    );
    assert_eq!(got.unwrap(), Some(val(75)));
    assert_eq!(early.map_stats.adopted, 2);
    assert!(early.map_stats.retired_hints >= 1, "{:?}", early.map_stats);
    assert_eq!(early.map(), &now);
    // A fresh client whose first request is a scan: node 1 answers it, so
    // the scan's own refusal must move the client to the next replica.
    let mut s0 = meta.connect();
    s0.timeout = Duration::from_secs(10);
    let t = Instant::now();
    let rows = s0.scan(&key(0), None, 1000);
    println!(
        "P1 scan-first: {:?} in {:?}; retired hints {}",
        rows.as_ref().map(|r| r.len()).map_err(|e| e.to_string()),
        t.elapsed(),
        s0.map_stats.retired_hints
    );
    assert_eq!(rows.unwrap().len(), 100);
    assert!(s0.map_stats.retired_hints >= 1, "{:?}", s0.map_stats);

    partition(vec![]);
    assert!(cl.running[&1].hold_apply(0, false));
    cl.wait_shards(1, &[0]);
    let t = Instant::now();
    let got = c.get(&key(75));
    println!(
        "P1 get(k075) after release: {:?} in {:?}",
        got.as_ref().map(|v| v.is_some()),
        t.elapsed()
    );
    assert_eq!(got.unwrap(), Some(val(75)));
    drop(cl);
}
