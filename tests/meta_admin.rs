//! The admin and the `rkv` CLI with the shard map in the meta group
//! (`--meta`): every map change a compare-and-set from the epoch just read,
//! a conflict never overwritten, and two admins at once making one change
//! at a time.
//!
//! - the CLI's init-map, put, split, add-node, rebalance and merge with
//!   `--meta` end with the map the same commands give with `--map FILE`;
//! - a CAS that loses re-reads and redoes its change, so concurrent map
//!   edits are all kept;
//! - an admin that finds another's change pending waits, then redoes its
//!   own on the new map or refuses it with an error saying why;
//! - two admins splitting at once, over several rounds: one change at a
//!   time, distinct shard ids, and a map that matches the cluster.

mod common;

use common::{free_bases, Cluster};
use lsm::replicated::{
    Admin, MapOp, MetaAdmin, MetaClient, Server, ServerConfig, ServerHandle, ShardMap,
    ShardedClient, META_SHARD,
};
use lsm::Options;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

/// A three-replica meta group in this process.
struct Meta {
    _dir: tempfile::TempDir,
    addrs: BTreeMap<u64, String>,
    _handles: Vec<ServerHandle>,
}

impl Meta {
    fn start() -> Meta {
        let dir = common::test_dir();
        let addrs = free_bases(3, 1);
        let mut handles = Vec::new();
        for (id, addr) in &addrs {
            let listener = TcpListener::bind(addr).unwrap();
            let mut cfg = ServerConfig::new(
                *id,
                dir.path().join(format!("meta{id}")),
                listener,
                addrs.clone(),
            );
            cfg.shard = META_SHARD;
            cfg.tick = Duration::from_millis(5);
            cfg.election_tick = 10;
            cfg.sync = false;
            cfg.db_options = Options::small_for_tests();
            cfg.request_timeout_ticks = 400;
            handles.push(Server::start(cfg).unwrap());
        }
        Meta {
            _dir: dir,
            addrs,
            _handles: handles,
        }
    }

    fn list(&self) -> Vec<String> {
        self.addrs.values().cloned().collect()
    }

    fn arg(&self) -> String {
        self.list().join(",")
    }

    fn admin(&self) -> MetaAdmin {
        let mut a = MetaAdmin::new(self.list(), 0);
        // Short, so a mutant that loops on a conflict fails fast.
        a.timeout = Duration::from_secs(10);
        a
    }

    fn client(&self) -> MetaClient {
        let mut c = MetaClient::new(self.list());
        c.client.timeout = Duration::from_secs(15);
        c
    }
}

fn three(all: &BTreeMap<u64, String>) -> BTreeMap<u64, String> {
    all.iter()
        .filter(|(id, _)| **id <= 3)
        .map(|(k, v)| (*k, v.clone()))
        .collect()
}

/// Everything a map says about the cluster's layout, without the node
/// addresses (two clusters on different ports) and the epoch (the meta
/// group's counts the claim of each structural change as well).
/// A shard's id, start, end and replicas.
type Range = (u64, Vec<u8>, Vec<u8>, Vec<u64>);

fn layout(m: &ShardMap) -> (Vec<Range>, Vec<u64>, u64) {
    (
        m.shards
            .iter()
            .map(|s| (s.id, s.start.clone(), s.end.clone(), s.replicas.clone()))
            .collect(),
        m.nodes.keys().copied().collect(),
        m.next_id,
    )
}

/// Every shard's leader serves the range the map gives it. Polled: a
/// status is not a linearizable read, and a leader elected just after a
/// split may report the range before it until it applies the split.
fn serves_the_map(m: &ShardMap, what: &str) {
    let admin = Admin::new(m.clone());
    for d in &m.shards {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let (_, s) = admin.leader(d.id).unwrap();
            if (&s.start, &s.end) == (&d.start, &d.end) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{what}: shard {} serves [{:?}, {:?}), the map says [{:?}, {:?})",
                d.id,
                s.start,
                s.end,
                d.start,
                d.end
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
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

fn rkv_fails(args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_rkv"))
        .args(args)
        .output()
        .unwrap();
    assert!(!out.status.success(), "rkv {args:?} succeeded");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// A four-node data cluster, node 4 started empty with `--join`.
fn cluster(all: &BTreeMap<u64, String>) -> Cluster {
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, three(all), false);
    }
    cl.start_node(4, all.clone(), true);
    cl
}

#[test]
fn the_cli_with_meta_ends_with_the_map_the_file_path_produces() {
    // The same commands, once with a map file and once through the meta
    // group, on two clusters of the same shape.
    let file_nodes = free_bases(4, 6);
    let meta_nodes = free_bases(4, 6);
    let _file_cluster = cluster(&file_nodes);
    let _meta_cluster = cluster(&meta_nodes);
    let meta = Meta::start();
    let m = meta.arg();
    let dir = common::test_dir();
    let file = dir.path().join("shards.json");
    let file = file.to_str().unwrap();

    let node = |all: &BTreeMap<u64, String>, id: u64| format!("{id}={}", all[&id]);
    let init = |all: &BTreeMap<u64, String>| -> Vec<String> {
        (1..=3)
            .flat_map(|id| ["--node".to_string(), node(all, id)])
            .collect()
    };
    let mut a: Vec<String> = vec!["init-map".into(), "--out".into(), file.into()];
    a.extend(init(&file_nodes));
    rkv(&a.iter().map(|s| s.as_str()).collect::<Vec<_>>());
    let mut a: Vec<String> = vec!["init-map".into(), "--meta".into(), m.clone()];
    a.extend(init(&meta_nodes));
    let a: Vec<&str> = a.iter().map(|s| s.as_str()).collect();
    assert!(rkv(&a).contains("epoch 1"));
    // A second init never replaces the map.
    assert!(rkv_fails(&a).contains("already holds a shard map"));

    for (flag, src) in [("--map", file), ("--meta", m.as_str())] {
        for k in ["a", "f", "m", "q", "z"] {
            rkv(&["put", flag, src, &format!("key-{k}"), &format!("val-{k}")]);
        }
        rkv(&["split", flag, src, "key-m"]);
    }
    rkv(&["add-node", "--map", file, &node(&file_nodes, 4)]);
    rkv(&["add-node", "--meta", &m, &node(&meta_nodes, 4)]);
    let from_file = rkv(&["rebalance", "--map", file]);
    let from_meta = rkv(&["rebalance", "--meta", &m]);
    assert_eq!(from_file, from_meta);
    assert!(from_meta.contains("1 moves"), "{from_meta}");

    let want = ShardMap::load(std::path::Path::new(file)).unwrap();
    let got = meta.client().get().unwrap().unwrap();
    assert_eq!(layout(&got), layout(&want));
    assert_eq!(got.pending, None);
    assert_eq!(got.nodes, meta_nodes);
    // Each structural change is claimed then recorded: init 1, split 2+1,
    // add-node 1, one move 2.
    assert_eq!((want.epoch, got.epoch), (4, 6));

    // Reads routed by the meta group's map reach the moved replicas.
    for k in ["a", "f", "m", "q", "z"] {
        assert_eq!(
            rkv(&["get", "--meta", &m, &format!("key-{k}")]).trim(),
            format!("val-{k}")
        );
    }
    let shown = rkv(&["show-map", "--meta", &m]);
    assert!(shown.starts_with("epoch 6\n"), "{shown}");
    assert!(!shown.contains("pending"), "{shown}");
    let status = rkv(&["status", "--meta", &m]);
    assert!(!status.contains("unreachable"), "{status}");
    assert!(rkv(&["resume", "--meta", &m]).contains("nothing pending"));

    // And a merge back to one shard, the same both ways.
    assert_eq!(
        rkv(&["merge", "--map", file, "0"]),
        rkv(&["merge", "--meta", &m, "0"])
    );
    let want = ShardMap::load(std::path::Path::new(file)).unwrap();
    let got = meta.client().get().unwrap().unwrap();
    assert_eq!(layout(&got), layout(&want));
    assert_eq!(got.shards.len(), 1);
    assert_eq!(rkv(&["get", "--meta", &m, "key-q"]).trim(), "val-q");
}

#[test]
fn concurrent_map_edits_rerun_on_a_conflict_and_none_is_lost() {
    // add-node changes only the map: two admins adding different nodes
    // from the same epoch both succeed, the loser of the CAS after
    // re-reading, and the map keeps both. Adding a known id at another
    // address is refused, not overwritten.
    let meta = Meta::start();
    let mut first = meta.admin();
    first.init(free_bases(3, 1)).expect("install the first map");
    let mut conflicts = 0;
    for round in 0..20u64 {
        let gate = Arc::new(Barrier::new(2));
        let ids = [100 + 2 * round, 101 + 2 * round];
        let joins: Vec<_> = ids
            .iter()
            .map(|&id| {
                let mut a = meta.admin();
                let gate = gate.clone();
                std::thread::spawn(move || {
                    gate.wait();
                    a.add_node(id, &format!("10.0.0.{id}:7000")).unwrap();
                    a.conflicts
                })
            })
            .collect();
        for j in joins {
            conflicts += j.join().unwrap();
        }
        let m = meta.client().get().unwrap().unwrap();
        for id in ids {
            assert_eq!(
                m.nodes.get(&id),
                Some(&format!("10.0.0.{id}:7000")),
                "round {round}: node {id} lost from {:?}",
                m.nodes
            );
        }
    }
    let m = meta.client().get().unwrap().unwrap();
    assert_eq!(m.nodes.len(), 3 + 40);
    assert_eq!(m.epoch, 1 + 40, "one epoch per added node");
    assert!(conflicts > 0, "the admins never raced");
    // Idempotent for the same address, refused for another.
    let mut a = meta.admin();
    a.add_node(100, "10.0.0.100:7000").unwrap();
    let e = a.add_node(100, "10.9.9.9:7000").unwrap_err().to_string();
    assert!(e.contains("already in the map"), "{e}");
    let m = meta.client().get().unwrap().unwrap();
    assert_eq!(m.nodes[&100], "10.0.0.100:7000");
    assert_eq!(m.epoch, 41);
}

#[test]
fn an_admin_waits_for_a_pending_change_then_redoes_or_refuses_its_own() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let meta = Meta::start();
    let mut boss = meta.admin();
    boss.init(nodes.clone()).unwrap();
    // Another admin's claim: split shard 0 at "m" into shard 1, pending,
    // as `begin` writes it (the cluster is not touched yet).
    let mut m = boss.map().unwrap();
    let op = MapOp::Split {
        shard: 0,
        at: b"m".to_vec(),
        new_shard: 1,
    };
    m.pending = Some(op.clone());
    m.epoch = 2;
    boss.meta.cas(1, &m).unwrap();

    // Two admins arrive while it is pending: one splitting at the same key,
    // one at another key of the same shard.
    let same = std::thread::spawn({
        let mut a = meta.admin();
        move || (a.split(b"m"), a.waits)
    });
    let other = std::thread::spawn({
        let mut a = meta.admin();
        move || (a.split(b"t"), a.waits)
    });
    std::thread::sleep(Duration::from_millis(300));
    assert!(!same.is_finished() && !other.is_finished());
    // A map-only change does not wait for the pending one, and the step
    // finishing it keeps that change.
    boss.add_node(9, "10.0.0.9:7000").unwrap();
    assert_eq!(boss.resume(false).unwrap(), Some(op));

    let (same, same_waits) = same.join().unwrap();
    let (other, other_waits) = other.join().unwrap();
    assert!((same_waits, other_waits) >= (1, 1));
    let e = same.unwrap_err().to_string();
    assert!(e.contains("m already starts shard 1"), "{e}");
    // Redone on the new map: "t" is now in shard 1, and the id is fresh.
    assert_eq!(other.unwrap(), 2);
    let m = boss.map().unwrap();
    assert_eq!(m.pending, None);
    assert_eq!(m.nodes[&9], "10.0.0.9:7000");
    let ranges: Vec<(u64, &[u8], &[u8])> = m
        .shards
        .iter()
        .map(|s| (s.id, s.start.as_slice(), s.end.as_slice()))
        .collect();
    assert_eq!(
        ranges,
        vec![(0, &b""[..], &b"m"[..]), (1, b"m", b"t"), (2, b"t", b"")]
    );
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    // The map matches the cluster: every shard's leader serves the range
    // the map gives it.
    serves_the_map(&m, "after the waits");

    // A merge asked for while another change is pending: refused if that
    // change gives the left shard another right neighbour, done if not.
    let pend = |boss: &mut MetaAdmin, op: &MapOp| {
        let mut m = boss.map().unwrap();
        m.pending = Some(op.clone());
        m.epoch += 1;
        boss.meta.cas(m.epoch - 1, &m).unwrap();
    };
    let split_f = MapOp::Split {
        shard: 0,
        at: b"f".to_vec(),
        new_shard: 3,
    };
    pend(&mut boss, &split_f);
    let merge = std::thread::spawn({
        let mut a = meta.admin();
        move || a.merge(0)
    });
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(boss.resume(false).unwrap(), Some(split_f));
    let e = merge.join().unwrap().unwrap_err().to_string();
    assert!(
        e.contains("right neighbour changed from shard 1 to shard 3"),
        "{e}"
    );
    let merge_12 = MapOp::Merge { left: 1, right: 2 };
    pend(&mut boss, &merge_12);
    let merge = std::thread::spawn({
        let mut a = meta.admin();
        move || a.merge(0)
    });
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(boss.resume(false).unwrap(), Some(merge_12));
    assert_eq!(merge.join().unwrap().unwrap(), 3);
    let m = boss.map().unwrap();
    let ranges: Vec<(u64, &[u8], &[u8])> = m
        .shards
        .iter()
        .map(|s| (s.id, s.start.as_slice(), s.end.as_slice()))
        .collect();
    assert_eq!(ranges, vec![(0, &b""[..], &b"m"[..]), (1, b"m", b"")]);

    // A pending change nobody finishes: others give up, naming `resume`;
    // `resume --abandon` drops it without touching the cluster.
    let abandoned = MapOp::Split {
        shard: 1,
        at: b"q".to_vec(),
        new_shard: 4,
    };
    pend(&mut boss, &abandoned);
    let mut late = meta.admin();
    late.timeout = Duration::from_secs(1);
    let e = late.split(b"c").unwrap_err().to_string();
    assert!(e.contains("rkv resume"), "{e}");
    assert_eq!(late.resume(true).unwrap(), Some(abandoned));
    let m = boss.map().unwrap();
    assert_eq!((m.pending.as_ref(), m.shards.len()), (None, 2));
    // The abandoned split never reached the cluster, so its id is free.
    assert_eq!(late.split(b"c").unwrap(), 4);
}

#[test]
fn two_admins_splitting_from_the_same_epoch_make_one_change_at_a_time() {
    // Each round both admins start together from the same map. Odd rounds
    // split at the same key: one wins, the other re-reads and is refused.
    // Even rounds split at two keys: both are done, one after the other,
    // with distinct shard ids. After every round the map matches what the
    // cluster's leaders serve, and every row is still readable.
    let nodes = free_bases(3, 24);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let meta = Meta::start();
    meta.admin().init(nodes.clone()).unwrap();
    let mut data = ShardedClient::new(meta.admin().map().unwrap());
    data.timeout = Duration::from_secs(20);
    let key = |i: usize| format!("k{i:03}").into_bytes();
    for i in 0..200 {
        data.put(&key(i), b"v").unwrap();
    }
    let mut raced = 0;
    for round in 0..8usize {
        let before = meta.admin().map().unwrap();
        let keys: [Vec<u8>; 2] = if round % 2 == 1 {
            [key(round * 25 + 7), key(round * 25 + 7)]
        } else {
            [key(round * 25 + 5), key(round * 25 + 15)]
        };
        let gate = Arc::new(Barrier::new(2));
        let joins: Vec<_> = keys
            .iter()
            .map(|k| {
                let mut a = meta.admin();
                let gate = gate.clone();
                let k = k.clone();
                std::thread::spawn(move || {
                    gate.wait();
                    let r = a.split(&k);
                    (r, a.conflicts + a.waits)
                })
            })
            .collect();
        let results: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
        raced += results.iter().map(|(_, n)| n).sum::<u64>();
        let ok: Vec<u64> = results
            .iter()
            .filter_map(|(r, _)| r.as_ref().ok().copied())
            .collect();
        let m = meta.admin().map().unwrap();
        assert_eq!(m.pending, None, "round {round}");
        if round % 2 == 1 {
            assert_eq!(ok.len(), 1, "round {round}: {results:?}");
            let e = results
                .iter()
                .find_map(|(r, _)| r.as_ref().err())
                .unwrap()
                .to_string();
            assert!(e.contains("already starts shard"), "round {round}: {e}");
            assert_eq!(m.shards.len(), before.shards.len() + 1);
        } else {
            assert_eq!(ok.len(), 2, "round {round}: {results:?}");
            assert_ne!(ok[0], ok[1], "round {round}: one id used twice");
            assert_eq!(m.shards.len(), before.shards.len() + 2);
        }
        // Claim and record per change.
        assert_eq!(m.epoch, before.epoch + 2 * ok.len() as u64, "round {round}");
        for id in &ok {
            let d = m.get(*id).unwrap();
            assert!(keys.contains(&d.start), "round {round}: {d:?}");
        }
        serves_the_map(&m, &format!("round {round}"));
    }
    assert!(raced > 0, "the admins never met each other's change");
    let m = meta.admin().map().unwrap();
    assert_eq!(m.shards.len(), 1 + 4 * 2 + 4);
    let mut c = ShardedClient::new(m);
    c.timeout = Duration::from_secs(20);
    let rows = c.scan(b"", None, 1000).unwrap();
    assert_eq!(rows.len(), 200);
    drop(cl);
}
