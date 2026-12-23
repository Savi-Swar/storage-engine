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
    Admin, MapOp, MetaAdmin, MetaClient, Resumed, Server, ServerConfig, ServerHandle, ShardMap,
    ShardedClient, StepEvent, META_SHARD,
};
use lsm::Options;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Barrier, Mutex};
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
        // Port 0, read back: the meta group serves only these explicit
        // addresses (no `port + shard`) and never restarts, so it needs no
        // reserved range. A range from `free_bases` is probed and then
        // released, and in CI another socket took one of its ports before
        // this bind (AddrInUse, PR CI 50867903060).
        let listeners: BTreeMap<u64, TcpListener> = (1..=3)
            .map(|id| (id, TcpListener::bind("127.0.0.1:0").unwrap()))
            .collect();
        let addrs: BTreeMap<u64, String> = listeners
            .iter()
            .map(|(id, l)| (*id, l.local_addr().unwrap().to_string()))
            .collect();
        let mut handles = Vec::new();
        for (id, listener) in listeners {
            let mut cfg = ServerConfig::new(
                id,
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

/// Claim `op` in the map as another admin's `begin` would, without
/// touching the cluster.
fn pend(boss: &mut MetaAdmin, op: &MapOp) {
    let mut m = boss.map().unwrap();
    m.pending = Some(op.clone());
    m.epoch += 1;
    boss.meta.cas(m.epoch - 1, &m).unwrap();
}

/// Where a [`reporting`] admin has got to.
#[derive(Debug, PartialEq)]
enum Reached {
    /// Found another admin's step pending and waits for it.
    Waiting(MapOp),
    /// Its own run of the step failed; it now reads the map for what
    /// became of it.
    Judging(MapOp),
}

/// A meta admin that reports on the returned channel each pending step it
/// starts waiting for and each failed step of its own it starts judging.
/// A test acts on the map once the admin has got there, never after a
/// sleep that a loaded machine can outlast.
fn reporting(meta: &Meta) -> (MetaAdmin, Reports) {
    let mut a = meta.admin();
    let (tx, rx) = mpsc::channel();
    a.on_step = Some(Arc::new(move |e: StepEvent<'_>| {
        let r = match e {
            StepEvent::Waiting(op) => Reached::Waiting(op.clone()),
            StepEvent::Judging(op) => Reached::Judging(op.clone()),
            StepEvent::Claimed(_) => return,
        };
        let _ = tx.send(r);
    }));
    (a, Reports(rx))
}

struct Reports(mpsc::Receiver<Reached>);

impl Reports {
    /// Blocks until the admin reports `want` (60 s at most).
    fn until(&self, want: Reached) {
        let got = self.0.recv_timeout(Duration::from_secs(60));
        assert_eq!(got.as_ref().ok(), Some(&want), "{got:?}");
    }
}

/// Record the pending `op` as done, as the admin running it would.
fn record(boss: &mut MetaAdmin, op: &MapOp) {
    let mut m = boss.map().unwrap();
    assert_eq!(m.pending.as_ref(), Some(op));
    let read = m.epoch;
    m.apply_op(op);
    m.pending = None;
    m.epoch = read + 1;
    boss.meta.cas(read, &m).unwrap();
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
            let (l, s) = admin.leader(d.id).unwrap();
            if (&s.start, &s.end) == (&d.start, &d.end) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{what}: shard {} serves [{:?}, {:?}), the map says [{:?}, {:?}); leader {l} \
                 term {} applied {} commit {} merging {} frozen {}",
                d.id,
                s.start,
                s.end,
                d.start,
                d.end,
                s.term,
                s.applied,
                s.commit,
                s.merging,
                s.frozen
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
    let (mut a, same_at) = reporting(&meta);
    let same = std::thread::spawn(move || (a.split(b"m"), a.waits));
    let (mut a, other_at) = reporting(&meta);
    let other = std::thread::spawn(move || (a.split(b"t"), a.waits));
    same_at.until(Reached::Waiting(op.clone()));
    other_at.until(Reached::Waiting(op.clone()));
    assert!(!same.is_finished() && !other.is_finished());
    // A map-only change does not wait for the pending one, and the step
    // finishing it keeps that change.
    boss.add_node(9, "10.0.0.9:7000").unwrap();
    assert_eq!(boss.resume(false).unwrap(), Resumed::Finished(op));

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
    let split_f = MapOp::Split {
        shard: 0,
        at: b"f".to_vec(),
        new_shard: 3,
    };
    pend(&mut boss, &split_f);
    let (mut a, at) = reporting(&meta);
    let merge = std::thread::spawn(move || a.merge(0));
    at.until(Reached::Waiting(split_f.clone()));
    assert_eq!(boss.resume(false).unwrap(), Resumed::Finished(split_f));
    let e = merge.join().unwrap().unwrap_err().to_string();
    assert!(
        e.contains("right neighbour changed from shard 1 to shard 3"),
        "{e}"
    );
    let merge_12 = MapOp::Merge { left: 1, right: 2 };
    pend(&mut boss, &merge_12);
    let (mut a, at) = reporting(&meta);
    let merge = std::thread::spawn(move || a.merge(0));
    at.until(Reached::Waiting(merge_12.clone()));
    assert_eq!(boss.resume(false).unwrap(), Resumed::Finished(merge_12));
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
    assert_eq!(late.resume(true).unwrap(), Resumed::Abandoned(abandoned));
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

// ---- The verifier's tests for PR 148 at 44468b6, added as given. ----
// The two-resumes test failed about 2 in 9 there (a merge runner got "no
// merge in progress"); `carry_out` now judges a cluster failure by the map.

fn verifier_pend(boss: &mut MetaAdmin, op: &MapOp) {
    let mut m = boss.map().unwrap();
    m.pending = Some(op.clone());
    m.epoch += 1;
    boss.meta.cas(m.epoch - 1, &m).unwrap();
}

/// Two admins resume the same pending step at the same moment.
fn verifier_two_resumes(meta: &Meta) -> Vec<String> {
    let gate = Arc::new(Barrier::new(2));
    let joins: Vec<_> = (0..2)
        .map(|_| {
            let mut a = meta.admin();
            a.timeout = Duration::from_secs(30);
            let gate = gate.clone();
            std::thread::spawn(move || {
                gate.wait();
                match a.resume(false) {
                    Ok(x) => format!("ok {x:?}"),
                    Err(e) => format!("err {e}"),
                }
            })
        })
        .collect();
    joins.into_iter().map(|j| j.join().unwrap()).collect()
}

#[test]
fn verifier_two_resumes_at_once_of_a_merge_a_split_and_a_move() {
    let all = free_bases(4, 8);
    let cl = cluster(&all);
    let meta = Meta::start();
    let mut boss = meta.admin();
    boss.timeout = Duration::from_secs(30);
    boss.init(three(&all)).unwrap();
    boss.add_node(4, &all[&4]).unwrap();
    let key = |p: &str, i: usize| format!("{p}{i:04}").into_bytes();
    let mut data = ShardedClient::new(boss.map().unwrap());
    data.timeout = Duration::from_secs(20);
    for i in 0..300 {
        data.put(&key("a", i), format!("a{i}").as_bytes()).unwrap();
        data.put(&key("x", i), format!("x{i}").as_bytes()).unwrap();
    }

    // 1. A pending split, resumed twice at once.
    let split = MapOp::Split {
        shard: 0,
        at: b"m".to_vec(),
        new_shard: boss.map().unwrap().next_shard_id(),
    };
    verifier_pend(&mut boss, &split);
    let rs = verifier_two_resumes(&meta);
    eprintln!("VERIFIER split resumes: {rs:?}");
    assert!(rs.iter().all(|r| r.starts_with("ok")), "split: {rs:?}");
    let m = boss.map().unwrap();
    assert_eq!(m.pending, None, "split: {rs:?}");
    assert_eq!(m.shards.len(), 2, "split: {rs:?}");
    serves_the_map(&m, "after two split resumes");

    // 2. A pending merge of the two shards, resumed twice at once.
    let merge = MapOp::Merge { left: 0, right: 1 };
    verifier_pend(&mut boss, &merge);
    let rs = verifier_two_resumes(&meta);
    eprintln!("VERIFIER merge resumes: {rs:?}");
    assert!(rs.iter().all(|r| r.starts_with("ok")), "merge: {rs:?}");
    let m = boss.map().unwrap();
    assert_eq!(m.pending, None, "merge: {rs:?}");
    assert_eq!(m.shards.len(), 1, "merge: {rs:?}");
    serves_the_map(&m, "after two merge resumes");
    let mut c = ShardedClient::new(m.clone());
    c.timeout = Duration::from_secs(20);
    for i in 0..300 {
        assert_eq!(
            c.get(&key("a", i)).unwrap(),
            Some(format!("a{i}").into_bytes())
        );
        assert_eq!(
            c.get(&key("x", i)).unwrap(),
            Some(format!("x{i}").into_bytes())
        );
    }
    // New values on the merged shard, then the same merge run once more
    // from the claimed map, as a late second runner would: nothing reverts.
    for i in 0..300 {
        c.put(&key("x", i), format!("new{i}").as_bytes()).unwrap();
    }
    let mut claimed = m.clone();
    claimed.shards = {
        let mut before = ShardMap::single(three(&all));
        before.nodes = m.nodes.clone();
        before.apply_split(0, b"m", 1);
        before.shards
    };
    let late = Admin::new(claimed).merge(0);
    eprintln!("VERIFIER late merge from the claimed map: {late:?}");
    for i in 0..300 {
        assert_eq!(
            c.get(&key("x", i)).unwrap(),
            Some(format!("new{i}").into_bytes())
        );
    }

    // 3. A pending replica move to node 4, resumed twice at once.
    let from = *m.shards[0].replicas.iter().max().unwrap();
    let mv = MapOp::Move {
        shard: 0,
        from,
        to: 4,
    };
    verifier_pend(&mut boss, &mv);
    let rs = verifier_two_resumes(&meta);
    eprintln!("VERIFIER move resumes: {rs:?}");
    assert!(rs.iter().all(|r| r.starts_with("ok")), "move: {rs:?}");
    let m = boss.map().unwrap();
    assert_eq!(m.pending, None, "move: {rs:?}");
    assert!(
        m.shards[0].replicas.contains(&4) && !m.shards[0].replicas.contains(&from),
        "move: {rs:?} {:?}",
        m.shards[0].replicas
    );
    serves_the_map(&m, "after two move resumes");
    let mut c = ShardedClient::new(m);
    c.timeout = Duration::from_secs(20);
    for i in 0..300 {
        assert_eq!(
            c.get(&key("a", i)).unwrap(),
            Some(format!("a{i}").into_bytes())
        );
        assert_eq!(
            c.get(&key("x", i)).unwrap(),
            Some(format!("new{i}").into_bytes())
        );
    }
    c.put(b"zz-after", b"1").unwrap();
    drop(cl);
}

/// (verifier) One admin runs a real merge. While it is on the cluster, the
/// step is abandoned, and with `then_pend` another step is claimed at once.
/// Returns the merging admin's result and the final map, from a round in
/// which the abandon landed before the merge was recorded.
fn verifier_abandon_under_a_running_merge(then_pend: bool) -> (Result<u64, String>, ShardMap) {
    let other = MapOp::Move {
        shard: 0,
        from: 3,
        to: 4,
    };
    for round in 0..6 {
        let all = free_bases(4, 8);
        let cl = cluster(&all);
        let meta = Meta::start();
        let mut boss = meta.admin();
        boss.timeout = Duration::from_secs(30);
        boss.init(three(&all)).unwrap();
        boss.add_node(4, &all[&4]).unwrap();
        let mut data = ShardedClient::new(boss.map().unwrap());
        for i in 0..1500 {
            data.put(format!("x{i:05}").as_bytes(), &[b'v'; 200])
                .unwrap();
        }
        assert_eq!(boss.split(b"m").unwrap(), 1);
        let merge = MapOp::Merge { left: 0, right: 1 };
        let mut a = meta.admin();
        a.timeout = Duration::from_secs(30);
        let started = Instant::now();
        let t = std::thread::spawn(move || a.merge(0).map_err(|e| e.to_string()));
        let mut operator = meta.admin();
        let mut landed_at = None;
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline && !t.is_finished() {
            if boss.map().unwrap().pending == Some(merge.clone()) {
                operator.resume(true).unwrap();
                if then_pend {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        verifier_pend(&mut boss, &other)
                    }));
                }
                landed_at = Some(started.elapsed());
                break;
            }
        }
        let r = t.join().unwrap();
        let took = started.elapsed();
        let m = boss.map().unwrap();
        let recorded = m.get(1).is_none();
        eprintln!(
            "VERIFIER race (then_pend {then_pend}) round {round}: abandon done at {landed_at:?}, merge \
             returned after {took:?}: {r:?}; map shards {:?} pending {:?}",
            m.shards.iter().map(|s| s.id).collect::<Vec<_>>(),
            m.pending
        );
        drop(cl);
        if landed_at.is_some() && !recorded {
            return (r, m);
        }
    }
    panic!("the abandon never landed inside a merge in 6 rounds");
}

#[test]
fn verifier_a_merge_abandoned_while_it_runs_is_not_reported_done() {
    let (r, m) = verifier_abandon_under_a_running_merge(false);
    assert!(m.get(1).is_some());
    let e = r.expect_err("the map does not hold the merge, so the admin must not report it done");
    assert!(e.contains("pending change is now None"), "{e}");
}

#[test]
fn verifier_a_merge_abandoned_while_it_runs_does_not_finish_over_another_claim() {
    let (r, m) = verifier_abandon_under_a_running_merge(true);
    assert!(
        m.get(1).is_some(),
        "the abandoned merge was recorded over another claim"
    );
    assert!(m.pending.is_some(), "the other admin's claim was cleared");
    let e = r.expect_err("another change is pending, so the abandoned merge must not be recorded");
    assert!(e.contains("pending change is now Some(Move"), "{e}");
}

// ---- Second review: tests for each stated behaviour. ----

/// Two admins `resume(false)` the same pending step at once.
fn two_resumes(meta: &Meta) -> Vec<Result<Resumed, String>> {
    let gate = Arc::new(Barrier::new(2));
    let joins: Vec<_> = (0..2)
        .map(|_| {
            let mut a = meta.admin();
            a.timeout = Duration::from_secs(30);
            let gate = gate.clone();
            std::thread::spawn(move || {
                gate.wait();
                a.resume(false).map_err(|e| e.to_string())
            })
        })
        .collect();
    joins.into_iter().map(|j| j.join().unwrap()).collect()
}

#[test]
fn two_resumes_of_a_pending_merge_both_return_ok_over_rounds() {
    // Split, then a pending merge of the halves that two admins resume at
    // once: both are told it finished (one may find the other's MergeEnd
    // already applied; the map, not that refusal, decides), the map holds
    // one shard, and every row reads back.
    let nodes = free_bases(3, 16);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let meta = Meta::start();
    let mut boss = meta.admin();
    boss.init(nodes.clone()).unwrap();
    let mut data = ShardedClient::new(boss.map().unwrap());
    data.timeout = Duration::from_secs(20);
    let key = |i: usize| format!("k{i:04}").into_bytes();
    for i in 0..400 {
        data.put(&key(i), format!("v{i}").as_bytes()).unwrap();
    }
    for round in 0..8usize {
        let right = boss.split(&key(50 + round * 40)).unwrap();
        let op = MapOp::Merge { left: 0, right };
        pend(&mut boss, &op);
        let rs = two_resumes(&meta);
        assert!(
            rs.iter()
                .all(|r| r.as_ref() == Ok(&Resumed::Finished(op.clone()))),
            "round {round}: {rs:?}"
        );
        let m = boss.map().unwrap();
        assert_eq!(m.pending, None, "round {round}");
        assert_eq!(m.shards.len(), 1, "round {round}");
        serves_the_map(&m, &format!("round {round}"));
        let mut c = ShardedClient::new(m);
        c.timeout = Duration::from_secs(20);
        for i in (0..400).step_by(7) {
            assert_eq!(
                c.get(&key(i)).unwrap(),
                Some(format!("v{i}").into_bytes()),
                "round {round} key {i}"
            );
        }
    }
}

#[test]
fn a_failed_cluster_step_is_judged_by_the_map() {
    // No data cluster: a move to a node the map does not know fails on the
    // cluster at once, so what the runner reports is decided by what the
    // map says while it waits.
    let meta = Meta::start();
    let mut boss = meta.admin();
    boss.init(free_bases(3, 1)).unwrap();
    let runner = |wait: Duration| {
        let (mut a, at) = reporting(&meta);
        a.admin_timeout = wait;
        let t = std::thread::spawn(move || a.resume(false).map_err(|e| e.to_string()));
        (t, at)
    };

    // Recorded by another runner while this one waits: Ok.
    let op = MapOp::Move {
        shard: 0,
        from: 3,
        to: 9,
    };
    pend(&mut boss, &op);
    let (t, at) = runner(Duration::from_secs(10));
    at.until(Reached::Judging(op.clone()));
    record(&mut boss, &op);
    assert_eq!(t.join().unwrap(), Ok(Resumed::Finished(op)));

    // Abandoned while it waits: not recorded, and said so.
    let op = MapOp::Move {
        shard: 0,
        from: 2,
        to: 8,
    };
    pend(&mut boss, &op);
    let (t, at) = runner(Duration::from_secs(10));
    at.until(Reached::Judging(op.clone()));
    assert_eq!(boss.resume(true).unwrap(), Resumed::Abandoned(op.clone()));
    let e = t.join().unwrap().unwrap_err();
    assert!(e.contains("abandoned meanwhile"), "{e}");
    assert!(!e.contains("stays pending"), "{e}");
    assert_eq!(boss.map().unwrap().shards[0].replicas, vec![1, 2, 9]);

    // Abandoned and another step claimed (in one CAS, so the runner
    // cannot see the gap between them): named, and that claim is kept.
    pend(&mut boss, &op);
    let (t, at) = runner(Duration::from_secs(10));
    at.until(Reached::Judging(op.clone()));
    let other = MapOp::Split {
        shard: 0,
        at: b"q".to_vec(),
        new_shard: 1,
    };
    let mut m = boss.map().unwrap();
    assert_eq!(m.pending.as_ref(), Some(&op));
    m.pending = Some(other.clone());
    m.epoch += 1;
    boss.meta.cas(m.epoch - 1, &m).unwrap();
    let e = t.join().unwrap().unwrap_err();
    assert!(e.contains("pending change is now Some(Split"), "{e}");
    assert_eq!(boss.map().unwrap().pending, Some(other.clone()));
    assert_eq!(boss.resume(true).unwrap(), Resumed::Abandoned(other));

    // Nobody records it: it stays pending, and the error says so.
    pend(&mut boss, &op);
    let started = Instant::now();
    let e = runner(Duration::from_secs(1))
        .0
        .join()
        .unwrap()
        .unwrap_err();
    assert!(e.contains("stays pending"), "{e}");
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(boss.map().unwrap().pending, Some(op.clone()));
    assert_eq!(boss.resume(true).unwrap(), Resumed::Abandoned(op));
    assert_eq!(boss.resume(true).unwrap(), Resumed::Nothing);
}

#[test]
fn move_replica_is_refused_when_the_replica_or_destination_does_not_fit() {
    // Refused while planning, so the map is left as it was (nothing
    // claimed). The nodes' ports are closed: a move that got as far as the
    // cluster would fail there instead, with another error.
    let meta = Meta::start();
    let nodes = free_bases(4, 1);
    let mut boss = meta.admin();
    boss.admin_timeout = Duration::from_secs(2);
    boss.init(three(&nodes)).unwrap();
    boss.add_node(4, &nodes[&4]).unwrap();
    let refused = |boss: &mut MetaAdmin, (shard, from, to): (u64, u64, u64), want: &str| {
        let before = boss.map().unwrap();
        let e = boss.move_replica(shard, from, to).unwrap_err().to_string();
        assert!(e.contains(want), "move {shard} {from}->{to}: {e}");
        assert_eq!(boss.map().unwrap(), before, "move {shard} {from}->{to}");
    };
    refused(&mut boss, (0, 4, 1), "shard 0 has no replica on node 4");
    refused(
        &mut boss,
        (0, 1, 2),
        "shard 0 has a replica on node 2 already",
    );
    refused(&mut boss, (0, 1, 9), "unknown node 9");
    refused(&mut boss, (7, 1, 4), "no shard 7");

    // Gone meanwhile: another admin's move of the same replica is pending;
    // this one waits for it, re-reads, and is refused.
    let other = MapOp::Move {
        shard: 0,
        from: 3,
        to: 4,
    };
    pend(&mut boss, &other);
    let (mut a, at) = reporting(&meta);
    a.admin_timeout = Duration::from_secs(2);
    let t = std::thread::spawn(move || {
        let r = a.move_replica(0, 3, 4).map_err(|e| e.to_string());
        (r, a.waits)
    });
    at.until(Reached::Waiting(other.clone()));
    assert!(!t.is_finished());
    record(&mut boss, &other);
    let (r, waits) = t.join().unwrap();
    assert_eq!(waits, 1);
    let e = r.unwrap_err();
    assert!(e.contains("shard 0 has no replica on node 3"), "{e}");
    let m = boss.map().unwrap();
    assert_eq!(
        (m.pending, m.shards[0].replicas.clone()),
        (None, vec![1, 2, 4])
    );
}

#[test]
fn split_large_skips_a_shard_another_admin_split_or_merged_away() {
    let nodes = free_bases(3, 16);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let meta = Meta::start();
    let mut boss = meta.admin();
    boss.init(nodes.clone()).unwrap();
    let mut data = ShardedClient::new(boss.map().unwrap());
    data.timeout = Duration::from_secs(20);
    let key = |i: usize| format!("k{i:04}").into_bytes();
    for i in 0..600 {
        data.put(&key(i), &[b'v'; 100]).unwrap();
    }
    assert_eq!(boss.split(&key(300)).unwrap(), 1);
    let start_split_large = |meta: &Meta| {
        let (mut a, at) = reporting(meta);
        a.timeout = Duration::from_secs(30);
        let t = std::thread::spawn(move || a.split_large(1).map_err(|e| e.to_string()));
        (t, at)
    };

    // Shard 0 is split by another admin at the key split_large is about
    // to use: split_large reads that key, waits on the claim, re-reads,
    // and skips shard 0 (its key no longer falls inside it, past the
    // start). Shard 1 it splits.
    let (_, s) = Admin::new(boss.map().unwrap()).leader(0).unwrap();
    let k0 = s.split_key;
    assert!(!k0.is_empty());
    let other = MapOp::Split {
        shard: 0,
        at: k0.clone(),
        new_shard: 2,
    };
    pend(&mut boss, &other);
    let (t, at) = start_split_large(&meta);
    at.until(Reached::Waiting(other.clone()));
    assert!(!t.is_finished());
    assert_eq!(boss.resume(false).unwrap(), Resumed::Finished(other));
    assert_eq!(t.join().unwrap(), Ok(vec![(1, 3)]));
    let m = boss.map().unwrap();
    let ids: Vec<u64> = m.shards.iter().map(|d| d.id).collect();
    assert_eq!(ids, vec![0, 2, 1, 3]);
    assert_eq!(m.get(2).unwrap().start, k0);
    serves_the_map(&m, "after the first split-large");

    // Shard 3 is merged into shard 1 by another admin while split_large
    // waits on that claim: the shards before it are split, and shard 3,
    // gone from the map, is skipped instead of failing the run.
    let other = MapOp::Merge { left: 1, right: 3 };
    pend(&mut boss, &other);
    let (t, at) = start_split_large(&meta);
    at.until(Reached::Waiting(other.clone()));
    assert!(!t.is_finished());
    assert_eq!(boss.resume(false).unwrap(), Resumed::Finished(other));
    let splits = t.join().unwrap().unwrap();
    let old: Vec<u64> = splits.iter().map(|(o, _)| *o).collect();
    assert_eq!(old, vec![0, 2, 1], "{splits:?}");
    let m = boss.map().unwrap();
    assert!(m.get(3).is_none());
    assert_eq!(m.pending, None);
    serves_the_map(&m, "after the second split-large");
    let mut c = ShardedClient::new(m);
    c.timeout = Duration::from_secs(20);
    assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 600);
}

#[test]
fn a_rebalance_and_a_tick_at_once_stop_at_a_balanced_map_then_merge_small_merges() {
    rebalance_and_tick_meet(Duration::ZERO, Duration::ZERO);
}

#[test]
fn a_tick_that_claims_first_holds_its_claim_until_the_rebalance_admin_waits() {
    // The rebalance admin starts 1 s late, so the tick admin (whose sizes
    // take far less) usually claims the first move.
    rebalance_and_tick_meet(Duration::from_secs(1), Duration::ZERO);
}

#[test]
fn a_rebalance_that_claims_first_holds_its_claim_until_the_tick_admin_waits() {
    rebalance_and_tick_meet(Duration::ZERO, Duration::from_secs(1));
}

/// Three shards on three nodes, two empty nodes join: 9 replicas, so a
/// balanced map is 2,2,2,2,1, three moves away. Two admins, one running
/// `rebalance` and one a `tick` (nothing to split or merge), start after
/// the given delays: every move is made once, between them.
///
/// They must meet. Left to timing they sometimes did not: `tick` asks
/// every shard's leader for its size (split_large, merge_small) before its
/// first claim, and that took up to 762 ms on a loaded runner while the
/// three moves took as little as 399 ms; a tick arriving after the last
/// move finds nothing pending and nothing to plan. So whichever admin
/// claims first holds that claim (pending in the map, not yet run) until
/// the other has found it pending, whichever order they come in; what
/// follows is left to timing.
fn rebalance_and_tick_meet(rebalance_late: Duration, tick_late: Duration) {
    let all = free_bases(5, 8);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, three(&all), false);
    }
    for id in 4..=5 {
        cl.start_node(id, all.clone(), true);
    }
    let meta = Meta::start();
    let mut boss = meta.admin();
    boss.init(three(&all)).unwrap();
    let mut data = ShardedClient::new(boss.map().unwrap());
    data.timeout = Duration::from_secs(20);
    let key = |i: usize| format!("k{i:04}").into_bytes();
    for i in 0..300 {
        data.put(&key(i), format!("v{i}").as_bytes()).unwrap();
    }
    boss.split(&key(100)).unwrap();
    boss.split(&key(200)).unwrap();
    for id in 4..=5 {
        boss.add_node(id, &all[&id]).unwrap();
    }
    let gate = Arc::new(Barrier::new(2));
    let first = Arc::new(Mutex::new(None::<&'static str>));
    let met = Arc::new(AtomicBool::new(false));
    let (wait_tx, wait_rx) = mpsc::channel::<&'static str>();
    let wait_rx = Arc::new(Mutex::new(wait_rx));
    // The first admin to claim a step holds it, inside its claim, until the
    // other reports waiting on a pending step (60 s at most); every later
    // claim goes straight on.
    let hold_first = |me: &'static str| -> Arc<dyn Fn(StepEvent<'_>) + Send + Sync> {
        let (first, met, wait_tx, wait_rx) =
            (first.clone(), met.clone(), wait_tx.clone(), wait_rx.clone());
        Arc::new(move |e: StepEvent<'_>| match e {
            StepEvent::Claimed(_) => {
                {
                    let mut f = first.lock().unwrap();
                    if f.is_some() {
                        return;
                    }
                    *f = Some(me);
                }
                let rx = wait_rx.lock().unwrap();
                let deadline = Instant::now() + Duration::from_secs(60);
                while let Some(left) = deadline.checked_duration_since(Instant::now()) {
                    match rx.recv_timeout(left) {
                        Ok(who) if who != me => {
                            met.store(true, Ordering::SeqCst);
                            return;
                        }
                        Ok(_) => {}
                        Err(_) => return,
                    }
                }
            }
            StepEvent::Waiting(_) => {
                let _ = wait_tx.send(me);
            }
            StepEvent::Judging(_) => {}
        })
    };
    let a = std::thread::spawn({
        let mut a = meta.admin();
        a.on_step = Some(hold_first("rebalance"));
        let gate = gate.clone();
        move || {
            gate.wait();
            std::thread::sleep(rebalance_late);
            a.rebalance()
                .map_err(|e| e.to_string())
                .map(|moves| (moves, a.waits))
        }
    });
    let b = std::thread::spawn({
        let mut b = meta.admin();
        b.on_step = Some(hold_first("tick"));
        let gate = gate.clone();
        move || {
            gate.wait();
            std::thread::sleep(tick_late);
            b.tick(u64::MAX, 0)
                .map_err(|e| e.to_string())
                .map(|r| (r, b.waits))
        }
    });
    let (moves_a, waits_a) = a.join().unwrap().unwrap();
    let (report, waits_b) = b.join().unwrap().unwrap();
    let first = first.lock().unwrap().expect("neither admin claimed a step");
    eprintln!("first claim: the {first} admin (waits: rebalance {waits_a}, tick {waits_b})");
    assert!(
        met.load(Ordering::SeqCst),
        "the other admin never found the {first} admin's first claim pending"
    );
    let waits_other = if first == "rebalance" {
        waits_b
    } else {
        waits_a
    };
    assert!(waits_other >= 1, "the two admins never met");
    assert!(
        report.splits.is_empty() && report.merges.is_empty(),
        "{report:?}"
    );
    let mut moves = moves_a.clone();
    moves.extend(report.moves.clone());
    assert_eq!(moves.len(), 3, "rebalance {moves_a:?}, tick {report:?}");
    for (i, m) in moves.iter().enumerate() {
        assert!(!moves[i + 1..].contains(m), "{m:?} made twice: {moves:?}");
    }
    let m = boss.map().unwrap();
    assert_eq!(m.pending, None);
    let counts = m.replica_counts();
    let (lo, hi) = (
        *counts.values().min().unwrap(),
        *counts.values().max().unwrap(),
    );
    assert!(hi - lo <= 1, "{counts:?}");
    assert_eq!(Admin::new(m.clone()).plan_move(), None);
    serves_the_map(&m, "after the rebalances");

    // merge_small: nothing is under 0 bytes; everything is under u64::MAX,
    // so the first adjacent pair merges.
    assert_eq!(boss.merge_small(0).unwrap(), None);
    let first = (m.shards[0].id, m.shards[1].id);
    assert_eq!(boss.merge_small(u64::MAX).unwrap(), Some(first));
    let m = boss.map().unwrap();
    assert_eq!(m.shards.len(), 2);
    assert!(m.get(first.1).is_none());
    serves_the_map(&m, "after merge_small");
    let mut c = ShardedClient::new(m);
    c.timeout = Duration::from_secs(20);
    for i in 0..300 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(format!("v{i}").into_bytes()));
    }
}

#[test]
fn the_cli_runs_every_admin_command_with_meta() {
    let all = free_bases(4, 8);
    let _cl = cluster(&all);
    let meta = Meta::start();
    let m = meta.arg();
    let node = |id: u64| format!("{id}={}", all[&id]);
    rkv(&[
        "init-map",
        "--meta",
        &m,
        "--node",
        &node(1),
        "--node",
        &node(2),
        "--node",
        &node(3),
    ]);
    for k in ["a", "f", "m", "q", "z"] {
        rkv(&[
            "put",
            "--meta",
            &m,
            &format!("key-{k}"),
            &format!("val-{k}"),
        ]);
    }
    assert_eq!(rkv(&["scan", "--meta", &m]).lines().count(), 5);
    assert_eq!(rkv(&["del", "--meta", &m, "key-f"]).trim(), "OK");
    assert_eq!(rkv(&["get", "--meta", &m, "key-f"]).trim(), "(nil)");
    let rows = rkv(&["scan", "--meta", &m]);
    assert_eq!(rows.lines().count(), 4, "{rows}");
    assert!(rows.starts_with("key-a\tval-a\n"), "{rows}");

    // split-large: one shard over 1 byte, split at its middle key.
    let out = rkv(&["split-large", "--meta", &m, "--max-bytes", "1"]);
    assert!(out.ends_with("1 splits\n"), "{out}");
    let map = meta.client().get().unwrap().unwrap();
    assert_eq!(map.shards.len(), 2);

    // move-replica to a joined node.
    rkv(&["add-node", "--meta", &m, &node(4)]);
    let out = rkv(&["move-replica", "--meta", &m, "0", "3", "4"]);
    assert!(out.contains("moved from node 3 to node 4"), "{out}");
    let map = meta.client().get().unwrap().unwrap();
    assert_eq!(map.get(0).unwrap().replicas, vec![1, 2, 4]);
    let refused = rkv_fails(&["move-replica", "--meta", &m, "0", "3", "4"]);
    assert!(
        refused.contains("shard 0 has no replica on node 3"),
        "{refused}"
    );

    // A claimed split nobody runs: show-map prints it, resume --abandon
    // drops it without touching the cluster, and says so.
    let mut boss = meta.admin();
    let op = MapOp::Split {
        shard: 1,
        at: b"key-x".to_vec(),
        new_shard: map.next_shard_id(),
    };
    pend(&mut boss, &op);
    let shown = rkv(&["show-map", "--meta", &m]);
    assert!(shown.contains(&format!("pending {op:?}")), "{shown}");
    let out = rkv(&["resume", "--meta", &m, "--abandon"]);
    assert_eq!(out.trim(), format!("dropped {op:?} from the map"));
    let after = meta.client().get().unwrap().unwrap();
    assert_eq!((after.pending.as_ref(), after.shards.len()), (None, 2));
    assert_eq!(layout(&after), layout(&map));
    assert!(!rkv(&["show-map", "--meta", &m]).contains("pending"));
    assert_eq!(
        rkv(&["resume", "--meta", &m, "--abandon"]).trim(),
        "nothing pending"
    );
    for k in ["a", "m", "q", "z"] {
        assert_eq!(
            rkv(&["get", "--meta", &m, &format!("key-{k}")]).trim(),
            format!("val-{k}")
        );
    }
}
