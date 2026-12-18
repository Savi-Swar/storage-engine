//! A replica that misses a split of shard P, where P is merged away (and
//! retired on the other nodes) before the replica comes back, never
//! starts its replica of the split's child: the split is an entry of P's
//! log, and nobody is left to send it.
//!
//! Seen in CI (job 154629374707, `jepsen --meta` seed 1): node 3 was
//! isolated at 10.04 s, shard 7 split off shard 6 at 10.16 s, shard 6
//! merged into shard 0 at 11.13 s, the partition healed at 13.28 s, and
//! at the final comparison 11 s later node 3's replica of shard 7 still
//! refused connections.

use lsm::replicated::shard::shard_addr;
use lsm::replicated::{Admin, Client, RequestKind, ShardMap};
use std::time::{Duration, Instant};

mod common;
use common::{free_bases, Cluster};

#[test]
fn a_replica_that_missed_a_split_gets_the_child_after_the_parent_is_merged_away() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in nodes.keys().copied() {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    // Shard 1 = [g, ...), on all three nodes.
    assert_eq!(admin.split(b"g").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    // Node 3 goes away (in CI: a partition). Shard 1 is split at p into
    // shard 2 = [p, ...), then merged into shard 0, both by the two nodes
    // left. Nodes 1 and 2 retire their replicas of shard 1.
    cl.stop(3);
    assert_eq!(admin.split(b"p").unwrap(), 2);
    assert_eq!(admin.merge(0).unwrap(), 1);
    for id in 1..=2 {
        cl.wait_shards(id, &[0, 2]);
    }
    // Node 3 comes back. The map says shard 2 has replicas on 1, 2 and 3.
    cl.restart(3);
    // Founding takes about a second here: two leader probes 100 ticks of
    // 5 ms apart, then the node's check. 15 s leaves a loaded machine
    // ten times that and more (it was 40 s before the fix, when this
    // waited for anything at all).
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut seen = cl.shards_of(3);
    while !seen.contains(&2) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(200));
        seen = cl.shards_of(3);
    }
    let leader = admin.leader(2).map(|(n, st)| (n, st.voters));
    assert!(
        seen.contains(&2),
        "15 s after node 3 came back it hosts shards {seen:?} and no replica of shard 2; \
         shard 2's leader and voters: {leader:?}"
    );
}

/// The control: the same steps without the merge. The parent is still
/// there, node 3 takes the split from its log and starts the child.
#[test]
fn a_replica_that_missed_a_split_gets_the_child_while_the_parent_lives() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in nodes.keys().copied() {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    assert_eq!(admin.split(b"g").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    cl.stop(3);
    assert_eq!(admin.split(b"p").unwrap(), 2);
    cl.restart(3);
    cl.wait_shards(3, &[0, 1, 2]);
}

/// Node 3 misses the split of shard 1 at "p" and, when it returns, cannot
/// exchange shard 1's Raft frames with nodes 1 and 2, so shard 2's leader
/// has it found the child first. Once shard 1 heals, node 3's replica of
/// it applies the split: it finds the child's directory, keeps it (the
/// founded replica, which holds writes the split never saw), and only
/// trims its own range to [g, p).
#[test]
fn a_parent_that_applies_the_split_after_the_child_was_founded_keeps_the_child() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in nodes.keys().copied() {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    assert_eq!(admin.split(b"g").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    cl.stop(3);
    assert_eq!(admin.split(b"p").unwrap(), 2);
    let mut c2 = Client::new(vec![
        shard_addr(&nodes[&1], 2).unwrap(),
        shard_addr(&nodes[&2], 2).unwrap(),
    ]);
    c2.timeout = Duration::from_secs(20);
    c2.put(b"q1", b"before the founding").unwrap();
    let cut = |from: Vec<u64>| {
        for n in [1, 2] {
            let mut c = Client::new(vec![shard_addr(&nodes[&n], 1).unwrap()]);
            c.timeout = Duration::from_secs(5);
            c.chaos(from.clone(), 0).unwrap();
        }
    };
    cut(vec![3]);
    cl.restart(3);
    cl.wait_shards(3, &[0, 1, 2]);
    let s31 = admin.status(3, 1).unwrap();
    assert!(
        s31.start == b"g" && s31.end.is_empty(),
        "node 3 applied the split before founding the child: {s31:?}"
    );
    c2.put(b"q2", b"after the founding").unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (_, l) = admin.leader(2).unwrap();
        if admin.status(3, 2).is_ok_and(|s| s.applied >= l.commit) {
            break;
        }
        assert!(Instant::now() < deadline, "node 3's child never caught up");
        std::thread::sleep(Duration::from_millis(50));
    }
    cut(vec![]);
    let deadline = Instant::now() + Duration::from_secs(20);
    let s31 = loop {
        let s = admin.status(3, 1).unwrap();
        if !s.end.is_empty() {
            break s;
        }
        assert!(
            Instant::now() < deadline,
            "node 3 never applied the split: {s:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(
        (s31.start.as_slice(), s31.end.as_slice()),
        (&b"g"[..], &b"p"[..])
    );
    assert_eq!(cl.shards_of(3), vec![0, 1, 2]);
    // The child on node 3 is the founded one: led from node 3, it serves
    // both writes from its own engine.
    let deadline = Instant::now() + Duration::from_secs(30);
    while !admin.status(3, 2).is_ok_and(|s| s.is_leader) {
        assert!(Instant::now() < deadline, "node 3 never led shard 2");
        if let Ok((l, _)) = admin.leader(2) {
            let mut c = Client::new(vec![shard_addr(&nodes[&l], 2).unwrap()]);
            c.timeout = Duration::from_secs(2);
            let _ = c.call(RequestKind::TransferLeader { to: 3 });
        }
        std::thread::sleep(Duration::from_millis(300));
    }
    let s32 = admin.status(3, 2).unwrap();
    assert_eq!(s32.start.as_slice(), b"p", "{s32:?}");
    let mut c3 = Client::new(vec![shard_addr(&nodes[&3], 2).unwrap()]);
    c3.timeout = Duration::from_secs(10);
    assert_eq!(
        c3.get(b"q1").unwrap().as_deref(),
        Some(&b"before the founding"[..])
    );
    assert_eq!(
        c3.get(b"q2").unwrap().as_deref(),
        Some(&b"after the founding"[..])
    );
}
