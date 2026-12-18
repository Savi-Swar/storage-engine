//! `FoundReplica`: a shard's leader asks the node of a voter that has
//! acknowledged nothing to found an empty replica (`docs/sharding.md`, "A
//! replica that missed a split is founded on request"). The node founds
//! one only if a caught-up, unfrozen leader of the shard, at exactly the
//! request's term, lists it as a voter, a majority of that leader's voters
//! confirm it, and the node never retired the shard (no tombstone; the
//! deposed-leader cases are in `found_replica_quorum.rs`). These tests send the request by
//! hand and read the node's answer: each refusal names its reason, so a
//! test cannot pass on a refusal for some other reason (or on a request
//! that never arrived).

use lsm::replicated::shard::shard_addr;
use lsm::replicated::{Admin, Client, ClientError, RequestKind, ResponseBody, ShardMap};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

mod common;
use common::{free_bases, Cluster};

/// Send `FoundReplica{shard, term}` to the node at `base` (its shard-0
/// port) and return its answer.
fn found(base: &str, shard: u64, term: u64) -> Result<ResponseBody, ClientError> {
    let mut c = Client::new(vec![shard_addr(base, 0).unwrap()]);
    c.timeout = Duration::from_secs(20);
    c.rpc_timeout = Duration::from_secs(15);
    c.call(RequestKind::FoundReplica { shard, term })
}

/// [`found`] against a group that has a leader, asked again while the
/// node finds none: on a loaded machine its `Status` round to a leader
/// that just took over can time out, a transient refusal.
fn found_with_leader(base: &str, shard: u64, term: u64) -> Result<ResponseBody, ClientError> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let r = found(base, shard, term);
        match &r {
            Err(ClientError::Rejected(e))
                if e.contains("no leader answers") && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(200));
            }
            _ => return r,
        }
    }
}

#[track_caller]
fn assert_refused(r: Result<ResponseBody, ClientError>, why: &str) {
    match r {
        Err(ClientError::Rejected(e)) if e.contains("not founding") && e.contains(why) => {}
        other => panic!("want a refusal because {why:?}, got {other:?}"),
    }
}

/// Stale requests: for a shard merged away while the node was up, below
/// or above the current leader's term, and for a shard the node was moved
/// off. None founds a replica.
#[test]
fn found_requests_for_a_merged_away_shard_a_stale_term_or_a_removed_voter_are_refused() {
    let all = free_bases(4, 6);
    let first3: BTreeMap<u64, String> = all
        .iter()
        .filter(|(id, _)| **id <= 3)
        .map(|(k, v)| (*k, v.clone()))
        .collect();
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, first3.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(first3.clone()));
    assert_eq!(admin.split(b"g").unwrap(), 1);
    assert_eq!(admin.split(b"p").unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    // Shard 2 is merged into shard 1 with every node up: all retire it.
    let t2 = admin.leader(2).unwrap().1.term;
    assert_eq!(admin.merge(1).unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    // Node 3 retired shard 2: its tombstone refuses first. Without the
    // tombstone (removed by hand) the group check still refuses.
    assert_refused(found(&all[&3], 2, t2), "tombstone");
    let n3 = cl.dir.path().join("n3");
    std::fs::remove_file(n3.join("tombstone-2")).unwrap();
    assert_refused(found(&all[&3], 2, t2), "no leader answers");

    // Node 3's replica of shard 1 moves to node 4.
    cl.start_node(4, all.clone(), true);
    admin.add_node(4, &all[&4]);
    admin.move_replica(1, 3, 4).unwrap();
    cl.wait_shards(3, &[0]);
    // Leadership on node 4, which node 3's start-up node list does not
    // name: node 3 must find the leader through the group's own members.
    let deadline = Instant::now() + Duration::from_secs(30);
    let s1 = loop {
        let (l, s) = admin.leader(1).unwrap();
        if l == 4 {
            break s;
        }
        assert!(Instant::now() < deadline, "node 4 never led shard 1");
        let mut c = Client::new(vec![shard_addr(&all[&l], 1).unwrap()]);
        c.timeout = Duration::from_secs(2);
        let _ = c.call(RequestKind::TransferLeader { to: 4 });
        std::thread::sleep(Duration::from_millis(300));
    };
    assert!(!s1.voters.contains(&3), "{:?}", s1.voters);
    // As for shard 2: the tombstone first, then the group's answers.
    assert_refused(found(&all[&3], 1, s1.term), "tombstone");
    std::fs::remove_file(n3.join("tombstone-1")).unwrap();
    assert_refused(
        found_with_leader(&all[&3], 1, s1.term - 1),
        &format!("below its leader's term {}", s1.term),
    );
    assert_refused(
        found_with_leader(&all[&3], 1, s1.term + 1),
        &format!("no leader at the request's term {}", s1.term + 1),
    );
    assert_refused(
        found_with_leader(&all[&3], 1, s1.term),
        &format!("at term {} lists voters {:?}", s1.term, s1.voters),
    );
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(cl.shards_of(3), vec![0]);
}

/// Node 3 misses the split of shard 1 that makes shard 2; shard 2 is
/// frozen (merge step 1) and shard 1 merged away before node 3 returns.
/// A frozen leader's confirmation is refused, and so is a follower's
/// once the group has no leader.
#[test]
fn found_requests_for_a_frozen_or_leaderless_shard_are_refused() {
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
    let addrs2: Vec<String> = [1, 2]
        .iter()
        .map(|n| shard_addr(&nodes[n], 2).unwrap())
        .collect();
    let mut c2 = Client::new(addrs2);
    c2.timeout = Duration::from_secs(20);
    assert_eq!(
        c2.call(RequestKind::Freeze { into: 1 }).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(admin.merge(0).unwrap(), 1);
    for id in 1..=2 {
        cl.wait_shards(id, &[0, 2]);
    }
    cl.restart(3);
    let (_, s2) = admin.leader(2).unwrap();
    assert!(s2.frozen && s2.voters.contains(&3), "{s2:?}");
    assert_refused(found(&nodes[&3], 2, s2.term), "is frozen");

    // Without node 2 the group cannot keep a leader (node 3 has no
    // replica): node 1 steps down and answers as a follower.
    cl.stop(2);
    let deadline = Instant::now() + Duration::from_secs(20);
    let t = loop {
        let s = admin.status(1, 2).unwrap();
        if !s.is_leader && s.leader == 0 {
            break s.term;
        }
        assert!(Instant::now() < deadline, "node 1 still leads shard 2");
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_refused(found(&nodes[&3], 2, t), "no leader answers");
    std::thread::sleep(Duration::from_secs(2));
    assert!(!cl.shards_of(3).contains(&2), "{:?}", cl.shards_of(3));
}

/// The repro's steps, plus a write to the child while node 3 is down:
/// once founded and caught up, node 3's replica leads the child and
/// serves that write from its own engine.
#[test]
fn a_founded_replica_serves_what_the_child_took_while_its_node_was_down() {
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
    let addrs2: Vec<String> = [1, 2]
        .iter()
        .map(|n| shard_addr(&nodes[n], 2).unwrap())
        .collect();
    let mut c2 = Client::new(addrs2);
    c2.timeout = Duration::from_secs(20);
    c2.put(b"q1", b"written while node 3 was down").unwrap();
    assert_eq!(admin.merge(0).unwrap(), 1);
    for id in 1..=2 {
        cl.wait_shards(id, &[0, 2]);
    }
    cl.restart(3);
    cl.wait_shards(3, &[0, 1, 2]);
    // Leadership to node 3, asked again until it holds.
    let mine = shard_addr(&nodes[&3], 2).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if admin.status(3, 2).is_ok_and(|s| s.is_leader) {
            break;
        }
        assert!(Instant::now() < deadline, "node 3 never led shard 2");
        if let Ok((l, _)) = admin.leader(2) {
            let mut c = Client::new(vec![shard_addr(&nodes[&l], 2).unwrap()]);
            c.timeout = Duration::from_secs(2);
            let _ = c.call(RequestKind::TransferLeader { to: 3 });
        }
        std::thread::sleep(Duration::from_millis(300));
    }
    let mut c3 = Client::new(vec![mine]);
    c3.timeout = Duration::from_secs(10);
    assert_eq!(
        c3.get(b"q1").unwrap().as_deref(),
        Some(&b"written while node 3 was down"[..])
    );
    assert!(admin.status(3, 2).unwrap().is_leader);
}

/// The meta group's id is reserved: its replicas are not hosted by a
/// node's shard set, so a request to found one is refused by the replica
/// that takes it, before the node sees it.
#[test]
fn a_found_request_for_the_meta_groups_id_is_refused() {
    let nodes = free_bases(1, 6);
    let mut cl = Cluster::new(10_000);
    cl.start_node(1, nodes.clone(), false);
    let r = found(&nodes[&1], lsm::replicated::shard::META_SHARD, 1);
    match r {
        Err(ClientError::Rejected(e)) if e.contains("the meta group's id is reserved") => {}
        other => panic!("{other:?}"),
    }
    assert_eq!(cl.shards_of(1), vec![0]);
}
