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

use lsm::replicated::{Admin, ShardMap};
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
