//! `FoundReplica` against a deposed leader (verifier finding on PR 155).
//!
//! A leader that lost its group but has not stepped down could confirm a
//! replica it still lists as a voter, on a node that had retired that
//! replica, and regain a quorum of its stale configuration through it:
//! two leaders, diverging values, a stale read. The node now founds only
//! if a majority of the leader's voters (the asker excluded) confirm the
//! leader at the request's term, no replica reports a later term, and the
//! node has no tombstone for the shard (`docs/sharding.md`, "A replica
//! that missed a split is founded on request").
//!
//! Each test sends the request by hand and asserts the refusal's reason,
//! so a refusal for some other reason does not pass.

use lsm::replicated::command::StatusInfo;
use lsm::replicated::shard::shard_addr;
use lsm::replicated::{
    Admin, Client, ClientError, Node, NodeConfig, RequestKind, ResponseBody, ShardMap,
};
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

#[track_caller]
fn assert_refused(r: &Result<ResponseBody, ClientError>, why: &str) {
    match r {
        Err(ClientError::Rejected(e)) if e.contains("not founding") && e.contains(why) => {}
        other => panic!("want a refusal because {why:?}, got {other:?}"),
    }
}

fn st(base: &str, shard: u64) -> Option<StatusInfo> {
    let mut c = Client::new(vec![shard_addr(base, shard).unwrap()]);
    c.timeout = Duration::from_secs(2);
    match c.call(RequestKind::Status) {
        Ok(ResponseBody::Status(s)) => Some(*s),
        _ => None,
    }
}

fn addrs(all: &BTreeMap<u64, String>, via: &[u64], shard: u64) -> Vec<String> {
    via.iter()
        .map(|n| shard_addr(&all[n], shard).unwrap())
        .collect()
}

fn put(
    all: &BTreeMap<u64, String>,
    via: &[u64],
    k: &[u8],
    v: &[u8],
    secs: u64,
) -> Result<(), ClientError> {
    let mut c = Client::new(addrs(all, via, 1));
    c.timeout = Duration::from_secs(secs);
    c.put(k, v)
}

fn get(
    all: &BTreeMap<u64, String>,
    via: &[u64],
    k: &[u8],
    secs: u64,
) -> Result<Option<String>, ClientError> {
    let mut c = Client::new(addrs(all, via, 1));
    c.timeout = Duration::from_secs(secs);
    c.get(k)
        .map(|v| v.map(|b| String::from_utf8_lossy(&b).into_owned()))
}

/// The caught-up leader of `shard` among `nodes`, at a term above `above`.
fn leader_among(all: &BTreeMap<u64, String>, shard: u64, nodes: &[u64], above: u64) -> StatusInfo {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        for n in nodes {
            if let Some(s) = st(&all[n], shard) {
                if s.is_leader && s.term > above {
                    return s;
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "no leader of shard {shard} among {nodes:?} above term {above}"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
}

/// Make node `to` lead `shard` (among `nodes`) at a term above `above`.
fn lead(all: &BTreeMap<u64, String>, shard: u64, nodes: &[u64], to: u64, above: u64) -> StatusInfo {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let s = leader_among(all, shard, nodes, 0);
        if s.id == to && s.term > above {
            return s;
        }
        assert!(
            Instant::now() < deadline,
            "node {to} never led shard {shard}"
        );
        // Asked of the leader; a leader that already is `to` is asked
        // to hand it over and back to get a later term.
        let want = if s.id == to {
            *nodes.iter().find(|n| **n != to).unwrap()
        } else {
            to
        };
        let mut c = Client::new(vec![shard_addr(&all[&s.id], shard).unwrap()]);
        c.timeout = Duration::from_secs(2);
        let _ = c.call(RequestKind::TransferLeader { to: want });
        std::thread::sleep(Duration::from_millis(300));
    }
}

fn conf(all: &BTreeMap<u64, String>, via: &[u64], shard: u64, kind: u8, node: u64, addr: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut c = Client::new(addrs(all, via, shard));
        c.timeout = Duration::from_secs(5);
        match c.call(RequestKind::ConfChange {
            kind,
            node,
            addr: addr.to_string(),
        }) {
            Ok(ResponseBody::Ok) => return,
            other => assert!(
                Instant::now() < deadline,
                "conf change {kind} {node}: {other:?}"
            ),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn chaos(base: &str, from: Vec<u64>, stall_ms: u64) {
    chaos_on(base, 1, from, stall_ms);
}

fn chaos_on(base: &str, shard: u64, from: Vec<u64>, stall_ms: u64) {
    let mut c = Client::new(vec![shard_addr(base, shard).unwrap()]);
    c.rpc_timeout = Duration::from_secs(2);
    c.chaos(from, stall_ms).unwrap();
}

/// Start node `id`: with the test cluster's settings, or (`prod`) with
/// `NodeConfig::new`'s own (10 ms ticks, election 15, check-quorum, sync)
/// plus the chaos endpoint.
fn start(cl: &mut Cluster, id: u64, nodes: BTreeMap<u64, String>, join: bool, prod: bool) {
    if !prod {
        cl.start_node(id, nodes, join);
        return;
    }
    cl.configs.insert(id, (nodes.clone(), join));
    let mut cfg = NodeConfig::new(id, cl.dir.path().join(format!("n{id}")), nodes);
    cfg.chaos = true;
    cfg.join = join;
    cl.running.insert(id, Node::start(cfg).unwrap());
}

/// What one run of the deposed-leader schedule ended with.
#[derive(Debug, Default)]
struct Outcome {
    /// Node 3 hosts shard 1 again.
    founded: bool,
    /// Node 1 acknowledged a write after the move.
    stale_put_ok: bool,
    /// Node 1 and the real group (nodes 2 and 4) both acknowledged a
    /// write of the same key.
    two_leaders: bool,
    /// Reads of that key through node 1 and through the real group
    /// return different values.
    diverged: bool,
    /// Node 1 read the value the real group overwrote after the move.
    stale_read: bool,
    /// Node 3's answer to the hand-sent request (deterministic mode).
    answer: Option<Result<ResponseBody, ClientError>>,
}

/// The verifier's schedule. Nodes 1-3 host shard 1; node 3 stops and node
/// 1 leads at a term node 3 never sees; node 1's shard-1 replica is cut
/// off from 2, 3 and 4 (Raft frames only); node 3 returns, node 2 is
/// elected, node 3's replica is moved to node 4 and retired; then node 1
/// can reach node 3 again, still not 2 or 4.
///
/// `stall_ms == 0`: node 1 runs with check-quorum off (so it keeps
/// leading, deterministically) and the test sends `FoundReplica` at node
/// 1's term by hand. Otherwise every node runs production settings and
/// node 1's loop sleeps `stall_ms` in its next log sync, so it wakes as
/// leader after the move. Node 1's own probe asks node 3 only if it fires
/// in the few hundred ms before check-quorum steps node 1 down, so the
/// test also sends the request node 1 would send, by hand, the moment
/// node 1 answers `Status` as leader again: the window forced open.
fn deposed_leader_schedule(stall_ms: u64) -> Outcome {
    let prod = stall_ms > 0;
    let all = free_bases(4, 6);
    let first3: BTreeMap<u64, String> = all
        .iter()
        .filter(|(id, _)| **id <= 3)
        .map(|(k, v)| (*k, v.clone()))
        .collect();
    let mut cl = Cluster::new(10_000);
    cl.check_quorum = prod;
    start(&mut cl, 1, first3.clone(), false, prod);
    cl.check_quorum = true;
    start(&mut cl, 2, first3.clone(), false, prod);
    start(&mut cl, 3, first3.clone(), false, prod);
    let mut admin = Admin::new(ShardMap::single(first3.clone()));
    assert_eq!(admin.split(b"g").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    put(&all, &[1, 2, 3], b"ga", b"before", 10).unwrap();

    // Node 3 goes down; node 1 is elected in a term node 3 never sees.
    cl.stop(3);
    let before = leader_among(&all, 1, &[1, 2], 0);
    let t = lead(&all, 1, &[1, 2], 1, before.term);
    let m3 = t.progress.iter().find(|(n, _)| *n == 3).map(|(_, m)| *m);
    assert_eq!(m3, Some(0), "node 3 must be silent to node 1: {t:?}");

    if prod {
        chaos(&all[&1], vec![2, 3, 4], stall_ms);
        // A write makes node 1's loop reach the log sync and sleep there.
        let a = all.clone();
        std::thread::spawn(move || {
            let _ = put(&a, &[1], b"gz", b"stalls node 1", 1);
        });
    } else {
        chaos(&all[&1], vec![2, 3, 4], 0);
    }
    let cut_at = Instant::now();

    start(&mut cl, 3, first3.clone(), false, prod);
    leader_among(&all, 1, &[2, 3], t.term);

    // Move node 3's replica to node 4 by hand, through nodes 2 and 3.
    start(&mut cl, 4, all.clone(), true, prod);
    let mut c40 = Client::new(vec![shard_addr(&all[&4], 0).unwrap()]);
    c40.timeout = Duration::from_secs(20);
    assert_eq!(
        c40.call(RequestKind::HostShard { shard: 1 }).unwrap(),
        ResponseBody::Ok
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while st(&all[&4], 1).is_none() {
        assert!(Instant::now() < deadline, "node 4 never hosted shard 1");
        std::thread::sleep(Duration::from_millis(30));
    }
    conf(&all, &[2, 3], 1, 1, 4, &all[&4]);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let s = leader_among(&all, 1, &[2, 3], t.term);
        let m = s.progress.iter().find(|(n, _)| *n == 4).map(|(_, m)| *m);
        if m.is_some_and(|m| m >= s.commit) {
            break;
        }
        assert!(Instant::now() < deadline, "learner 4 never caught up");
        std::thread::sleep(Duration::from_millis(30));
    }
    conf(&all, &[2, 3], 1, 0, 4, &all[&4]);
    let deadline = Instant::now() + Duration::from_secs(20);
    while !st(&all[&4], 1).is_some_and(|s| s.voters.contains(&4)) {
        assert!(Instant::now() < deadline, "node 4 never saw its promotion");
        std::thread::sleep(Duration::from_millis(30));
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let s = leader_among(&all, 1, &[2, 3, 4], t.term);
        if s.id != 3 {
            break;
        }
        assert!(Instant::now() < deadline, "leadership never left node 3");
        let mut c = Client::new(vec![shard_addr(&all[&3], 1).unwrap()]);
        c.timeout = Duration::from_secs(2);
        let _ = c.call(RequestKind::TransferLeader { to: 2 });
        std::thread::sleep(Duration::from_millis(300));
    }
    conf(&all, &[2, 4], 1, 2, 3, "");
    let mut c31 = Client::new(vec![shard_addr(&all[&3], 1).unwrap()]);
    c31.timeout = Duration::from_secs(5);
    let _ = c31.call(RequestKind::Retire);
    cl.wait_shards(3, &[0]);
    let real = leader_among(&all, 1, &[2, 4], t.term);
    assert!(!real.voters.contains(&3), "{real:?}");
    put(&all, &[2, 4], b"ga", b"after the move", 10).unwrap();

    // Node 1 may exchange Raft frames with node 3 again, not with 2 or 4.
    chaos(&all[&1], vec![2, 4], 0);
    let mut out = Outcome::default();
    if prod {
        // Until node 1's stall ends, then two probe rounds.
        let left = Duration::from_millis(stall_ms).saturating_sub(cut_at.elapsed());
        let deadline = Instant::now() + left + Duration::from_millis(2500);
        let mut sent = None;
        while !cl.shards_of(3).contains(&1) && Instant::now() < deadline {
            if sent.is_none() && st(&all[&1], 1).is_some_and(|s| s.is_leader && s.term == t.term) {
                let b = all[&3].clone();
                let term = t.term;
                sent = Some(std::thread::spawn(move || found(&b, 1, term)));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        out.answer = sent.map(|h| h.join().unwrap());
    } else {
        out.answer = Some(found(&all[&3], 1, t.term));
        std::thread::sleep(Duration::from_millis(500));
    }
    out.founded = cl.shards_of(3).contains(&1);
    if out.founded {
        // Time for node 1 to send the founded replica its snapshot.
        std::thread::sleep(Duration::from_millis(1500));
    }
    let stale_put = put(&all, &[1], b"gb", b"acknowledged by node 1", 3);
    out.stale_put_ok = stale_put.is_ok();
    if out.stale_put_ok {
        let real_put = put(&all, &[2, 4], b"gb", b"acknowledged by the real group", 5);
        out.two_leaders = real_put.is_ok();
        let g1 = get(&all, &[1], b"gb", 3);
        let g2 = get(&all, &[2, 4], b"gb", 5);
        out.diverged = matches!((&g1, &g2), (Ok(a), Ok(b)) if a != b);
        out.stale_read = matches!(get(&all, &[1], b"ga", 3), Ok(Some(v)) if v == "before");
    }
    out
}

/// The verifier's repro with check-quorum off on node 1, so node 1 keeps
/// leading its stale configuration at term `t`. At 682dd2f node 3 took
/// node 1's word alone, founded shard 1, and node 1 acknowledged writes
/// through it while node 2 led at a later term: two leaders, diverging
/// values, a stale read. Now node 3 refuses: it retired its replica.
#[test]
fn a_deposed_leader_cannot_found_a_retired_replica_and_regain_a_quorum() {
    let out = deposed_leader_schedule(0);
    assert!(
        !out.founded && !out.stale_put_ok,
        "node 3 founded shard 1 again and node 1 regained a quorum: {out:?}"
    );
    assert_refused(out.answer.as_ref().unwrap(), "tombstone");
}

/// Nodes 1-3; node 3 misses the split that makes shard 2, and its parent
/// is merged away. Node 1 leads shard 2 with check-quorum off, and node 2
/// stops: the only replica node 3 can reach is the leader. One voter's
/// word is not a quorum, so node 3 does not found.
#[test]
fn a_node_that_reaches_only_the_leader_does_not_found() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    cl.check_quorum = false;
    cl.start_node(1, nodes.clone(), false);
    cl.check_quorum = true;
    for id in 2..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    assert_eq!(admin.split(b"g").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    cl.stop(3);
    assert_eq!(admin.split(b"p").unwrap(), 2);
    assert_eq!(admin.merge(0).unwrap(), 1);
    for id in 1..=2 {
        cl.wait_shards(id, &[0, 2]);
    }
    let s = lead(&nodes, 2, &[1, 2], 1, 0);
    assert!(s.voters.contains(&3), "{s:?}");
    cl.stop(2);
    cl.restart(3);
    let r = found(&nodes[&3], 2, s.term);
    assert_refused(&r, "no quorum");
    assert_refused(&r, "1 of the 3 voters");
    std::thread::sleep(Duration::from_secs(1));
    assert!(!cl.shards_of(3).contains(&2), "{:?}", cl.shards_of(3));
}

/// As above with node 2 up, but node 2's replica of shard 2 is cut off
/// from node 1 (Raft frames): node 2 stays at node 1's term but no longer
/// follows it (a pre-candidate, leader unknown). Node 1 still lists node 3
/// as a voter at that term, and node 2 lists it too, but only a voter
/// that reports the same leader confirms: one of three is no quorum.
#[test]
fn a_voter_that_does_not_follow_the_leader_does_not_confirm_it() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    cl.check_quorum = false;
    cl.start_node(1, nodes.clone(), false);
    cl.check_quorum = true;
    for id in 2..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    assert_eq!(admin.split(b"g").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    cl.stop(3);
    assert_eq!(admin.split(b"p").unwrap(), 2);
    assert_eq!(admin.merge(0).unwrap(), 1);
    for id in 1..=2 {
        cl.wait_shards(id, &[0, 2]);
    }
    let s = lead(&nodes, 2, &[1, 2], 1, 0);
    chaos_on(&nodes[&2], 2, vec![1], 0);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let f = st(&nodes[&2], 2).unwrap();
        if f.leader == 0 {
            assert_eq!(f.term, s.term, "{f:?}");
            assert!(f.voters.contains(&3), "{f:?}");
            break;
        }
        assert!(Instant::now() < deadline, "node 2 still follows: {f:?}");
        std::thread::sleep(Duration::from_millis(30));
    }
    cl.restart(3);
    let r = found(&nodes[&3], 2, s.term);
    assert_refused(&r, "no quorum: 1 of the 3 voters");
    std::thread::sleep(Duration::from_secs(1));
    assert!(!cl.shards_of(3).contains(&2), "{:?}", cl.shards_of(3));
}

/// As above, but leadership passes from one node to the other (a later
/// term) and the new leader stops: the request carries the first
/// leader's term, and the remaining replica, a follower with no leader,
/// reports the later term. That alone refuses.
#[test]
fn a_replica_at_a_later_term_refuses_the_request_even_if_it_is_not_a_leader() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    assert_eq!(admin.split(b"g").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    cl.stop(3);
    assert_eq!(admin.split(b"p").unwrap(), 2);
    assert_eq!(admin.merge(0).unwrap(), 1);
    for id in 1..=2 {
        cl.wait_shards(id, &[0, 2]);
    }
    let first = lead(&nodes, 2, &[1, 2], 1, 0);
    let second = lead(&nodes, 2, &[1, 2], 2, first.term);
    cl.stop(2);
    let deadline = Instant::now() + Duration::from_secs(20);
    let s1 = loop {
        let s = st(&nodes[&1], 2).unwrap();
        if !s.is_leader && s.leader == 0 {
            break s;
        }
        assert!(
            Instant::now() < deadline,
            "node 1 still sees a leader: {s:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(s1.term >= second.term && s1.term > first.term, "{s1:?}");
    cl.restart(3);
    let r = found(&nodes[&3], 2, first.term);
    assert_refused(
        &r,
        &format!(
            "node 1 reports term {}, above the request's term {}",
            s1.term, first.term
        ),
    );
    std::thread::sleep(Duration::from_secs(1));
    assert!(!cl.shards_of(3).contains(&2), "{:?}", cl.shards_of(3));
}

/// Node 3's replica of shard 1 is moved to node 4 (node 3 retires it),
/// then node 3 is added back as a voter by a bare conf change, with no
/// replica hosted: a caught-up leader and a quorum of its voters list
/// node 3, but node 3 retired that shard, and a node that forgot what its
/// replica promised does not found one from nothing. The tombstone
/// survives a restart.
#[test]
fn a_node_with_a_tombstone_does_not_found_even_when_a_quorum_confirms() {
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
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    cl.start_node(4, all.clone(), true);
    admin.add_node(4, &all[&4]);
    admin.move_replica(1, 3, 4).unwrap();
    cl.wait_shards(3, &[0]);
    conf(&all, &[1, 2, 4], 1, 0, 3, &all[&3]);
    cl.stop(3);
    cl.restart(3);
    let deadline = Instant::now() + Duration::from_secs(20);
    let s = loop {
        let (_, s) = admin.leader(1).unwrap();
        let others: Vec<u64> = s.voters.iter().copied().filter(|v| *v != 3).collect();
        let confirm = others
            .iter()
            .filter_map(|n| st(&all[n], 1))
            .filter(|f| f.term == s.term && f.leader == s.id && f.voters.contains(&3))
            .count();
        if s.voters.contains(&3) && confirm == others.len() {
            break s;
        }
        assert!(Instant::now() < deadline, "no quorum lists node 3: {s:?}");
        std::thread::sleep(Duration::from_millis(50));
    };
    let r = found(&all[&3], 1, s.term);
    assert_refused(&r, "tombstone");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(cl.shards_of(3), vec![0]);
}

/// The tombstone gates only `FoundReplica`: moving a replica back to a
/// node that once hosted the shard (admin `HostShard`, learner, promote)
/// still works, and the moved-back replica serves the group's data.
#[test]
fn a_replica_moves_back_to_a_node_that_once_hosted_the_shard() {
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
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    cl.start_node(4, all.clone(), true);
    admin.add_node(4, &all[&4]);
    admin.move_replica(1, 3, 4).unwrap();
    cl.wait_shards(3, &[0]);
    put(&all, &[1, 2, 4], b"gm", b"written while node 3 was off", 10).unwrap();
    admin.move_replica(1, 4, 3).unwrap();
    cl.wait_shards(3, &[0, 1]);
    cl.wait_shards(4, &[0]);
    let (_, s) = admin.leader(1).unwrap();
    assert!(s.voters.contains(&3) && !s.voters.contains(&4), "{s:?}");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mine = st(&all[&3], 1);
        if mine.as_ref().is_some_and(|m| m.applied >= s.commit) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "node 3 never caught up: {mine:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let l = lead(&all, 1, &[1, 2, 3], 3, 0);
    assert_eq!(l.id, 3);
    assert_eq!(
        get(&all, &[3], b"gm", 10).unwrap().as_deref(),
        Some("written while node 3 was off")
    );
}

/// A re-add of a shard to a node that holds its tombstone, while that node
/// is down: the admin's first step (`HostShard` on the destination) fails
/// and nothing is committed; once the node is back, running the move
/// again (what `resume` does) creates the replica through the admin path,
/// tombstone or not.
#[test]
fn a_re_add_to_a_tombstoned_node_that_is_down_fails_cleanly_and_a_rerun_finishes_it() {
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
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    cl.start_node(4, all.clone(), true);
    admin.add_node(4, &all[&4]);
    admin.move_replica(1, 3, 4).unwrap();
    cl.wait_shards(3, &[0]);
    assert!(cl.dir.path().join("n3").join("tombstone-1").exists());
    cl.stop(3);
    admin.timeout = Duration::from_secs(3);
    let e = admin.move_replica(1, 4, 3).unwrap_err().to_string();
    let (_, s) = admin.leader(1).unwrap();
    assert!(
        !s.voters.contains(&3) && !s.learners.contains(&3),
        "a failed re-add changed the group: {s:?} ({e})"
    );
    cl.restart(3);
    admin.timeout = Duration::from_secs(20);
    admin.move_replica(1, 4, 3).unwrap();
    cl.wait_shards(3, &[0, 1]);
    cl.wait_shards(4, &[0]);
    let (_, s) = admin.leader(1).unwrap();
    assert!(s.voters.contains(&3) && !s.voters.contains(&4), "{s:?}");
}

/// Moving a replica back when the group's log holds more than one append
/// message's worth of entries (256) between the move off and the move
/// back: the new replica applies its old removal from the first batches,
/// before it has received the entry that adds it again, and must not
/// retire on it.
#[test]
fn a_replica_moves_back_across_a_long_log() {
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
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    cl.start_node(4, all.clone(), true);
    admin.add_node(4, &all[&4]);
    admin.move_replica(1, 3, 4).unwrap();
    cl.wait_shards(3, &[0]);
    let mut c = Client::new(addrs(&all, &[1, 2, 4], 1));
    c.timeout = Duration::from_secs(10);
    for i in 0..600 {
        c.put(format!("h{i:04}").as_bytes(), b"v").unwrap();
    }
    admin.move_replica(1, 4, 3).unwrap();
    cl.wait_shards(3, &[0, 1]);
    let (_, s) = admin.leader(1).unwrap();
    assert!(s.voters.contains(&3) && s.commit > 600, "{s:?}");
    let l = lead(&all, 1, &[1, 2, 3], 3, 0);
    assert_eq!(l.id, 3);
    assert_eq!(get(&all, &[3], b"h0599", 10).unwrap().as_deref(), Some("v"));
}

/// Nodes 1-3 host shard 1, led by node 1. Node 3 is removed by a bare
/// conf change, with no `Retire` sent. A leader drops a removed voter as
/// soon as it applies the removal, so the removed replica normally never
/// hears that its removal committed (the admin's `Retire` retires it); to
/// make it hear, node 1 holds its applies until node 3 has the commit.
/// Node 3's replica then applies its own removal and, with nothing after
/// it adding node 3 again, retires: its directory goes and its tombstone
/// is written. `down`: node 3 holds its applies too, goes down with the
/// removal committed but not applied, and applies it on restart.
fn removed_replica_retires(down: bool) {
    let all = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, all.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(all.clone()));
    assert_eq!(admin.split(b"g").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let l = lead(&all, 1, &[1, 2, 3], 1, 0);
    assert!(cl.running[&1].hold_apply(1, true));
    if down {
        assert!(cl.running[&3].hold_apply(1, true));
    }
    // Answered at apply, which node 1 holds: sent from a thread.
    let a = all.clone();
    let remover = std::thread::spawn(move || {
        let mut c = Client::new(vec![shard_addr(&a[&1], 1).unwrap()]);
        c.timeout = Duration::from_secs(20);
        c.call(RequestKind::ConfChange {
            kind: 2,
            node: 3,
            addr: String::new(),
        })
    });
    // Node 3 hears the removal committed (node 1 still sends to it).
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        // Not holding its applies, node 3 may retire as soon as it hears.
        let s3 = st(&all[&3], 1);
        if s3.as_ref().is_some_and(|s| s.commit > l.commit) || !cl.shards_of(3).contains(&1) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "node 3 never heard the commit: {s3:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    if down {
        assert_eq!(cl.shards_of(3), vec![0, 1]);
        cl.stop(3);
        assert!(cl.running[&1].hold_apply(1, false));
        cl.restart(3);
    }
    // The node stops the replica, then removes its directory.
    let n3 = cl.dir.path().join("n3");
    let deadline = Instant::now() + Duration::from_secs(10);
    while cl.shards_of(3) != vec![0] || n3.join("shard-1").exists() {
        assert!(
            Instant::now() < deadline,
            "node 3 never retired its removed replica: {:?}",
            cl.shards_of(3)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(n3.join("tombstone-1").exists());
    assert!(cl.running[&1].hold_apply(1, false));
    // Its client may have resent while the first was held ("membership
    // change in progress"): the group's own view is what counts.
    let _ = remover.join();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !admin.leader(1).is_ok_and(|(_, s)| s.voters == [1, 2]) {
        assert!(
            Instant::now() < deadline,
            "the removal never applied on node 1"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
}

#[test]
fn a_removed_replica_retires_on_applying_its_removal() {
    removed_replica_retires(false);
}

#[test]
fn a_replica_down_before_applying_its_removal_retires_after_restart() {
    removed_replica_retires(true);
}

/// The schedule at production settings, node 1 stalled about 4.8 s in a
/// log sync (randomized 4.3-5.3 s per run), `FR_STRESS_RUNS` runs (default
/// 30). Counts founded replicas, writes acknowledged by node 1 after the
/// move, two leaders acknowledging the same key, diverged values and stale
/// reads; all must be zero. Run by hand: `cargo test --release --test
/// found_replica_quorum -- --ignored --nocapture`.
#[test]
#[ignore]
fn stress_a_stalled_deposed_leader_never_regains_a_quorum() {
    let runs: u64 = std::env::var("FR_STRESS_RUNS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);
    let seed: u64 = std::env::var("FR_STRESS_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(155);
    let mut x = seed;
    let mut n = [0u64; 5];
    for run in 0..runs {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let stall = 4300 + (x >> 33) % 1001;
        let t0 = Instant::now();
        let o = deposed_leader_schedule(stall);
        let flags = [
            o.founded,
            o.stale_put_ok,
            o.two_leaders,
            o.diverged,
            o.stale_read,
        ];
        for (c, f) in n.iter_mut().zip(flags) {
            *c += f as u64;
        }
        let answer = match &o.answer {
            None => "none (node 1 never answered as leader)".to_string(),
            Some(Ok(b)) => format!("{b:?}"),
            Some(Err(e)) => format!("{e:?}"),
        };
        println!(
            "RUN {run} stall_ms={stall} founded={} stale_put_ok={} two_leaders={} diverged={} stale_read={} secs={:.1} answer={answer}",
            o.founded,
            o.stale_put_ok,
            o.two_leaders,
            o.diverged,
            o.stale_read,
            t0.elapsed().as_secs_f64()
        );
    }
    println!(
        "TOTAL runs={runs} seed={seed} founded={} stale_put_ok={} two_leaders={} diverged={} stale_read={}",
        n[0], n[1], n[2], n[3], n[4]
    );
    assert_eq!(
        n, [0; 5],
        "founded, stale_put_ok, two_leaders, diverged, stale_read"
    );
}
