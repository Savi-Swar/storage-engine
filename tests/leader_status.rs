//! A replica's `Status` says `is_leader` only once that leader has applied
//! the first entry of its own term. Before that its applied state (bounds,
//! freeze and merge state) can lag entries an earlier leader committed and
//! acknowledged, and an admin reading it would act on a range the group no
//! longer has.
//!
//! Deterministic: the `hold_apply` failpoint keeps one follower from
//! applying anything while a split commits and while it then wins a
//! leadership transfer, so for as long as the test needs it is the Raft
//! leader with the pre-split range in its engine.

mod common;

use common::{free_bases, Cluster};
use lsm::replicated::{
    Admin, Client, ClientError, RequestKind, ResponseBody, ShardMap, ShardedClient,
};
use std::time::{Duration, Instant};

/// The node whose shard-0 replica is the Raft leader (raw role, not the
/// `Status` reply), if any.
fn raft_leader(cl: &Cluster) -> Option<u64> {
    cl.running
        .iter()
        .find(|(_, n)| n.status(0).is_some_and(|s| s.is_leader()))
        .map(|(id, _)| *id)
}

#[test]
fn a_new_leader_is_not_reported_leader_until_it_has_applied_its_term() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    // A 2 to 4 s election timeout (400 to 800 ticks), as in slow_disk.rs:
    // the test moves leadership by transfer only, and with the default 50
    // to 100 ms a loaded runner let a follower time out on node x and elect
    // a node that had applied the split, which then reported leader (the
    // merge below found it, or leadership moved off x). Role traces of 4
    // such failures, 3 at PR 166's head and 1 on main c9e5494, under 8 busy
    // loops on a 4-vCPU runner: offload 50863340773.
    cl.election_tick = 400;
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    // The 2 to 4 s election is waited for in ticks; the client's timeout
    // below then covers its request, not the election (PR 186's sweep).
    cl.wait_for_leader(0);
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut data = ShardedClient::new(admin.map.clone());
    data.timeout = Duration::from_secs(20);
    for k in ["a", "f", "m", "q", "z"] {
        data.put(k.as_bytes(), b"v").unwrap();
    }
    let (old, _) = admin.leader(0).unwrap();
    let x = (1..=3).find(|n| *n != old).unwrap();

    // 1. Node x stops applying. The split commits and applies on the
    //    others; x appends it but keeps the pre-split range.
    assert!(cl.running[&x].hold_apply(0, true), "chaos is on in tests");
    assert_eq!(admin.split(b"m").unwrap(), 1);
    let held_at = cl.running[&x]
        .status(0)
        .unwrap()
        .applied
        .load(std::sync::atomic::Ordering::Relaxed);

    // 2. Node x becomes the Raft leader while still held.
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut asked = Instant::now() - Duration::from_secs(1);
    while raft_leader(&cl) != Some(x) {
        assert!(Instant::now() < deadline, "node {x} never took over");
        if asked.elapsed() >= Duration::from_millis(500) {
            asked = Instant::now();
            if let Some(l) = raft_leader(&cl) {
                let mut c = Client::new(vec![nodes[&l].clone()]);
                c.timeout = Duration::from_secs(2);
                let _ = c.call(RequestKind::TransferLeader { to: x });
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // 3. While held: x leads in Raft and its engine has the pre-split
    //    range, but its Status does not say leader, and no other replica
    //    does either.
    // Its commit index covers the split once it has heard it committed
    // (from the old leader, or by committing its own term's first entry).
    let deadline = Instant::now() + Duration::from_secs(20);
    let s = loop {
        let s = admin.status(x, 0).unwrap();
        if s.commit > held_at {
            break s;
        }
        assert!(
            Instant::now() < deadline,
            "x never learned the commit: {s:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(raft_leader(&cl), Some(x), "leadership moved off {x}");
    assert!(
        !s.is_leader,
        "a leader that has not applied its term: {s:?}"
    );
    assert_eq!(s.leader, x);
    assert_eq!(s.applied, held_at, "x applied something while held");
    assert!(s.commit > s.applied, "{s:?}");
    assert_eq!((s.start.as_slice(), s.end.as_slice()), (&b""[..], &b""[..]));
    for n in 1..=3 {
        assert!(!admin.status(n, 0).unwrap().is_leader, "node {n}");
    }

    // So an admin finds no leader to read a range from: a merge of the
    // split's halves (file-based path, map as after the split) fails
    // instead of taking the pre-split range for "already merged", and
    // changes nothing: the right shard is neither frozen nor retired.
    let mut merger = Admin::new(admin.map.clone());
    merger.timeout = Duration::from_secs(2);
    let e = merger.merge(0).unwrap_err().to_string();
    assert!(e.contains("shard 0 has no leader"), "{e}");
    assert_eq!(merger.map, admin.map, "the merge recorded something");
    // Shard 1, the split's child, holds its own first election (2 to 4 s
    // of ticks) on the replicas that applied the split: waited in ticks.
    cl.wait_for_leader(1);
    let (_, right) = admin.leader(1).unwrap();
    assert!(!right.frozen && !right.merging, "{right:?}");
    for n in (1..=3).filter(|n| *n != x) {
        let r = admin.status(n, 1).unwrap();
        assert!(!r.frozen, "node {n}'s shard 1: {r:?}");
    }
    assert_eq!(raft_leader(&cl), Some(x), "leadership moved off {x}");

    // 4. Released: x applies the split and its own term's first entry,
    //    and only then says leader, with the post-split range.
    assert!(cl.running[&x].hold_apply(0, false));
    let deadline = Instant::now() + Duration::from_secs(20);
    let s = loop {
        let s = admin.status(x, 0).unwrap();
        if s.is_leader {
            break s;
        }
        assert!(Instant::now() < deadline, "x never reported leader: {s:?}");
        assert_eq!(raft_leader(&cl), Some(x), "leadership moved off {x}");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(
        (s.start.as_slice(), s.end.as_slice()),
        (&b""[..], &b"m"[..])
    );
    assert!(s.applied > held_at);

    // And the same merge now runs for real.
    merger.timeout = Duration::from_secs(20);
    assert_eq!(merger.merge(0).unwrap(), 1);
    let (_, s) = merger.leader(0).unwrap();
    assert_eq!((s.start.as_slice(), s.end.as_slice()), (&b""[..], &b""[..]));
    let mut c = ShardedClient::new(merger.map.clone());
    c.timeout = Duration::from_secs(20);
    assert_eq!(c.scan(b"", None, 100).unwrap().len(), 5);
    drop(cl);
}

/// Raft's rule for membership changes: a new leader proposes none until it
/// has committed an entry of its own term. Here membership takes effect when
/// an entry is applied, so the server waits until the leader has applied its
/// own no-op (`leader_caught_up`): until then a configuration change an
/// earlier leader committed may not be in effect on it, and the core's
/// one-change-at-a-time guard (`has_pending_conf`) starts over at election.
/// The admin tool already waits for that (`Status::is_leader`); this checks
/// the server refuses on its own, and that the refusal is one the admin
/// retries ("in progress").
#[test]
fn a_new_leader_refuses_a_membership_change_until_it_has_applied_its_own_noop() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    // Leadership moves by transfer only, as in the test above.
    cl.election_tick = 400;
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    cl.wait_for_leader(0);
    let admin = Admin::new(ShardMap::single(nodes.clone()));
    let (old, _) = admin.leader(0).unwrap();
    let x = (1..=3).find(|n| *n != old).unwrap();

    // Node x stops applying, then becomes the Raft leader: it appends its
    // own no-op but cannot apply it.
    assert!(cl.running[&x].hold_apply(0, true), "chaos is on in tests");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut asked = Instant::now() - Duration::from_secs(1);
    while raft_leader(&cl) != Some(x) {
        assert!(Instant::now() < deadline, "node {x} never took over");
        if asked.elapsed() >= Duration::from_millis(500) {
            asked = Instant::now();
            if let Some(l) = raft_leader(&cl) {
                let mut c = Client::new(vec![nodes[&l].clone()]);
                c.timeout = Duration::from_secs(2);
                let _ = c.call(RequestKind::TransferLeader { to: x });
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let held = admin.status(x, 0).unwrap();
    assert!(!held.is_leader && held.leader == x, "{held:?}");

    // A membership change sent straight to x is refused, not proposed.
    let learner = ConfChange {
        kind: 1,
        node: 9,
        addr: "127.0.0.1:9".into(),
    };
    let mut c = Client::new(vec![nodes[&x].clone()]);
    c.timeout = Duration::from_secs(5);
    let refusal = match c.call(learner.request()) {
        Ok(ResponseBody::Error(e)) | Err(ClientError::Rejected(e)) => e,
        other => {
            panic!("a leader that has not applied its no-op took a membership change: {other:?}")
        }
    };
    assert!(refusal.contains("in progress"), "{refusal}");
    assert_eq!(raft_leader(&cl), Some(x), "leadership moved off {x}");
    let s = admin.status(x, 0).unwrap();
    assert_eq!(s.applied, held.applied, "x applied something while held");
    // Had x proposed it, the two replicas that are not held would apply
    // it within a few heartbeats and list node 9 as a learner.
    std::thread::sleep(Duration::from_secs(1));
    for n in 1..=3 {
        let r = admin.status(n, 0).unwrap();
        assert!(
            !r.learners.contains(&9),
            "node {n} applied the change: {r:?}"
        );
    }

    // Released: x applies its no-op, and the same change goes through.
    assert!(cl.running[&x].hold_apply(0, false));
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match c.call(learner.request()) {
            Ok(ResponseBody::Ok) => break,
            Ok(ResponseBody::Error(e)) | Err(ClientError::Rejected(e))
                if e.contains("in progress") => {}
            other => panic!("after release: {other:?}"),
        }
        assert!(Instant::now() < deadline, "the change never applied");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(admin.status(x, 0).unwrap().is_leader);
    drop(cl);
}

struct ConfChange {
    kind: u8,
    node: u64,
    addr: String,
}

impl ConfChange {
    fn request(&self) -> RequestKind {
        RequestKind::ConfChange {
            kind: self.kind,
            node: self.node,
            addr: self.addr.clone(),
        }
    }
}
