//! Membership changes over the wire, the placement driver and shard merge,
//! on real nodes over localhost TCP:
//!
//! - a fourth node joins empty, the driver moves replicas onto it (learner,
//!   catch-up, promote, leader transfer, remove, retire) until counts are
//!   balanced, the moved replicas serve reads from their own engines, and
//!   everything survives a full restart;
//! - shards split by size at the leader's middle key;
//! - a shard merges into its left neighbour while a writer keeps writing
//!   to both, and no acknowledged write is lost; a client whose map still
//!   has the merged shard finds the range again.

use lsm::replicated::transport::{read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
use lsm::replicated::txn::{Read, TxnOp, TxnReply};
use lsm::replicated::{
    Admin, Client, Request, RequestKind, Response, ResponseBody, Session, ShardMap, ShardedClient,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod common;
use common::{free_bases, Cluster};

fn key(i: usize) -> Vec<u8> {
    format!("k{i:04}").into_bytes()
}

fn big(i: usize) -> Vec<u8> {
    format!("{i:0>200}").into_bytes()
}

fn client(map: &ShardMap) -> ShardedClient {
    let mut c = ShardedClient::new(map.clone());
    c.timeout = Duration::from_secs(20);
    c
}

#[test]
fn join_split_by_size_rebalance_and_restart() {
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
    let original_map = admin.map.clone();
    let mut c = client(&admin.map);
    for i in 0..400 {
        c.put(&key(i), &big(i)).unwrap();
    }

    // Split by size: one shard over the threshold, split at its middle key.
    let (_, s) = admin.leader(0).unwrap();
    assert!(s.approx_bytes > 50_000, "{} bytes", s.approx_bytes);
    assert!(!s.split_key.is_empty());
    let splits = admin.split_large(s.approx_bytes / 2).unwrap();
    assert_eq!(splits, vec![(0, 1)]);
    let at = admin.map.get(1).unwrap().start.clone();
    assert!(
        at > key(50) && at < key(350),
        "split key {:?}",
        String::from_utf8_lossy(&at)
    );
    // And one more by key, for three shards.
    let third = admin.split(&key(380)).unwrap();
    assert_eq!(third, 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }

    // Node 4 joins empty and knows the others.
    cl.start_node(4, all.clone(), true);
    admin.add_node(4, &all[&4]);
    assert_eq!(admin.map.replica_counts()[&4], 0);
    let moves = admin.rebalance().unwrap();
    assert_eq!(moves.len(), 2, "{moves:?}");
    let counts = admin.map.replica_counts();
    let (lo, hi) = (
        counts.values().min().unwrap(),
        counts.values().max().unwrap(),
    );
    assert!(hi - lo <= 1, "{counts:?}");
    for m in &moves {
        assert_eq!(m.to, 4);
        let want: Vec<u64> = admin
            .map
            .shards
            .iter()
            .filter(|s| s.replicas.contains(&m.from))
            .map(|s| s.id)
            .collect();
        // Shard 0's port stays open as an empty replica on every node.
        let mut want = want;
        if !want.contains(&0) {
            want.insert(0, 0);
        }
        cl.wait_shards(m.from, &want);
        // Node 4 is a follower: it learns that the removal of the old
        // replica committed on the next heartbeat or append, so poll its
        // view with a deadline rather than read it once.
        let deadline = Instant::now() + Duration::from_secs(10);
        let st = loop {
            let st = admin.status(4, m.shard).unwrap();
            if (st.voters.contains(&4) && !st.voters.contains(&m.from)) || Instant::now() > deadline
            {
                break st;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(
            st.voters.contains(&4) && !st.voters.contains(&m.from),
            "{st:?}"
        );
        assert_eq!(st.voters.len(), 3);
    }

    // All data reachable; node 4 serves reads of the shards it now holds.
    let mut c = client(&admin.map);
    for i in 0..400 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(big(i)), "key {i}");
    }
    for m in &moves {
        let d = admin.map.get(m.shard).unwrap().clone();
        let mut via4 = Client::new(vec![admin.map.shard_addr(4, m.shard).unwrap()]);
        via4.timeout = Duration::from_secs(10);
        let kvs = via4
            .scan(
                &d.start,
                if d.end.is_empty() { None } else { Some(&d.end) },
                1000,
            )
            .unwrap();
        assert!(!kvs.is_empty(), "node 4 has no rows for shard {}", m.shard);
    }
    for i in 400..450 {
        c.put(&key(i), &big(i)).unwrap();
    }
    // A client still holding the original one-shard, three-node map.
    let mut stale = client(&original_map);
    for i in (0..450).step_by(37) {
        assert_eq!(stale.get(&key(i)).unwrap(), Some(big(i)), "stale key {i}");
    }

    // Full restart: every node reopens exactly its replicas.
    for id in 1..=4 {
        cl.stop(id);
    }
    for id in 1..=4 {
        cl.restart(id);
    }
    for id in 1..=4 {
        let mut want: Vec<u64> = admin
            .map
            .shards
            .iter()
            .filter(|s| s.replicas.contains(&id))
            .map(|s| s.id)
            .collect();
        if !want.contains(&0) {
            want.insert(0, 0);
        }
        assert_eq!(cl.shards_of(id), want, "node {id} after restart");
    }
    let mut c = client(&admin.map);
    let all_rows = c.scan(b"", None, 10_000).unwrap();
    assert_eq!(all_rows.len(), 450);
    for (i, (k, v)) in all_rows.iter().enumerate() {
        assert_eq!((k, v), (&key(i), &big(i)));
    }

    // Automatic mode: with a huge merge threshold one round folds one
    // adjacent pair (whose replica sets differ after the moves) together.
    let before = admin.map.shards.len();
    let report = admin.tick(u64::MAX, u64::MAX / 2).unwrap();
    assert!(report.splits.is_empty(), "{report:?}");
    assert_eq!(report.merges.len(), 1, "{report:?}");
    assert_eq!(admin.map.shards.len(), before - 1);
    let mut c = client(&admin.map);
    let all_rows = c.scan(b"", None, 10_000).unwrap();
    assert_eq!(all_rows.len(), 450);
    for i in (0..450).step_by(13) {
        assert_eq!(
            c.get(&key(i)).unwrap(),
            Some(big(i)),
            "after merge, key {i}"
        );
    }
}

#[test]
fn merge_while_writing_loses_no_acknowledged_write() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = client(&admin.map);
    for i in 0..300 {
        c.put(&key(i), b"0").unwrap();
    }
    assert_eq!(admin.split(&key(150)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let two_shard_map = admin.map.clone();

    // A follower redirects admin writes rather than judging them against
    // its own, possibly lagging, state (it rejected Ingest with "no merge
    // in progress" before the leader check moved ahead of validation).
    //
    // Leadership can move between finding the leader and the request
    // arriving (the "follower" then answers as leader). That is not a
    // follower judging admin writes, so look the leader up again and retry.
    // The probes must leave no trace if a leader takes them: Ingest without
    // a merge in progress is rejected, and MergeEnd names a shard that does
    // not exist (MergeEnd { right: 1 } on a new leader removed shard 1 from
    // shard 0's children, and the merge below then found no neighbour).
    let mut rid = 0u64;
    let mut checked = false;
    for _attempt in 0..20 {
        let (leader, _) = admin.leader(0).unwrap();
        let follower = *[1u64, 2, 3].iter().find(|n| **n != leader).unwrap();
        let mut s =
            std::net::TcpStream::connect(admin.map.shard_addr(follower, 0).unwrap()).unwrap();
        let mut moved = false;
        for kind in [
            RequestKind::Ingest {
                kvs: vec![(key(200), b"x".to_vec())],
            },
            RequestKind::MergeEnd { right: 99 },
        ] {
            rid += 1;
            write_frame(
                &mut s,
                TAG_REQUEST,
                &Request {
                    id: rid,
                    kind,
                    session: None,
                }
                .encode(),
            )
            .unwrap();
            let (tag, payload) = read_frame(&mut s).unwrap();
            assert_eq!(tag, TAG_RESPONSE);
            let r = Response::decode(&payload).unwrap();
            if matches!(r.body, ResponseBody::NotLeader(Some(_))) {
                continue;
            }
            // Only acceptable if this node has become the leader since.
            let now = admin.leader(0).unwrap().0;
            assert_eq!(
                now, follower,
                "follower {follower} answered {:?} while {now} leads",
                r.body
            );
            moved = true;
            break;
        }
        if !moved {
            checked = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        checked,
        "shard 0's leadership kept moving; follower check never ran"
    );

    // A writer on the two-shard map: per key, increasing values; it records
    // what was acknowledged and what was attempted without an answer.
    let stop = Arc::new(AtomicBool::new(false));
    let issued = Arc::new(AtomicU64::new(0));
    let writer = {
        let stop = stop.clone();
        let issued = issued.clone();
        let map = two_shard_map.clone();
        std::thread::spawn(move || {
            let mut w = ShardedClient::new(map);
            w.timeout = Duration::from_secs(3);
            let mut acked: HashMap<usize, u64> = HashMap::new();
            let mut unacked: HashMap<usize, Vec<u64>> = HashMap::new();
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                issued.store(n, Ordering::Relaxed);
                let i = (n as usize * 7) % 300;
                match w.put(&key(i), n.to_string().as_bytes()) {
                    Ok(()) => {
                        acked.insert(i, n);
                    }
                    Err(_) => unacked.entry(i).or_default().push(n),
                }
            }
            (acked, unacked, n)
        })
    };
    // Progress-based, not time-based: the writer must be well under way
    // before the merge and keep going after it, however slow fsync is.
    let wait_for = |n: u64| {
        let deadline = Instant::now() + Duration::from_secs(30);
        while issued.load(Ordering::Relaxed) < n {
            assert!(Instant::now() < deadline, "writer stalled below {n}");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    wait_for(20);
    let t = Instant::now();
    let merged = admin.merge(0).unwrap();
    let merge_ms = t.elapsed().as_millis();
    assert_eq!(merged, 1);
    assert_eq!(admin.map.shards.len(), 1);
    let during = issued.load(Ordering::Relaxed);
    wait_for(during + 20);
    stop.store(true, Ordering::Relaxed);
    let (acked, unacked, total) = writer.join().unwrap();
    assert!(total >= 40, "writer barely ran: {total}");
    eprintln!(
        "merge took {merge_ms} ms; writer issued {total} writes, {} keys acked",
        acked.len()
    );

    for id in 1..=3 {
        cl.wait_shards(id, &[0]);
    }
    let check = |c: &mut ShardedClient| {
        for i in 0..300 {
            let got: u64 = String::from_utf8(c.get(&key(i)).unwrap().unwrap())
                .unwrap()
                .parse()
                .unwrap();
            let last_ack = acked.get(&i).copied().unwrap_or(0);
            // Either the last acknowledged value, or a later attempt whose
            // answer was lost; never older than an acknowledged write.
            let later_attempt = unacked
                .get(&i)
                .is_some_and(|v| v.contains(&got) && got > last_ack);
            assert!(
                got == last_ack || later_attempt,
                "key {i}: read {got}, last acked {last_ack}"
            );
        }
    };
    let mut c = client(&admin.map);
    check(&mut c);
    // The two-shard map still routes the right half to the retired shard;
    // the client finds the left neighbour that absorbed it.
    let mut stale = client(&two_shard_map);
    check(&mut stale);
    assert_eq!(stale.map().shards.len(), 1);
    // Node 1 may be a follower of shard 0 that has not yet applied the
    // merge's last entries: poll its view with a deadline.
    let deadline = Instant::now() + Duration::from_secs(10);
    let st = loop {
        let st = admin.status(1, 0).unwrap();
        if (st.end.is_empty() && !st.merging && !st.frozen) || Instant::now() > deadline {
            break st;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(st.end.is_empty() && !st.merging && !st.frozen, "{st:?}");

    for id in 1..=3 {
        cl.stop(id);
    }
    for id in 1..=3 {
        cl.restart(id);
        assert_eq!(cl.shards_of(id), vec![0]);
    }
    let mut c = client(&admin.map);
    check(&mut c);
    assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 300);
}

fn group(map: &ShardMap, shard: u64) -> Client {
    let mut c = Client::new(map.shard_addrs(map.get(shard).unwrap()));
    c.timeout = Duration::from_secs(20);
    c
}

fn put(k: &[u8], v: &[u8]) -> RequestKind {
    RequestKind::Put {
        key: k.to_vec(),
        value: v.to_vec(),
    }
}

#[test]
fn retried_writes_apply_once_across_split_and_merge() {
    // A write applied by one shard, whose acknowledgement was lost, is
    // retried after the range moved: to the child after a split, to the
    // left neighbour after a merge. The new owner must recognise it.
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let k = key(200);
    let a = Session { id: 0xa, seq: 1 };
    let ok = ResponseBody::Ok;
    assert_eq!(
        group(&admin.map, 0)
            .call_session(put(&k, b"a1"), Some(a))
            .unwrap(),
        ok
    );

    // Split: shard 1 takes the key, with a hard-linked copy of the table.
    assert_eq!(admin.split(&key(150)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let mut c = client(&admin.map);
    c.put(&k, b"other1").unwrap();
    assert_eq!(
        group(&admin.map, 1)
            .call_session(put(&k, b"a1"), Some(a))
            .unwrap(),
        ok
    );
    assert_eq!(c.get(&k).unwrap().as_deref(), Some(&b"other1"[..]));

    // Merge: shard 1 applied b1; the retry reaches shard 0 afterwards.
    let b = Session { id: 0xb, seq: 1 };
    assert_eq!(
        group(&admin.map, 1)
            .call_session(put(&k, b"b1"), Some(b))
            .unwrap(),
        ok
    );
    admin.merge(0).unwrap();
    for id in 1..=3 {
        cl.wait_shards(id, &[0]);
    }
    let mut c = client(&admin.map);
    c.put(&k, b"other2").unwrap();
    assert_eq!(
        group(&admin.map, 0)
            .call_session(put(&k, b"b1"), Some(b))
            .unwrap(),
        ok
    );
    assert_eq!(c.get(&k).unwrap().as_deref(), Some(&b"other2"[..]));
    // Shard 0's own sessions are not lowered by the copy, and new numbers
    // still apply.
    assert_eq!(
        group(&admin.map, 0)
            .call_session(put(&k, b"a1"), Some(a))
            .unwrap(),
        ok
    );
    assert_eq!(c.get(&k).unwrap().as_deref(), Some(&b"other2"[..]));
    let b2 = Session { id: 0xb, seq: 2 };
    assert_eq!(
        group(&admin.map, 0)
            .call_session(put(&k, b"b2"), Some(b2))
            .unwrap(),
        ok
    );
    assert_eq!(c.get(&k).unwrap().as_deref(), Some(&b"b2"[..]));
}

#[test]
fn merge_does_not_resurrect_rows_deleted_after_the_split() {
    // The left shard still holds the right half's pre-split rows in its
    // hard-linked tables; widening its bounds must not make them visible.
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    // Keep the split's hard-linked tables as they are until the merge.
    cl.db_options.disable_auto_compaction = true;
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let mut c = client(&admin.map);
    for i in 60..70 {
        c.delete(&key(i)).unwrap();
    }
    c.put(&key(80), b"new").unwrap();

    // Retire refuses the leader of a live group (a stale map's mistake).
    let (l0, _) = admin.leader(0).unwrap();
    let mut direct = Client::new(vec![admin.map.shard_addr(l0, 0).unwrap()]);
    direct.timeout = Duration::from_secs(5);
    assert!(matches!(
        direct.call(RequestKind::Retire),
        Err(lsm::replicated::ClientError::Rejected(_))
    ));

    // Freeze by hand, as if an admin died right after step 1: the right
    // shard refuses reads too, and a re-run merge resumes from there.
    let stale_admin_map = admin.map.clone();
    let mut right = Client::new(admin.map.shard_addrs(admin.map.get(1).unwrap()));
    right.timeout = Duration::from_secs(5);
    assert_eq!(
        right.call(RequestKind::Freeze { into: 0 }).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(
        right.call(RequestKind::Get { key: key(80) }).unwrap(),
        ResponseBody::Frozen { into: 0 }
    );
    admin.merge(0).unwrap();
    // An admin holding the pre-merge map sees the merge already done.
    let mut stale_admin = Admin::new(stale_admin_map);
    assert_eq!(stale_admin.merge(0).unwrap(), 1);
    assert_eq!(stale_admin.map.shards.len(), 1);
    let mut c = client(&admin.map);
    for i in 60..70 {
        assert_eq!(c.get(&key(i)).unwrap(), None, "deleted key {i} came back");
    }
    assert_eq!(c.get(&key(80)).unwrap(), Some(b"new".to_vec()));
    assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 90);
    // A retired id is never handed out again.
    assert_eq!(admin.map.next_shard_id(), 2);
}

/// Dec 12 (main CI 49019752647): the left leader applied MergeBegin, lost
/// leadership before replying, and the client's resend reached the new
/// leader, whose bounds now ran to the end of the key space; it refused the
/// resend as "shard has no right neighbour". A merge re-run after step 2
/// resends MergeBegin the same way, so this hits the bug every time when the
/// right shard is the last one.
#[test]
fn merge_resumes_after_merge_begin_when_the_right_shard_is_last() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    let right_end = admin.map.get(1).unwrap().end.clone();
    assert!(right_end.is_empty(), "shard 1 must be the last shard");

    let no_neighbour = |r: Result<ResponseBody, lsm::replicated::ClientError>| matches!(r, Err(lsm::replicated::ClientError::Rejected(ref m)) if m == "shard has no right neighbour");
    // The last shard has nothing to its right: with no merge in progress,
    // MergeBegin is still refused there.
    let mut right = Client::new(admin.map.shard_addrs(admin.map.get(1).unwrap()));
    right.timeout = Duration::from_secs(5);
    let stray = RequestKind::MergeBegin {
        right: 7,
        end: Vec::new(),
    };
    assert!(no_neighbour(right.call(stray.clone())));

    // Steps 1 and 2 by hand, as if an admin died right after step 2.
    assert_eq!(
        right.call(RequestKind::Freeze { into: 0 }).unwrap(),
        ResponseBody::Ok
    );
    let mut left = Client::new(admin.map.shard_addrs(admin.map.get(0).unwrap()));
    left.timeout = Duration::from_secs(5);
    let begin = RequestKind::MergeBegin {
        right: 1,
        end: right_end.clone(),
    };
    assert_eq!(left.call(begin.clone()).unwrap(), ResponseBody::Ok);
    // A resend (the reply was lost) is accepted: the merge is in progress.
    assert_eq!(left.call(begin).unwrap(), ResponseBody::Ok);
    // A MergeBegin for any other shard is not that merge: still refused.
    assert!(no_neighbour(left.call(stray)));

    // The re-run merge resumes from step 2 and finishes.
    assert_eq!(admin.merge(0).unwrap(), 1);
    assert_eq!(admin.map.shards.len(), 1);
    let mut c = client(&admin.map);
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(b"v".to_vec()), "key {i}");
    }
    assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 100);
}

/// Dec 4 TPC-C setups (7 of 8): a node that joins knowing only the
/// founders is made a learner of a group led by a later joiner. It
/// received the leader's appends but had no address to answer them at, and
/// the conf-change entries that carry the address were among those it
/// could not get, so it never caught up.
#[test]
fn a_joiner_catches_up_from_a_leader_it_was_not_told_about() {
    let all = free_bases(5, 6);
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
    let mut c = client(&admin.map);
    for i in 0..50 {
        c.put(&key(i), &big(i)).unwrap();
    }

    // Node 4 joins and takes shard 0's leadership from the current leader.
    let mut with4 = first3.clone();
    with4.insert(4, all[&4].clone());
    cl.start_node(4, with4, true);
    admin.add_node(4, &all[&4]);
    let (leader, _) = admin.leader(0).unwrap();
    admin.move_replica(0, leader, 4).unwrap();
    // What this test checks needs node 4 leading when node 5 joins: node 5
    // knows only the founders, so it must catch up from a leader it was
    // not told about. The move only takes leadership off its source (the
    // transfer can expire and an election hand it to another founder), so
    // ask whoever leads to transfer to 4 until it does.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let now = admin.leader(0).unwrap().0;
        if now == 4 {
            break;
        }
        if Instant::now() >= deadline {
            // Every replica's view, to tell a transfer that never reached
            // node 4 from one it could not win.
            let views: Vec<String> = (1..=4)
                .map(|n| match admin.status(n, 0) {
                    Ok(s) => format!(
                        "node {n}: leader {} term {} commit {} applied {} voters {:?} learners {:?}",
                        s.is_leader, s.term, s.commit, s.applied, s.voters, s.learners
                    ),
                    Err(e) => format!("node {n}: {e}"),
                })
                .collect();
            panic!(
                "moved shard 0's replica from leader {leader} to 4; {now} still leads after 30 s of transfers\n{}",
                views.join("\n")
            );
        }
        let mut c = Client::new(vec![all[&now].clone()]);
        c.timeout = Duration::from_secs(5);
        let _ = c.call(RequestKind::TransferLeader { to: 4 });
        std::thread::sleep(Duration::from_millis(500));
    }

    // Node 5 joins knowing the founders and itself, not node 4.
    let mut with5 = first3.clone();
    with5.insert(5, all[&5].clone());
    cl.start_node(5, with5, true);
    admin.add_node(5, &all[&5]);
    let from = *admin
        .map
        .get(0)
        .unwrap()
        .replicas
        .iter()
        .find(|r| **r != 4)
        .unwrap();
    admin.move_replica(0, from, 5).unwrap();

    let st = admin.status(5, 0).unwrap();
    assert!(st.voters.contains(&5), "{st:?}");
    let mut c = client(&admin.map);
    for i in 0..50 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(big(i)));
    }
}

/// A Split resent after it applied is accepted, like a resent MergeBegin.
/// The client resends a request whose reply it lost (a leader change, a
/// timeout); the leader that answers the resend has already applied the
/// split, so the split key now lies in the new shard. Main CI 49130334120:
/// `split_large` in `join_split_by_size_rebalance_and_restart` got
/// `WrongShard { shard: 1, .. }` back for its own split.
#[test]
fn a_resent_split_is_accepted_once_it_has_applied() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let map = ShardMap::single(nodes.clone());
    let mut c = client(&map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    let mut g = Client::new(map.shard_addrs(map.get(0).unwrap()));
    g.timeout = Duration::from_secs(5);
    let split = RequestKind::Split {
        at: key(50),
        new_shard: 1,
    };
    assert_eq!(g.call(split.clone()).unwrap(), ResponseBody::Ok);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    // The resend, with the split applied: accepted.
    assert_eq!(g.call(split.clone()).unwrap(), ResponseBody::Ok);

    // Anything that is not that split is still refused.
    let in_use = |r: Result<ResponseBody, lsm::replicated::ClientError>| matches!(r, Err(lsm::replicated::ClientError::Rejected(ref m)) if m == "shard id already in use");
    // The same id at another key.
    assert!(in_use(g.call(RequestKind::Split {
        at: key(30),
        new_shard: 1,
    })));
    // Another id at the split key: that key is shard 1's now.
    match g.call(RequestKind::Split {
        at: key(50),
        new_shard: 2,
    }) {
        Ok(ResponseBody::WrongShard { shard: 1, .. }) => {}
        other => panic!("a new split at shard 1's start: {other:?}"),
    }

    // A later split moves this shard's end again; an older resend is still
    // that same split, accepted, and changes nothing.
    assert_eq!(
        g.call(RequestKind::Split {
            at: key(25),
            new_shard: 2,
        })
        .unwrap(),
        ResponseBody::Ok
    );
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    assert_eq!(g.call(split).unwrap(), ResponseBody::Ok);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    // Read through the map the admin keeps after these two splits.
    let mut map = map;
    map.apply_split(0, &key(50), 1);
    map.apply_split(0, &key(25), 2);
    let mut c = client(&map);
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(b"v".to_vec()), "key {i}");
    }
    assert_eq!(c.scan(b"", None, 1000).unwrap().len(), 100);
}

/// A client whose map is two splits behind still reads every row: it
/// follows the shards' redirects until its map covers the key, and a scan
/// never stops early at a hole in its map. Main 08db31b: the client learned
/// the second shard's range, which cut the first shard's end in its map and
/// left the rest of the key space uncovered, so a read there was refused
/// ("key not covered by the shard map") and a scan stopped at the hole and
/// returned half the rows as if they were all.
#[test]
fn a_client_two_splits_behind_reads_every_row() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let stale = ShardMap::single(nodes.clone());
    let mut admin = Admin::new(stale.clone());
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    assert_eq!(admin.split(&key(25)).unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }

    // A scan through the stale map returns every row, not a prefix.
    let mut c = client(&stale);
    let rows = c.scan(b"", None, 1000).unwrap();
    assert_eq!(rows.len(), 100, "a scan through a stale map stopped early");
    // A bounded scan across both split points too.
    let mut c = client(&stale);
    assert_eq!(c.scan(&key(10), Some(&key(90)), 1000).unwrap().len(), 80);

    // Point reads through the stale map, in key order (the order that
    // opened the hole) and from the top down.
    let mut c = client(&stale);
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(b"v".to_vec()), "key {i}");
    }
    let mut c = client(&stale);
    for i in (0..100).rev() {
        assert_eq!(c.get(&key(i)).unwrap(), Some(b"v".to_vec()), "key {i}");
    }
    // Writes through the stale map land, and read back.
    let mut c = client(&stale);
    for i in 0..100 {
        c.put(&key(i), b"w").unwrap();
    }
    let mut c = client(&admin.map);
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(b"w".to_vec()), "key {i}");
    }
}

/// A read admitted before a split and served after it never says a key
/// is absent. A replica admits a read against the bounds it has applied so
/// far and serves it once its applied index reaches the read index; if a
/// split applied in between, the key may belong to the new shard, whose
/// rows the parent's engine no longer returns (`Db::get` gives `None`
/// outside the bounds). The read must be redirected, not answered `None`.
///
/// One follower is slowed (each pass of its loop sleeps before the log
/// sync), so it applies the split a pass or more after the leader. The
/// read reaches it while the split is committed but not yet applied there:
/// it is admitted with the old bounds and served with the new ones.
#[test]
fn a_read_admitted_before_a_split_is_redirected_not_answered_empty() {
    // Six splits: shard ids 0 to 6, a port each.
    let nodes = free_bases(3, 8);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    let mut outcomes = Vec::new();
    for round in 0..6usize {
        let (leader, _) = admin.leader(0).unwrap();
        let f = *nodes.keys().find(|n| **n != leader).unwrap();
        let f_addr = admin.map.shard_addr(f, 0).unwrap();
        // F has every row before it is slowed.
        let mut probe = Client::new(vec![f_addr.clone()]);
        let deadline = Instant::now() + Duration::from_secs(10);
        while probe.call(RequestKind::Get { key: key(0) }).ok()
            != Some(ResponseBody::Value(Some(b"v".to_vec())))
        {
            assert!(Instant::now() < deadline, "follower {f} never caught up");
            std::thread::sleep(Duration::from_millis(20));
        }
        Client::new(vec![f_addr.clone()])
            .chaos(vec![], 300)
            .unwrap();
        // Each round splits shard 0 again, lower down (60, 52, ..., 20),
        // and reads a key that shard 0 holds until the split applies.
        let at = key(60 - 8 * round);
        let k = key(64 - 8 * round);
        let new_shard = admin.split(&at).unwrap();
        let mut r = Client::new(vec![f_addr.clone()]);
        r.timeout = Duration::from_secs(10);
        let got = r.call(RequestKind::Get { key: k.clone() });
        Client::new(vec![f_addr.clone()]).chaos(vec![], 0).unwrap();
        match &got {
            Ok(ResponseBody::Value(Some(v))) => assert_eq!(v, b"v"),
            // Redirected to the new shard: what a moved key should get.
            Ok(ResponseBody::WrongShard { shard, .. }) => assert_eq!(*shard, new_shard),
            Ok(ResponseBody::Value(None)) => {}
            other => panic!("round {round}: {other:?}"),
        }
        outcomes.push((round, got.unwrap()));
        for id in 1..=3 {
            let want: Vec<u64> = (0..=new_shard).collect();
            cl.wait_shards(id, &want);
        }
    }
    let absent: Vec<_> = outcomes
        .iter()
        .filter(|(_, b)| *b == ResponseBody::Value(None))
        .collect();
    assert!(
        absent.is_empty(),
        "a key that exists was answered absent: {absent:?} of {outcomes:?}"
    );
    // Every row is still there through a current map.
    let mut c = client(&admin.map);
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(b"v".to_vec()), "key {i}");
    }
}

/// The same race made certain with a failpoint: the replica admits the
/// read and holds it unserved (`RequestKind::HoldReads`), the split
/// commits and applies there, then the read is released. Admitted with
/// the old bounds and served with the new ones, it must be redirected to
/// the new shard, not answered "absent". On the leader and on a follower,
/// for each kind of read: a get, a scan that crosses the split point, and
/// a transaction's get and multi-get.
#[test]
fn a_held_read_served_after_a_split_is_redirected() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    let (leader, _) = admin.leader(0).unwrap();
    let follower = *nodes.keys().find(|n| **n != leader).unwrap();
    for (round, target) in [leader, follower].into_iter().enumerate() {
        let addr = admin.map.shard_addr(target, 0).unwrap();
        // Every row is on the target before its reads are held.
        let mut probe = Client::new(vec![addr.clone()]);
        let deadline = Instant::now() + Duration::from_secs(10);
        while probe.call(RequestKind::Get { key: key(0) }).ok()
            != Some(ResponseBody::Value(Some(b"v".to_vec())))
        {
            assert!(Instant::now() < deadline, "node {target} never caught up");
            std::thread::sleep(Duration::from_millis(20));
        }
        Client::new(vec![addr.clone()]).hold_reads(true).unwrap();
        let split_at = 50 - 20 * round;
        let at = key(split_at);
        let k = key(split_at + 10);
        // One attempt each: a resend after the split would be refused at
        // admission and hide the race.
        let held = |kind: RequestKind| {
            let addr = addr.clone();
            std::thread::spawn(move || {
                let mut r = Client::new(vec![addr]);
                r.timeout = Duration::from_secs(30);
                r.rpc_timeout = Duration::from_secs(30);
                r.call(kind)
            })
        };
        // Every kind of read the serve-time check covers. The scan starts
        // below the split point and ends above it: served by the engine
        // after the split, it would come back clipped at the split point.
        let readers = vec![
            ("get", held(RequestKind::Get { key: k.clone() })),
            (
                "scan across the split point",
                held(RequestKind::Scan {
                    start: key(split_at - 5),
                    end: key(split_at + 5),
                    limit: 100,
                }),
            ),
            (
                "transaction get",
                held(RequestKind::Txn(TxnOp::Get {
                    key: k.clone(),
                    ts: 1,
                })),
            ),
            (
                "transaction multi-get",
                held(RequestKind::Txn(TxnOp::MultiGet {
                    keys: vec![key(split_at - 1), k.clone()],
                    ts: 1,
                })),
            ),
        ];
        std::thread::sleep(Duration::from_millis(300));
        for (what, r) in &readers {
            assert!(
                !r.is_finished(),
                "round {round}: the {what} was answered while reads were held"
            );
        }
        let new_shard = admin.split(&at).unwrap();
        let want: Vec<u64> = (0..=new_shard).collect();
        cl.wait_shards(target, &want);
        Client::new(vec![addr.clone()]).hold_reads(false).unwrap();
        for (what, r) in readers {
            match r.join().unwrap() {
                Ok(ResponseBody::WrongShard { shard, .. }) => {
                    assert_eq!(shard, new_shard, "{what}")
                }
                other => panic!(
                    "round {round} (node {target}, leader {leader}): a {what} admitted \
                     before the split at {} and served after it got {other:?}",
                    String::from_utf8_lossy(&at)
                ),
            }
        }
        for id in 1..=3 {
            cl.wait_shards(id, &want);
        }
    }
    let mut c = client(&admin.map);
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), Some(b"v".to_vec()), "key {i}");
    }
}

/// A read admitted before a split and served after the split and a
/// merge's first step never says a key is absent. `MergeBegin` widens the
/// left shard's bounds back over the absorbed range and purges the rows
/// the split left there, before the right shard's rows arrive; until
/// `MergeEnd` that range is not ready. Admission refuses reads in it, and
/// the serve-time check must too: the bounds alone contain the key again.
///
/// Found by `jepsen --meta` on main (push run 50556649354, macOS, seed 2):
/// a get sent to node 2 just before a SIGSTOP was served 1.8 s later, after
/// node 2 resumed and applied a split and a killed merge's `MergeBegin`,
/// and answered "absent". Here every replica of shard 0 holds its reads
/// (`HoldReads`) through the split and `MergeBegin`, then releases them
/// before the ingest. Each read must wait for the merge and return the
/// rows, for each kind of read the check covers.
#[test]
fn a_held_read_served_during_a_merge_waits_for_the_absorbed_rows() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    let addrs: Vec<String> = nodes
        .keys()
        .map(|n| admin.map.shard_addr(*n, 0).unwrap())
        .collect();
    for addr in &addrs {
        // Every row is on this replica before its reads are held.
        let mut probe = Client::new(vec![addr.clone()]);
        let deadline = Instant::now() + Duration::from_secs(10);
        while probe.call(RequestKind::Get { key: key(99) }).ok()
            != Some(ResponseBody::Value(Some(b"v".to_vec())))
        {
            assert!(Instant::now() < deadline, "{addr} never caught up");
            std::thread::sleep(Duration::from_millis(20));
        }
        Client::new(vec![addr.clone()]).hold_reads(true).unwrap();
    }
    let held = |addr: &String, kind: RequestKind| {
        let addr = addr.clone();
        std::thread::spawn(move || {
            let mut r = Client::new(vec![addr]);
            r.timeout = Duration::from_secs(30);
            r.rpc_timeout = Duration::from_secs(30);
            r.call(kind)
        })
    };
    // Keys in the range the merge brings back: above the split point, and
    // the split point itself, the absorbed range's first key (the key that
    // failed in CI was the split key).
    let mut readers = Vec::new();
    for addr in &addrs {
        readers.push((
            addr.clone(),
            "get",
            held(addr, RequestKind::Get { key: key(75) }),
        ));
        readers.push((
            addr.clone(),
            "get of the split key",
            held(addr, RequestKind::Get { key: key(50) }),
        ));
        readers.push((
            addr.clone(),
            "transaction get of the split key",
            held(
                addr,
                RequestKind::Txn(TxnOp::Get {
                    key: key(50),
                    ts: u64::MAX / 2,
                }),
            ),
        ));
        readers.push((
            addr.clone(),
            "scan across the old end",
            held(
                addr,
                RequestKind::Scan {
                    start: key(45),
                    end: key(80),
                    limit: 100,
                },
            ),
        ));
        // Open-ended: the merged shard is the last one, so the bounds
        // alone would not stop it being clipped at the old end.
        readers.push((
            addr.clone(),
            "open-ended scan",
            held(
                addr,
                RequestKind::Scan {
                    start: key(45),
                    end: Vec::new(),
                    limit: 1000,
                },
            ),
        ));
        readers.push((
            addr.clone(),
            "transaction get",
            held(
                addr,
                RequestKind::Txn(TxnOp::Get {
                    key: key(75),
                    ts: u64::MAX / 2,
                }),
            ),
        ));
        readers.push((
            addr.clone(),
            "transaction multi-get",
            held(
                addr,
                RequestKind::Txn(TxnOp::MultiGet {
                    keys: vec![key(40), key(75)],
                    ts: u64::MAX / 2,
                }),
            ),
        ));
    }
    std::thread::sleep(Duration::from_millis(300));
    for (addr, what, r) in &readers {
        assert!(
            !r.is_finished(),
            "{addr}: the {what} was answered while reads were held"
        );
    }
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    // Reads admitted on the right shard before its `Freeze` and served
    // after it: a frozen shard serves nothing but the export, so they are
    // refused (`Frozen`), not served from the shard being merged away.
    let right_addrs: Vec<String> = nodes
        .keys()
        .map(|n| admin.map.shard_addr(*n, 1).unwrap())
        .collect();
    let mut frozen_readers = Vec::new();
    for addr in &right_addrs {
        let mut probe = Client::new(vec![addr.clone()]);
        let deadline = Instant::now() + Duration::from_secs(10);
        while probe.call(RequestKind::Get { key: key(99) }).ok()
            != Some(ResponseBody::Value(Some(b"v".to_vec())))
        {
            assert!(Instant::now() < deadline, "{addr} never caught up");
            std::thread::sleep(Duration::from_millis(20));
        }
        Client::new(vec![addr.clone()]).hold_reads(true).unwrap();
        frozen_readers.push((addr.clone(), held(addr, RequestKind::Get { key: key(75) })));
    }
    std::thread::sleep(Duration::from_millis(300));
    for (addr, r) in &frozen_readers {
        assert!(
            !r.is_finished(),
            "{addr}: a get was answered while reads were held"
        );
    }
    // A merge by hand, stopped after `MergeBegin`: shard 0's bounds cover
    // everything again and the rows above k050 are purged there, but not
    // yet ingested.
    let mut left = Client::new(addrs.clone());
    let mut right = Client::new(admin.map.shard_addrs(admin.map.get(1).unwrap()));
    left.timeout = Duration::from_secs(20);
    right.timeout = Duration::from_secs(20);
    assert_eq!(
        right.call(RequestKind::Freeze { into: 0 }).unwrap(),
        ResponseBody::Ok
    );
    let begin = RequestKind::MergeBegin {
        right: 1,
        end: Vec::new(),
    };
    assert_eq!(left.call(begin).unwrap(), ResponseBody::Ok);
    for addr in &addrs {
        let mut s = Client::new(vec![addr.clone()]);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(ResponseBody::Status(st)) = s.call(RequestKind::Status) {
                if st.merging && st.end.is_empty() {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "{addr} never applied MergeBegin");
            std::thread::sleep(Duration::from_millis(20));
        }
        Client::new(vec![addr.clone()]).hold_reads(false).unwrap();
    }
    for addr in &right_addrs {
        let mut s = Client::new(vec![addr.clone()]);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(ResponseBody::Status(st)) = s.call(RequestKind::Status) {
                if st.frozen {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "{addr} never applied Freeze");
            std::thread::sleep(Duration::from_millis(20));
        }
        Client::new(vec![addr.clone()]).hold_reads(false).unwrap();
    }
    let mut served_frozen = Vec::new();
    for (addr, r) in frozen_readers {
        match r.join().unwrap() {
            Ok(ResponseBody::Frozen { into: 0 }) => {}
            other => served_frozen.push(format!("{addr}: {other:?}")),
        }
    }
    assert!(
        served_frozen.is_empty(),
        "gets admitted before the Freeze and served after it: {served_frozen:?}"
    );
    // The released reads are served now, mid-merge. None may answer yet.
    std::thread::sleep(Duration::from_millis(500));
    let early: Vec<_> = readers
        .iter()
        .filter(|(_, _, r)| r.is_finished())
        .map(|(a, w, _)| format!("{w} at {a}"))
        .collect();
    let export = RequestKind::Export {
        start: key(50),
        end: Vec::new(),
        limit: 1000,
    };
    let ResponseBody::Kvs(rows) = right.call(export).unwrap() else {
        panic!("export");
    };
    assert_eq!(rows.len(), 50);
    assert_eq!(
        left.call(RequestKind::Ingest { kvs: rows }).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(
        left.call(RequestKind::MergeEnd { right: 1 }).unwrap(),
        ResponseBody::Ok
    );
    let v = Some(b"v".to_vec());
    // A transaction's snapshot read does not see plain puts: what the same
    // reads return once the merge is done is the right answer for them.
    let mut after = Client::new(addrs.clone());
    after.timeout = Duration::from_secs(20);
    let txn_get = after
        .call(RequestKind::Txn(TxnOp::Get {
            key: key(75),
            ts: u64::MAX / 2,
        }))
        .unwrap();
    let txn_multi = after
        .call(RequestKind::Txn(TxnOp::MultiGet {
            keys: vec![key(40), key(75)],
            ts: u64::MAX / 2,
        }))
        .unwrap();
    assert!(
        matches!(txn_get, ResponseBody::Txn(TxnReply::Read(Read::Value(_)))),
        "{txn_get:?}"
    );
    let txn_get_split = after
        .call(RequestKind::Txn(TxnOp::Get {
            key: key(50),
            ts: u64::MAX / 2,
        }))
        .unwrap();
    let mut wrong = Vec::new();
    for (addr, what, r) in readers {
        let got = r.join().unwrap();
        let ok = match &got {
            Ok(ResponseBody::Value(x)) => *x == v,
            Ok(ResponseBody::Kvs(rows)) if what == "open-ended scan" => rows.len() == 55,
            Ok(ResponseBody::Kvs(rows)) => rows.len() == 35,
            Ok(b @ ResponseBody::Txn(TxnReply::Read(_))) if what.contains("split key") => {
                *b == txn_get_split
            }
            Ok(b @ ResponseBody::Txn(TxnReply::Read(_))) => *b == txn_get,
            Ok(b @ ResponseBody::Txn(TxnReply::Reads(_))) => *b == txn_multi,
            _ => false,
        };
        if !ok {
            let shown = match &got {
                Ok(ResponseBody::Kvs(rows)) => format!("{} rows", rows.len()),
                other => format!("{other:?}"),
            };
            wrong.push(format!("{what} at {addr}: {shown}"));
        }
    }
    assert!(
        wrong.is_empty() && early.is_empty(),
        "reads admitted before the split and served after MergeBegin: wrong {wrong:?}; \
         answered before the ingest {early:?}"
    );
    let mut c = client(&admin.map);
    for i in 0..100 {
        assert_eq!(c.get(&key(i)).unwrap(), v, "key {i}");
    }
}

/// A write that lands in the log behind a split is not acknowledged and
/// dropped. The leader admits a put against the bounds it has applied; a
/// split already in the log but not applied yet moves the key to the new
/// shard before the put applies, and the parent's engine refuses a key
/// outside its bounds. The put must be redirected to the new shard, never
/// answered `Ok`.
///
/// Both followers are slowed (each sleeps 300 ms before a log sync, with
/// check-quorum off so the leader keeps its term), so the split takes at
/// least that long to commit, and the write is sent to the leader in
/// between. Four rounds, one per kind of write the apply-time check
/// covers: a raw put, a put through a `ShardedClient` (which must follow
/// the redirect and land the write), a raw delete, and a raw transaction
/// prewrite.
#[test]
fn a_write_logged_behind_a_split_is_redirected_not_dropped() {
    let nodes = free_bases(3, 8);
    let mut cl = Cluster::new(10_000);
    // Without check-quorum the leader stays leader while both followers
    // answer its heartbeats 300 ms late.
    cl.check_quorum = false;
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    let mut behind = Vec::new();
    for round in 0..4usize {
        let (leader, _) = admin.leader(0).unwrap();
        let leader_addr = admin.map.shard_addr(leader, 0).unwrap();
        let slow: Vec<String> = nodes
            .keys()
            .filter(|n| **n != leader)
            .map(|n| admin.map.shard_addr(*n, 0).unwrap())
            .collect();
        for a in &slow {
            let mut probe = Client::new(vec![a.clone()]);
            let deadline = Instant::now() + Duration::from_secs(10);
            while probe.call(RequestKind::Get { key: key(0) }).ok()
                != Some(ResponseBody::Value(Some(b"v".to_vec())))
            {
                assert!(Instant::now() < deadline, "{a} never caught up");
                std::thread::sleep(Duration::from_millis(20));
            }
            Client::new(vec![a.clone()]).chaos(vec![], 300).unwrap();
        }
        let at = key(50 - 10 * round);
        let k = key(55 - 10 * round);
        let mut sharded = client(&admin.map);
        // Straight to the leader: through the admin the request can go to
        // a slowed follower first and wait 300 ms for its redirect, which
        // would let the put into the log ahead of the split.
        let new_shard = admin.map.next_shard_id();
        let splitter = {
            let (addr, at) = (leader_addr.clone(), at.clone());
            std::thread::spawn(move || {
                let mut s = Client::new(vec![addr]);
                s.timeout = Duration::from_secs(30);
                s.rpc_timeout = Duration::from_secs(30);
                s.call(RequestKind::Split { at, new_shard })
            })
        };
        std::thread::sleep(Duration::from_millis(120));
        assert!(!splitter.is_finished(), "the split committed at once");
        let new = format!("new{round}").into_bytes();
        // Rounds 0, 2 and 3: one raw attempt at the leader, to see its
        // answer. Round 1: a routing client, which must end with the
        // write stored.
        let kind = match round {
            0 => Some(put(&k, &new)),
            1 => None,
            2 => Some(RequestKind::Delete { key: k.clone() }),
            _ => Some(RequestKind::Txn(TxnOp::Prewrite {
                start_ts: 5,
                primary: k.clone(),
                ttl: 1000,
                muts: vec![(k.clone(), Some(new.clone()))],
            })),
        };
        let raw = match kind {
            Some(kind) => {
                let mut w = Client::new(vec![leader_addr]);
                w.timeout = Duration::from_secs(30);
                w.rpc_timeout = Duration::from_secs(30);
                Some(w.call(kind))
            }
            None => {
                sharded.put(&k, &new).unwrap();
                None
            }
        };
        for a in &slow {
            Client::new(vec![a.clone()]).chaos(vec![], 0).unwrap();
        }
        assert_eq!(splitter.join().unwrap().unwrap(), ResponseBody::Ok);
        admin.map.apply_split(0, &at, new_shard);
        let want: Vec<u64> = (0..=new_shard).collect();
        for id in 1..=3 {
            cl.wait_shards(id, &want);
        }
        let stored = client(&admin.map).get(&k).unwrap();
        // The plain row an acknowledged write leaves (a prewrite leaves
        // the old row and a lock).
        let acked = match round {
            2 => None,
            3 => Some(b"v".to_vec()),
            _ => Some(new),
        };
        match raw {
            // Acknowledged: it must have taken effect.
            Some(Ok(ResponseBody::Ok)) | Some(Ok(ResponseBody::Txn(_))) | None => assert_eq!(
                stored,
                acked,
                "round {round}: a write of key {} was acknowledged and did not take effect",
                String::from_utf8_lossy(&k)
            ),
            // Redirected to the new shard, and not applied.
            Some(Ok(ResponseBody::WrongShard { shard, .. })) => {
                assert_eq!(shard, new_shard, "round {round}");
                assert_eq!(stored, Some(b"v".to_vec()), "round {round}");
                behind.push(round);
            }
            Some(other) => panic!("round {round}: {other:?}"),
        }
    }
    // Each raw write was sent 120 ms into a split that takes 300 ms or
    // more to commit, so it was logged behind the split.
    assert_eq!(
        behind,
        vec![0, 2, 3],
        "a raw write did not land behind its split"
    );
}

/// A merge's copy is not cut short by a split it did not know about. The
/// right shard's rows are read with `Export`, which a replica admits
/// against the bounds it has applied. If a split of that shard and its
/// freeze both apply before the export is served, the engine clips the
/// export at the split point; the merge would ingest that part as the
/// whole range and then serve the range without the rest of its rows.
/// The export is checked against the bounds again when it is served,
/// frozen or not.
///
/// Reaching this in production takes a second admin splitting the shard
/// between a merge's status check and its freeze; the failpoint makes it
/// certain here.
#[test]
fn a_held_export_served_after_a_split_is_refused_not_clipped() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    let (leader, _) = admin.leader(0).unwrap();
    let addr = admin.map.shard_addr(leader, 0).unwrap();
    Client::new(vec![addr.clone()]).hold_reads(true).unwrap();
    let export = {
        let addr = addr.clone();
        std::thread::spawn(move || {
            let mut r = Client::new(vec![addr]);
            r.timeout = Duration::from_secs(30);
            r.rpc_timeout = Duration::from_secs(30);
            r.call(RequestKind::Export {
                start: key(0),
                end: Vec::new(),
                limit: 1000,
            })
        })
    };
    std::thread::sleep(Duration::from_millis(300));
    assert!(!export.is_finished(), "the export was answered while held");
    let new_shard = admin.split(&key(50)).unwrap();
    for id in 1..=3 {
        cl.wait_shards(id, &[0, new_shard]);
    }
    // Freeze the shard, as a merge of it into a neighbour would: a frozen
    // shard serves exports.
    let mut raw = Client::new(vec![addr.clone()]);
    raw.timeout = Duration::from_secs(10);
    assert_eq!(
        raw.call(RequestKind::Freeze { into: new_shard }).unwrap(),
        ResponseBody::Ok
    );
    Client::new(vec![addr]).hold_reads(false).unwrap();
    match export.join().unwrap() {
        Ok(ResponseBody::WrongShard { shard, .. }) => assert_eq!(shard, new_shard),
        Ok(ResponseBody::Kvs(rows)) => panic!(
            "an export of [k0000, end) admitted before a split at k0050 came back \
             with {} of 100 rows",
            rows.len()
        ),
        other => panic!("{other:?}"),
    }
}

/// A follower that was down for a whole merge applies it correctly when
/// it catches up. It gets `MergeBegin` (which widens the left shard's
/// bounds) and the ingested rows in one batch of log entries; the
/// apply-time check that refuses a write a split moved must use the
/// widened bounds for the rows that follow, or this replica alone would
/// drop rows the others hold.
///
/// The test catches a missing refresh only while the catch-up delivers
/// `MergeBegin` and the ingest in one batch (the bounds are read again at
/// the start of each batch). Five small entries arrive together today. If
/// catch-up batching or the append size limit changes, rerun the mutant
/// (refresh only after `Split`) and check the test still fails.
#[test]
fn a_follower_down_through_a_merge_has_every_row_after_it_catches_up() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    // A follower of shard 0, so the merge keeps its leader.
    let (leader, _) = admin.leader(0).unwrap();
    let down = *nodes.keys().find(|n| **n != leader).unwrap();
    let addr = admin.map.shard_addr(down, 0).unwrap();
    // It has everything up to the merge before it stops.
    let mut probe = Client::new(vec![addr.clone()]);
    let deadline = Instant::now() + Duration::from_secs(10);
    while probe.call(RequestKind::Get { key: key(0) }).ok()
        != Some(ResponseBody::Value(Some(b"v".to_vec())))
    {
        assert!(Instant::now() < deadline, "node {down} never caught up");
        std::thread::sleep(Duration::from_millis(20));
    }
    cl.stop(down);
    assert_eq!(admin.merge(0).unwrap(), 1);
    let mut c = client(&admin.map);
    c.put(b"k9999", b"after").unwrap();
    cl.restart(down);
    // Reads pinned to the restarted replica: each waits for a read index
    // from the leader, which covers the merge, and is then answered from
    // this replica's own engine.
    let mut pinned = Client::new(vec![addr]);
    pinned.timeout = Duration::from_secs(20);
    let mut missing = Vec::new();
    for i in 0..100 {
        match pinned.call(RequestKind::Get { key: key(i) }).unwrap() {
            ResponseBody::Value(Some(v)) => assert_eq!(v, b"v".to_vec(), "key {i}"),
            ResponseBody::Value(None) => missing.push(i),
            other => panic!("key {i}: {other:?}"),
        }
    }
    assert!(
        missing.is_empty(),
        "node {down} was down through the merge and is missing {} of the 100 rows: {missing:?}",
        missing.len()
    );
    assert_eq!(
        pinned
            .call(RequestKind::Get {
                key: b"k9999".to_vec()
            })
            .unwrap(),
        ResponseBody::Value(Some(b"after".to_vec()))
    );
}

/// A client's hint-edited map, saved as `rkv --map FILE` saves it
/// (`Target::close`) and loaded by the next run, can lack a live shard
/// below its `next_id`. A client built from it must still reach every
/// key: only a map fetched from the meta group says which shards were
/// retired. (Found in review of the retired-shard rule: a client built
/// from such a file refused shard 1 for good.)
#[test]
fn a_saved_hint_edited_map_file_still_reads_every_row() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let stale = ShardMap::single(nodes.clone());
    let mut admin = Admin::new(stale.clone());
    let mut c = client(&admin.map);
    for i in 0..100 {
        c.put(&key(i), b"v").unwrap();
    }
    assert_eq!(admin.split(&key(50)).unwrap(), 1);
    assert_eq!(admin.split(&key(25)).unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    // One read through the stale file, as `rkv --map FILE get` makes it;
    // the CLI then writes the client's map back (Target::close).
    let mut c = client(&stale);
    assert_eq!(c.get(&key(30)).unwrap(), Some(b"v".to_vec()));
    let dir = std::env::temp_dir().join(format!("saved-map-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let p = dir.join("map.json");
    c.map().save(&p).unwrap();
    let saved = ShardMap::load(&p).unwrap();
    println!(
        "SAVED saved map: next_id {} shards {:?}",
        saved.next_id,
        saved
            .shards
            .iter()
            .map(|s| (
                s.id,
                String::from_utf8_lossy(&s.start).into_owned(),
                String::from_utf8_lossy(&s.end).into_owned()
            ))
            .collect::<Vec<_>>()
    );
    // The next run of the CLI: a client built from that file.
    let mut c2 = client(&saved);
    c2.timeout = Duration::from_secs(5);
    let mut bad = Vec::new();
    for i in [10usize, 30, 60, 75, 99] {
        let t = Instant::now();
        let r = c2.get(&key(i));
        println!(
            "SAVED get {i}: {:?} in {:?}; retired_hints {}",
            r.as_ref().map(|v| v.is_some()).map_err(|e| e.to_string()),
            t.elapsed(),
            c2.map_stats.retired_hints
        );
        if r.is_err() {
            bad.push(i);
        }
    }
    let scan = c2.scan(b"", None, 1000);
    println!(
        "SAVED scan: {:?}; retired_hints {}",
        scan.as_ref().map(|r| r.len()).map_err(|e| e.to_string()),
        c2.map_stats.retired_hints
    );
    assert!(
        bad.is_empty(),
        "keys that failed through the saved map: {bad:?}"
    );
    assert_eq!(scan.unwrap().len(), 100);
}
