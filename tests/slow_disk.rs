//! A replica whose disk is slower than its tick keeps hearing requests.
//!
//! The server loop ticks when a tick is due and otherwise waits for
//! events. Until Dec 20 the tick branch received nothing, so once every
//! pass took longer than a tick (a leader sends heartbeats on every tick,
//! and each batch it sends waited for the slow sync), every pass took the
//! tick branch: the replica stopped reading client requests, Raft messages
//! and its own shutdown. Found as a hang of
//! `a_write_logged_behind_a_split_is_redirected_not_dropped`
//! (tests/rebalance.rs), which slows followers' syncs by 300 ms: a sample
//! of the hung process showed a shard loop in the stall for 10 s while its
//! node's `shutdown` waited to join it.

mod common;

use common::{free_bases, Cluster};
use lsm::replicated::transport::{read_frame, write_frame, TAG_REQUEST};
use lsm::replicated::{Admin, Client, Request, RequestKind, ResponseBody, ShardMap, ShardedClient};
use std::io::{BufWriter, Write};
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::{Duration, Instant};

#[test]
fn a_leader_with_a_disk_slower_than_its_tick_still_serves_and_stops() {
    let nodes = free_bases(3, 2);
    let mut cl = Cluster::new(10_000);
    // Keep the slowed leader leader: with check-quorum a leader that hears
    // nothing steps down, which would hide the deafness.
    cl.check_quorum = false;
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = ShardedClient::new(admin.map.clone());
    c.timeout = Duration::from_secs(20);
    c.put(b"k0", b"v").unwrap();
    let (leader, before) = admin.leader(0).unwrap();
    let addr = admin.map.shard_addr(leader, 0).unwrap();
    // Each sync waits 20 ms: slower than a tick (5 ms), well inside the
    // election timeout (10 to 20 ticks), so the heartbeats still keep the
    // followers' timers and the leader stays leader.
    Client::new(vec![addr.clone()]).chaos(vec![], 20).unwrap();
    std::thread::sleep(Duration::from_millis(500));
    let mut w = Client::new(vec![addr.clone()]);
    w.timeout = Duration::from_secs(10);
    w.rpc_timeout = Duration::from_secs(10);
    let started = Instant::now();
    let put = w.call(RequestKind::Put {
        key: b"k1".to_vec(),
        value: b"v".to_vec(),
    });
    let took = started.elapsed();
    let still = admin.leader(0).map(|(n, s)| (n, s.term));
    // Stopping the nodes ends; a deaf loop never read its shutdown. Checked
    // before the asserts, so a failure does not hang in the cluster's drop.
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        drop(cl);
        let _ = tx.send(());
    });
    let stopped = rx.recv_timeout(Duration::from_secs(20)).is_ok();
    assert!(
        matches!(put, Ok(ResponseBody::Ok)),
        "a put to the slowed leader got {put:?} after {took:?}"
    );
    assert_eq!(still.ok(), Some((leader, before.term)));
    assert!(stopped, "the cluster did not stop within 20 s");
}

/// The other side of reading on tick passes: a deep queue must not starve
/// the ticks. One connection pipelines 100,000 gets at the leader, so its
/// event queue runs thousands deep. A pass reads at most 1,024 events and
/// stops once the next tick is due, so heartbeats keep going out: with
/// check-quorum on (the default) both followers must see the same leader in
/// the same term through the flood and for a second after it. On main,
/// where only the count bounded a pass, they saw another leader (2 of 2 on
/// a Mac).
///
/// Judged by the followers: the leader itself answers a status request
/// only seconds after the flood, behind the Raft messages its reads caused
/// (on a 4-vCPU runner more than 18 s), which is overload, not a lost tick.
#[test]
fn a_flood_of_queued_requests_does_not_starve_the_leaders_ticks() {
    let nodes = free_bases(3, 2);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = ShardedClient::new(admin.map.clone());
    c.timeout = Duration::from_secs(20);
    c.put(b"k0", b"v").unwrap();
    let (leader, before) = admin.leader(0).unwrap();
    let addr = admin.map.shard_addr(leader, 0).unwrap();
    let followers: Vec<u64> = nodes.keys().copied().filter(|n| *n != leader).collect();
    let status = cl.running[&leader].status(0).unwrap();
    let ticks0 = status.ticks.load(Ordering::Relaxed);
    const N: u64 = 100_000;
    let s = std::net::TcpStream::connect(&addr).unwrap();
    let mut r = s.try_clone().unwrap();
    let reader = std::thread::spawn(move || {
        for _ in 0..N {
            read_frame(&mut r).unwrap();
        }
    });
    let started = Instant::now();
    let mut w = BufWriter::new(s);
    for id in 1..=N {
        let req = Request {
            id,
            kind: RequestKind::Get {
                key: b"k0".to_vec(),
            },
            session: None,
        };
        write_frame(&mut w, TAG_REQUEST, &req.encode()).unwrap();
    }
    w.flush().unwrap();
    // Each follower's view every 10 ms until every answer is back, then
    // for one more second.
    let mut seen = Vec::new();
    let mut answered = 0;
    let mut done: Option<Instant> = None;
    let (mut ticks_in_flood, mut flood_took) = (0, Duration::ZERO);
    while done.is_none_or(|d| d.elapsed() < Duration::from_secs(1)) {
        for f in &followers {
            if let Ok(st) = admin.status(*f, 0) {
                answered += 1;
                if (st.leader, st.term) != (leader, before.term) {
                    seen.push((*f, st.leader, st.term));
                }
            }
        }
        if done.is_none() && reader.is_finished() {
            done = Some(Instant::now());
            ticks_in_flood = status.ticks.load(Ordering::Relaxed) - ticks0;
            flood_took = started.elapsed();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    reader.join().unwrap();
    let took = started.elapsed();
    assert!(answered > 0, "no follower answered a status request");
    let due = flood_took.as_micros() as f64 / 5_000.0;
    let share = ticks_in_flood as f64 / due;
    eprintln!("TICKSHARE {share:.3} ticks {ticks_in_flood} due {due:.0} flood {flood_took:?}");
    assert!(
        seen.is_empty(),
        "a flood of {N} queued gets ({took:?}) moved the leadership: \
         (follower, leader, term) seen {seen:?}; leader {leader} term {}",
        before.term
    );
}
