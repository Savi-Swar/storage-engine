//! A replica whose every pass outlasts its tick keeps hearing requests.
//!
//! The server loop ticks when a tick is due and otherwise waits for
//! events. Until Dec 20 the tick branch received nothing, so once every
//! pass took longer than a tick, every pass took the tick branch: the
//! replica stopped reading client requests, Raft messages and its own
//! shutdown. The chaos disk stall makes every pass slow, because it sleeps
//! in every `process_ready`, a leader's heartbeat-only passes included. A
//! real slow fsync does not: the log syncs only after a write, so on main
//! a slow writing pass alternated with a fast tick pass and kept reading.
//! No production path to the deafness is known; these tests use the
//! stall. Found as a hang of
//! `a_write_logged_behind_a_split_is_redirected_not_dropped`
//! (tests/rebalance.rs), whose stall slows followers by 300 ms: a sample
//! of the hung process showed a shard loop in the stall for 10 s while its
//! node's `shutdown` waited to join it.

mod common;

use common::{free_bases, pipeline_resending, Cluster};
use lsm::replicated::{Admin, Client, RequestKind, ResponseBody, ShardMap, ShardedClient};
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
    // And a 2 to 4 s election timeout (400 to 800 ticks): with the default
    // 50 to 100 ms, a slow runner stretched the stalled leader's heartbeat
    // gaps past it and a follower took over (main 4ce1d2b, macOS); a 60 ms
    // stall does the same on a Mac 4 runs in 5. A deaf leader still fails
    // the put whatever the timeout.
    cl.election_tick = 400;
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    // The 2 to 4 s election is waited for in ticks; the client's timeout
    // below then covers its request, not the election (PR 186's sweep).
    cl.wait_for_leader(0);
    let admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = ShardedClient::new(admin.map.clone());
    c.timeout = Duration::from_secs(20);
    c.put(b"k0", b"v").unwrap();
    let (leader, before) = admin.leader(0).unwrap();
    let addr = admin.map.shard_addr(leader, 0).unwrap();
    // Each pass stalls 20 ms (the stall sleeps in every `process_ready`):
    // slower than a tick (5 ms), far inside the election timeout, so the
    // heartbeats still keep the followers' timers and the leader stays
    // leader.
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

/// The value size the flood test reads: see that test.
const FLOOD_VALUE: usize = 16 * 1024;

/// The other side of reading on tick passes: a deep queue must not starve
/// the ticks. One connection pipelines 100,000 gets at the leader, so its
/// event queue runs thousands deep. A pass reads at most 1,024 events and
/// stops once the next tick is due, so the leader still runs (nearly) one
/// tick, and with it one heartbeat, per 5 ms tick interval while the flood
/// lasts. Before PR 162, with only the count bounding a pass, it ran about
/// 6% of them on a Mac, and with the default 50 to 100 ms election timeout
/// the followers elected another leader (every run, on a Mac and Linux).
///
/// Judged by the leader's tick count, not by an election: an election
/// turns on one gap longer than the timeout, which a pause of the whole
/// machine can also cause (one run in seven on a busy Mac). The election
/// timeout here is 2 to 4 s so that the flood stays on one leader whatever
/// the loop does, and the share of ticks run measures the loop alone.
///
/// Since gets share read-index rounds (PR 163), one pass can serve
/// hundreds of them, so serving stops at the next tick too, and that bound
/// is what this test now guards: draining the queue is cheap and a drain
/// bounded by count alone no longer costs ticks. The flood reads a 16 KiB
/// value so that serving a get costs real time; with a 1-byte value,
/// serving with no clock bound still left the leader 36% to 98% of its
/// ticks, which the floor below caught only on a macOS runner.
#[test]
fn a_flood_of_queued_requests_does_not_starve_the_leaders_ticks() {
    let nodes = free_bases(3, 2);
    let mut cl = Cluster::new(10_000);
    cl.election_tick = 400;
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    // The 2 to 4 s election is waited for in ticks; the client's timeout
    // below then covers its request, not the election (PR 186's sweep).
    cl.wait_for_leader(0);
    let admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut c = ShardedClient::new(admin.map.clone());
    c.timeout = Duration::from_secs(20);
    c.put(b"k0", &vec![7u8; FLOOD_VALUE]).unwrap();
    let (leader, before) = admin.leader(0).unwrap();
    let addr = admin.map.shard_addr(leader, 0).unwrap();
    let status = cl.running[&leader].status(0).unwrap();
    const N: u64 = 100_000;
    let ticks0 = status.ticks.load(Ordering::Relaxed);
    let started = Instant::now();
    // The client keeps fewer gets unanswered than the queue bound
    // (admission control, Dec 21), so the flood measures the loop and no get
    // is refused; refusal under a read flood is checked in
    // tests/admission.rs, `a_read_flood_at_a_slowed_leader_is_refused_past_the_queue_bound`.
    let (answers, resent) = pipeline_resending(&addr, N, |_| RequestKind::Get {
        key: b"k0".to_vec(),
    });
    let ticks = status.ticks.load(Ordering::Relaxed) - ticks0;
    let took = started.elapsed();
    let due = took.as_secs_f64() / 0.005;
    let share = ticks as f64 / due;
    // Past libtest's capture, as in admission.rs: CI logs show the share.
    {
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "TICK-SHARE slow_disk flood: {share:.3} ({ticks} of {due:.0} due in {took:?}; floor 0.6)"
        );
    }
    eprintln!(
        "tick share {share:.3}: {ticks} ticks of {due:.0} due in {took:?}; {resent} gets resent"
    );
    // The bound itself, which load cannot move: no call served more than
    // the floor (64) once its tick was due. Serving with no clock bound
    // serves hundreds then. Since admission control caps the queue at
    // 4,096, a pass finds at most that many gets, so the tick share alone
    // no longer separates the two (0.589 to 0.612 with no bound on a Mac).
    let late_serves = status.late_serves_peak.load(Ordering::Relaxed);
    eprintln!("late serves peak {late_serves}");
    assert!(
        late_serves <= 64,
        "a call served {late_serves} reads after its tick was due"
    );
    let served = answers
        .iter()
        .skip(1)
        .filter(|a| matches!(a, Some(ResponseBody::Value(Some(v))) if v.len() == FLOOD_VALUE))
        .count();
    assert_eq!(served as u64, N);
    // The leader kept its place through the flood (with a 2 to 4 s
    // timeout, so this checks the test, not the loop).
    assert_eq!(status.leader(), Some(leader));
    assert_eq!(status.term.load(Ordering::Relaxed), before.term);
    // At the head: 0.977 to 1.000 on a Mac (20 runs), 0.961 to 0.994 on a
    // 4-vCPU Linux runner (25). With the count bound alone: 0.050 to 0.064
    // and 0.033 to 0.045 (10 each).
    assert!(
        share >= 0.6,
        "the leader ran {ticks} ticks of {due:.0} due ({share:.3}) during \
         a flood of {N} queued gets ({took:?})"
    );
}
