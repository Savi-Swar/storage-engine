//! A linearizable read must not be served by a read-index round that
//! started before the read arrived.
//!
//! Reads share rounds (PR 163): a replica collects the reads one pass of its
//! loop admits and asks for one read index covering them. That index is the
//! leader's commit index when the round reached it, so it covers only writes
//! committed by then. A read admitted later, after a write was acknowledged,
//! would be confirmed below that write if it joined the earlier round, and a
//! follower whose applied index sits between the two would answer it from
//! before the write: a stale read.
//!
//! Deterministic: two in-process failpoints on one follower build the
//! interleaving. `hold_apply` keeps its applied index before the write;
//! `hold_raft_in` buffers every Raft message it receives, so the first
//! round's answer reaches it only after the second read was admitted. No
//! step waits on a timer to be right; the timers below bound only how long
//! a step may take.

mod common;

use common::{free_bases, Cluster};
use lsm::replicated::{
    Admin, Client, ClientError, RequestKind, ResponseBody, ShardMap, ShardedClient,
};
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const KEY: &[u8] = b"k";

fn wait_until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// A get sent to one replica on its own thread; its answer arrives on the
/// returned channel. The client retries until `limit`.
fn get_at(addr: &str) -> mpsc::Receiver<Result<ResponseBody, ClientError>> {
    get_within(addr, Duration::from_secs(30))
}

fn get_within(addr: &str, limit: Duration) -> mpsc::Receiver<Result<ResponseBody, ClientError>> {
    let (tx, rx) = mpsc::channel();
    let addr = addr.to_string();
    std::thread::spawn(move || {
        let mut c = Client::new(vec![addr]);
        c.timeout = limit;
        c.rpc_timeout = limit;
        let _ = tx.send(c.call(RequestKind::Get { key: KEY.to_vec() }));
    });
    rx
}

#[test]
fn a_read_admitted_after_a_write_is_not_served_by_an_earlier_round() {
    let nodes = free_bases(3, 2);
    let mut cl = Cluster::new(10_000);
    // 400 to 800 ticks (2 to 4 s): the follower hears nothing while its
    // messages are held, and must not start an election meanwhile (each
    // hold is asserted shorter, in the follower's ticks).
    cl.election_tick = 400;
    // 20 s: held reads must not expire before the test releases them.
    cl.request_timeout_ticks = 4_000;
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    // The 2 to 4 s election is waited for in ticks; the client's timeout
    // below then covers its request, not the election (PR 186's sweep).
    cl.wait_for_leader(0);
    let admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut data = ShardedClient::new(admin.map.clone());
    data.timeout = Duration::from_secs(30);
    data.put(KEY, b"v1").unwrap();
    let (leader, _) = admin.leader(0).unwrap();
    let f = (1..=3).find(|n| *n != leader).unwrap();
    let f_addr = admin.map.shard_addr(f, 0).unwrap();
    let lead = cl.running[&leader].status(0).unwrap();
    let fs = cl.running[&f].status(0).unwrap();
    wait_until("the follower to apply v1", Duration::from_secs(30), || {
        fs.applied.load(Ordering::Relaxed) >= lead.applied.load(Ordering::Relaxed)
    });
    let term = lead.term.load(Ordering::Relaxed);
    let admitted = fs.reads_admitted.load(Ordering::Relaxed);

    // 1. The follower applies nothing more and steps no Raft message.
    assert!(cl.running[&f].hold_apply(0, true), "chaos is on in tests");
    assert!(cl.running[&f].hold_raft_in(0, true));
    let held_from = fs.ticks.load(Ordering::Relaxed);

    // 2. Read r1 at the follower. Its round reaches the leader, which
    //    records its commit index (v1's), confirms it with a quorum and
    //    answers; the answer waits, buffered, at the follower.
    let r1 = get_at(&f_addr);
    wait_until("r1's round to be answered", Duration::from_secs(30), || {
        fs.read_responses_held.load(Ordering::Relaxed) >= 1
    });
    assert_eq!(fs.reads_admitted.load(Ordering::Relaxed), admitted + 1);

    // 3. Write v2 through the leader and the other follower; acknowledged.
    data.put(KEY, b"v2").unwrap();

    // 4. Read r2 at the follower, after v2 was acknowledged: it must see v2.
    //    r1's round is still unconfirmed there. r2's own round (if it gets
    //    one) is answered and buffered too.
    let r2 = get_at(&f_addr);
    wait_until("r2 to be admitted", Duration::from_secs(30), || {
        fs.reads_admitted.load(Ordering::Relaxed) >= admitted + 2
    });
    let deadline = Instant::now() + Duration::from_millis(500);
    while fs.read_responses_held.load(Ordering::Relaxed) < 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(2));
    }

    // 5. Release the Raft messages; the follower still applies nothing, so
    //    its applied index stays at v1's. r1's round confirms at v1's index
    //    and r1 is answered; r2 must wait for v2 to apply.
    assert!(cl.running[&f].hold_raft_in(0, false));
    let r1 = r1
        .recv_timeout(Duration::from_secs(30))
        .expect("r1 answered");
    assert_eq!(r1.unwrap(), ResponseBody::Value(Some(b"v1".to_vec())));
    match r2.recv_timeout(Duration::from_millis(300)) {
        Err(mpsc::RecvTimeoutError::Timeout) => {}
        got => panic!(
            "r2, admitted after v2 was acknowledged, was answered before the follower \
             applied v2: {got:?} (served by r1's round, from before the write)"
        ),
    }
    // Counted in the follower's own ticks, as its election timeout is.
    let held = fs.ticks.load(Ordering::Relaxed) - held_from;
    assert!(
        held < 400,
        "held {held} ticks, past the election timeout's floor"
    );

    // 6. Release apply: r2 sees v2. No election happened meanwhile.
    assert!(cl.running[&f].hold_apply(0, false));
    let r2 = r2
        .recv_timeout(Duration::from_secs(30))
        .expect("r2 answered");
    assert_eq!(r2.unwrap(), ResponseBody::Value(Some(b"v2".to_vec())));
    assert_eq!(lead.term.load(Ordering::Relaxed), term, "the term moved");
}

/// A round whose answer never comes (a lost message, a leader change) is
/// forgotten once none of its reads is pending, so a replica's rounds do not
/// pile up. Here the follower's round is answered only after its read has
/// expired: by then the round must be gone, and the late answer a no-op.
#[test]
fn a_round_whose_reads_all_expired_is_forgotten() {
    let nodes = free_bases(3, 2);
    let mut cl = Cluster::new(10_000);
    cl.election_tick = 400;
    // 100 ticks (0.5 s at the earliest): the read expires well inside the
    // election timeout's floor.
    cl.request_timeout_ticks = 100;
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    // The 2 to 4 s election is waited for in ticks; the client's timeout
    // below then covers its request, not the election (PR 186's sweep).
    cl.wait_for_leader(0);
    let admin = Admin::new(ShardMap::single(nodes.clone()));
    let mut data = ShardedClient::new(admin.map.clone());
    data.timeout = Duration::from_secs(30);
    data.put(KEY, b"v1").unwrap();
    let (leader, _) = admin.leader(0).unwrap();
    let f = (1..=3).find(|n| *n != leader).unwrap();
    let f_addr = admin.map.shard_addr(f, 0).unwrap();
    let fs = cl.running[&f].status(0).unwrap();
    let term = cl.running[&leader]
        .status(0)
        .unwrap()
        .term
        .load(Ordering::Relaxed);

    assert!(cl.running[&f].hold_raft_in(0, true), "chaos is on in tests");
    let held_from = fs.ticks.load(Ordering::Relaxed);
    // One attempt: the client gives up at 300 ms, before the replica's
    // expiry (100 ticks of 5 ms at least), so no retry starts a round.
    let admitted = fs.reads_admitted.load(Ordering::Relaxed);
    let r = get_within(&f_addr, Duration::from_millis(300));
    wait_until("the round to be answered", Duration::from_secs(30), || {
        fs.read_responses_held.load(Ordering::Relaxed) >= 1
    });
    assert_eq!(fs.read_rounds.load(Ordering::Relaxed), 1);
    // The read was admitted by now, so it expires by this tick + 100.
    let expires_by = fs.ticks.load(Ordering::Relaxed) + 100;
    let got = r
        .recv_timeout(Duration::from_secs(30))
        .expect("the client gave up");
    assert!(
        got.is_err(),
        "answered while its round's answer was held: {got:?}"
    );
    assert_eq!(fs.reads_admitted.load(Ordering::Relaxed), admitted + 1);
    // The read expires at the replica, its round with it, while the answer
    // is still held. Expiry runs on the replica's ticks, which a busy
    // machine slows; so wait for the ticks, not the wall clock. A tick
    // stores its count before it expires anything: two more cover it.
    wait_until("the read's expiry tick", Duration::from_secs(60), || {
        fs.ticks.load(Ordering::Relaxed) >= expires_by + 2
    });
    assert_eq!(
        fs.read_rounds.load(Ordering::Relaxed),
        0,
        "a round whose only read expired is still pending"
    );
    let held = fs.ticks.load(Ordering::Relaxed) - held_from;
    assert!(
        held < 400,
        "held {held} ticks, past the election timeout's floor"
    );
    assert!(cl.running[&f].hold_raft_in(0, false));

    // The late answer finds no round. Reads at the follower still work.
    let got = get_at(&f_addr)
        .recv_timeout(Duration::from_secs(30))
        .expect("answered");
    assert_eq!(got.unwrap(), ResponseBody::Value(Some(b"v1".to_vec())));
    assert_eq!(fs.read_rounds.load(Ordering::Relaxed), 0);
    assert_eq!(
        cl.running[&leader]
            .status(0)
            .unwrap()
            .term
            .load(Ordering::Relaxed),
        term,
        "the term moved"
    );
}
