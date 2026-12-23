//! Admission control: a replica bounds the client requests waiting in its
//! queue (`transport::MAX_QUEUED_REQUESTS`) and a leader bounds the client
//! writes it holds proposed and unanswered (`server::MAX_PENDING_WRITES`).
//! Past either bound a request is answered `Overloaded` at once.

mod common;

use common::{free_bases, Cluster};
use lsm::replicated::server::MAX_PENDING_WRITES;
use lsm::replicated::transport::{read_frame, write_frame, MAX_QUEUED_REQUESTS, TAG_REQUEST};
use lsm::replicated::{
    Admin, Client, Request, RequestKind, Response, ResponseBody, ShardMap, ShardedClient,
};
use std::collections::BTreeMap;
use std::io::{BufWriter, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn wait_until(what: &str, limit: Duration, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !ok() {
        assert!(Instant::now() < deadline, "waited {limit:?} for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn put(id: u64, i: u64) -> Request {
    Request {
        id,
        kind: RequestKind::Put {
            key: format!("w{i:08}").into_bytes(),
            value: vec![7u8; 256],
        },
        session: None,
    }
}

/// The answer kinds counted, by name.
fn kind(body: &ResponseBody) -> &'static str {
    match body {
        ResponseBody::Ok => "ok",
        ResponseBody::Overloaded => "overloaded",
        ResponseBody::Timeout => "timeout",
        ResponseBody::NotLeader(_) => "not_leader",
        _ => "other",
    }
}

/// A pipelined burst of 100,000 puts at a leader: its queue holds at most
/// `MAX_QUEUED_REQUESTS` client requests (so a status request, sent once the
/// burst is written, waits behind at most that many), it holds at most
/// `MAX_PENDING_WRITES` writes proposed, every put is answered `Ok` or
/// `Overloaded`, and the leader keeps ticking.
///
/// What pins the bounds is two counters the leader keeps, which no load
/// can move: once a pass's next tick is due, it applies at most one more
/// committed entry and starts no Raft round after its first. Each
/// committed write is its own engine write, so applying is what a burst
/// of writes costs the loop; with applying unbounded a pass applied 2,686
/// to 4,080 entries past its tick, and with rounds unbounded it started 4.
///
/// The tick share (ticks run over ticks due during the burst, counted as
/// in tests/slow_disk.rs) is a smoke check against the starvation this
/// change removes, not a check of the bounds, because it measures how much
/// CPU the leader's thread got as much as anything. Its floor, 0.1, sits
/// between the two, measured on the 100,000-put burst:
/// - main's leader: 0.049 and 0.060 on a 4-vCPU Linux runner, 0.002 to
///   0.005 on a Mac;
/// - this head: 0.954 to 1.006 (20 runs) on hosted Ubuntu and 0.374 to
///   0.741 (20 runs) on hosted macOS, 0.61 to 0.80 on a Mac, 0.381 and
///   0.437 inside the full suite on Linux, 0.173 to 0.311 with 24 busy
///   loops on a 4-vCPU Linux runner (a1b5319), and 0.142 to 0.315 with 24
///   busy loops on an EPYC 9V74 (4f329ff, the lowest seen).
///
/// So the floor is 1.4x under the head's lowest and 1.7x over main's
/// highest Linux figure (0.060). With applying unbounded the share
/// was 0.033 to 0.339 on hosted runners: the floor does not catch that,
/// the counters do. The floor was 0.5 until a hosted macOS run gave 0.441.
///
/// Not asserted, printed: how many puts were answered `Ok` while the
/// status request waited, and how long it waited.
#[test]
fn a_burst_of_writes_is_bounded_in_the_queue_and_does_not_starve_the_ticks() {
    let nodes = free_bases(3, 2);
    let mut cl = Cluster::new(1_000_000);
    // 2 to 4 s: a busy runner must not move the leadership mid-burst.
    cl.election_tick = 400;
    // 20 s: a held write answers Ok, not Timeout, on a loaded machine (the
    // default 2 s let 144 of 4,096 time out inside the full suite on a Mac).
    cl.request_timeout_ticks = 4_000;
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
    let status = cl.running[&leader].status(0).unwrap();

    const N: u64 = 100_000;
    let s = TcpStream::connect(&addr).unwrap();
    let mut r = s.try_clone().unwrap();
    let oks = Arc::new(AtomicU64::new(0));
    let reader = {
        let oks = oks.clone();
        std::thread::spawn(move || {
            let mut kinds: BTreeMap<&'static str, u64> = BTreeMap::new();
            for _ in 0..N {
                let (_, payload) = read_frame(&mut r).unwrap();
                let body = Response::decode(&payload).unwrap().body;
                if body == ResponseBody::Ok {
                    oks.fetch_add(1, Ordering::Relaxed);
                }
                *kinds.entry(kind(&body)).or_default() += 1;
            }
            kinds
        })
    };
    let ticks0 = status.ticks.load(Ordering::Relaxed);
    let started = Instant::now();
    let mut w = BufWriter::new(s);
    for i in 1..=N {
        write_frame(&mut w, TAG_REQUEST, &put(i, i).encode()).unwrap();
    }
    w.flush().unwrap();

    // The status request, on a connection of its own.
    let mut st = TcpStream::connect(&addr).unwrap();
    let ok_before = oks.load(Ordering::Relaxed);
    let asked = Instant::now();
    let req = Request {
        id: 1,
        kind: RequestKind::Status,
        session: None,
    };
    write_frame(&mut st, TAG_REQUEST, &req.encode()).unwrap();
    let (_, payload) = read_frame(&mut st).unwrap();
    let ok_during = oks.load(Ordering::Relaxed) - ok_before;
    let waited = asked.elapsed();
    assert!(matches!(
        Response::decode(&payload).unwrap().body,
        ResponseBody::Status(_)
    ));

    let kinds = reader.join().unwrap();
    let ticks = status.ticks.load(Ordering::Relaxed) - ticks0;
    let took = started.elapsed();
    let due = took.as_secs_f64() / 0.005;
    let share = ticks as f64 / due;
    // Written past libtest's capture (it captures only the print macros),
    // so a passing run's share shows in CI logs beside the 0.1 floor.
    {
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "TICK-SHARE admission burst: {share:.3} ({ticks} of {due:.0} due in {took:?}; floor 0.1)"
        );
    }
    let queued_peak = status.admission.queued_peak.load(Ordering::Relaxed);
    let late = status.late_applies_peak.load(Ordering::Relaxed);
    let late_rounds = status.late_rounds_peak.load(Ordering::Relaxed);
    eprintln!(
        "{ok_during} ok answers while status waited {waited:?}; answers {kinds:?}; \
         queued peak {queued_peak}; late applies peak {late}; late rounds peak {late_rounds}; \
         tick share {share:.3} ({ticks} of {due:.0} in {took:?})"
    );
    // Every answer is an accepted write or a refusal.
    assert_eq!(
        kinds.get("ok").unwrap_or(&0) + kinds.get("overloaded").unwrap_or(&0),
        N,
        "{kinds:?}"
    );
    // At most the bound waited, plus the status request itself.
    assert!(queued_peak <= MAX_QUEUED_REQUESTS + 1, "{queued_peak}");
    assert!(
        status.pending_writes_peak.load(Ordering::Relaxed) <= MAX_PENDING_WRITES as u64,
        "{}",
        status.pending_writes_peak.load(Ordering::Relaxed)
    );
    assert_eq!(status.leader(), Some(leader));
    assert_eq!(status.term.load(Ordering::Relaxed), before.term);
    // What bounds a pass, whatever the machine's load: once the next tick
    // is due, a pass applies at most one more committed entry.
    assert!(
        late <= 1,
        "a pass applied {late} entries after its tick was due"
    );
    // And starts at most one Raft round (its first) once the tick is due.
    assert!(
        late_rounds <= 1,
        "a pass started {late_rounds} rounds after its tick was due"
    );
    assert!(
        share >= 0.1,
        "the leader ran {ticks} ticks of {due:.0} due ({share:.3}) during the burst ({took:?})"
    );
    // Every 997th key: if present, it holds the value written. (Which
    // keys were answered Ok is not tracked here; writeflood reads back
    // every one.)
    let mut checked = 0;
    for i in (1..=N).step_by(997) {
        if let Some(v) = c.get(format!("w{i:08}").as_bytes()).unwrap() {
            assert_eq!(v, vec![7u8; 256]);
            checked += 1;
        }
    }
    eprintln!("{checked} sampled keys present");
    // The burst over, the leader takes writes again: the count the
    // readers refuse by is republished as the pending writes commit.
    c.put(b"after", b"v").unwrap();
}

/// A leader that cannot commit holds at most `MAX_PENDING_WRITES` writes;
/// the rest are refused before they are proposed, and the ones it holds
/// commit once it can. The leader is cut off from its followers' answers
/// (its heartbeats still reach them, so no election starts) and gets
/// 10,000 puts in batches of 1,000, each sent only once the leader has
/// taken or refused every put before it, so at most 1,000 are ever queued
/// and the queue bound refuses none of them. Until the heal no held
/// write can answer (none commits, and none times out: 20 s), so the
/// first 10,000 - 4,096 answers are exactly the refusals.
#[test]
fn a_leader_that_cannot_commit_holds_at_most_the_pending_bound() {
    let nodes = free_bases(3, 2);
    let mut cl = Cluster::new(1_000_000);
    cl.check_quorum = false;
    cl.election_tick = 400;
    cl.request_timeout_ticks = 4_000;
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
    let status = cl.running[&leader].status(0).unwrap();
    let others: Vec<u64> = (1..=3).filter(|n| *n != leader).collect();
    Client::new(vec![addr.clone()])
        .chaos(others.clone(), 0)
        .unwrap();

    const N: u64 = 10_000;
    let held = MAX_PENDING_WRITES as u64;
    let s = TcpStream::connect(&addr).unwrap();
    let mut r = s.try_clone().unwrap();
    let mut w = BufWriter::new(s);
    for batch in 0..N / 1_000 {
        for i in batch * 1_000 + 1..=(batch + 1) * 1_000 {
            write_frame(&mut w, TAG_REQUEST, &put(i, i).encode()).unwrap();
        }
        w.flush().unwrap();
        // Not "the queue is empty": that holds before the reader has read
        // the batch, and on a slow runner the batches then pile up.
        let sent = (batch + 1) * 1_000;
        wait_until(
            "the leader to take or refuse every put",
            Duration::from_secs(30),
            || {
                status.admission.pending_writes.load(Ordering::Relaxed)
                    + status.refused_writes.load(Ordering::Relaxed)
                    + status.admission.refused.load(Ordering::Relaxed)
                    == sent
            },
        );
    }
    let mut refused_ids = Vec::new();
    for _ in 0..N - held {
        let resp = Response::decode(&read_frame(&mut r).unwrap().1).unwrap();
        assert_eq!(resp.body, ResponseBody::Overloaded, "{}", resp.id);
        refused_ids.push(resp.id);
    }
    let by_loop = status.refused_writes.load(Ordering::Relaxed);
    let by_reader = status.admission.refused.load(Ordering::Relaxed);
    let peak = status.pending_writes_peak.load(Ordering::Relaxed);
    eprintln!("refused {by_loop} by the loop, {by_reader} by readers; pending peak {peak}");
    assert_eq!(by_loop + by_reader, N - held);
    assert_eq!(peak, held);
    // The first `held` puts were taken: every refusal is a later one.
    refused_ids.sort_unstable();
    assert_eq!(refused_ids, (held + 1..=N).collect::<Vec<u64>>());
    assert_eq!(status.leader(), Some(leader));
    assert_eq!(status.term.load(Ordering::Relaxed), before.term);

    // At the bound, an admin write is proposed, not refused (by the loop
    // or a reader): a split, answered once it commits after the heal.
    const SPLIT: u64 = N + 1;
    let split = Request {
        id: SPLIT,
        session: None,
        kind: RequestKind::Split {
            at: b"zzz".to_vec(),
            new_shard: 1,
        },
    };
    write_frame(&mut w, TAG_REQUEST, &split.encode()).unwrap();
    w.flush().unwrap();
    wait_until("the split to be proposed", Duration::from_secs(30), || {
        status.admission.pending_writes.load(Ordering::Relaxed) == held + 1
    });
    // The library client is refused too, and retries until it is taken.
    let refused = by_loop + by_reader;
    let late_put = {
        let map = admin.map.clone();
        std::thread::spawn(move || {
            let mut c = ShardedClient::new(map);
            c.timeout = Duration::from_secs(30);
            c.put(b"k1", b"v")
        })
    };
    wait_until(
        "the client's put to be refused",
        Duration::from_secs(30),
        || {
            status.refused_writes.load(Ordering::Relaxed)
                + status.admission.refused.load(Ordering::Relaxed)
                > refused
        },
    );

    // Healed: the held puts and the split commit and are answered Ok, and
    // the client's retry is taken.
    Client::new(vec![addr.clone()]).chaos(vec![], 0).unwrap();
    for _ in 0..held + 1 {
        let resp = Response::decode(&read_frame(&mut r).unwrap().1).unwrap();
        assert_eq!(resp.body, ResponseBody::Ok, "{}", resp.id);
        assert!(resp.id <= held || resp.id == SPLIT, "{}", resp.id);
    }
    late_put.join().unwrap().unwrap();
    assert_eq!(c.get(b"k1").unwrap(), Some(b"v".to_vec()));
    assert_eq!(
        c.get(format!("w{held:08}").as_bytes()).unwrap(),
        Some(vec![7u8; 256])
    );
}

/// Refusal under a read flood, end to end. The read floods elsewhere
/// (tests/slow_disk.rs, tests/read_index_batching.rs) keep their client
/// under the queue bound (`common::pipeline_resending`), so they measure
/// the loop and never see a refusal; this test is where a get refused at
/// the queue bound is checked through a real connection.
///
/// The leader is slowed (a 20 ms chaos disk stall in every pass, as in
/// slow_disk.rs), so its queue fills on any machine: one connection
/// pipelines 20,000 gets of a written key. Each is answered either with
/// the value or `Overloaded`, at least one is refused, the replica's
/// refusal count matches, the queue never held more than the bound (one
/// more for a status request), and a status request sent mid-flood on
/// another connection is answered, not refused.
#[test]
fn a_read_flood_at_a_slowed_leader_is_refused_past_the_queue_bound() {
    let nodes = free_bases(3, 2);
    let mut cl = Cluster::new(10_000);
    // As in slow_disk.rs: the stalled leader stays leader.
    cl.check_quorum = false;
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
    let status = cl.running[&leader].status(0).unwrap();
    let refused0 = status.admission.refused.load(Ordering::Relaxed);
    Client::new(vec![addr.clone()]).chaos(vec![], 20).unwrap();
    std::thread::sleep(Duration::from_millis(200));

    const N: u64 = 20_000;
    let s = TcpStream::connect(&addr).unwrap();
    let mut r = s.try_clone().unwrap();
    let reader = std::thread::spawn(move || {
        let mut kinds: BTreeMap<String, u64> = BTreeMap::new();
        for _ in 0..N {
            let (_, payload) = read_frame(&mut r).unwrap();
            let body = Response::decode(&payload).unwrap().body;
            let k = match body {
                ResponseBody::Value(Some(v)) if v == b"v" => "value".to_string(),
                ResponseBody::Overloaded => "overloaded".to_string(),
                other => format!("{other:?}"),
            };
            *kinds.entry(k).or_default() += 1;
        }
        kinds
    });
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
    let mut st = TcpStream::connect(&addr).unwrap();
    let req = Request {
        id: 1,
        kind: RequestKind::Status,
        session: None,
    };
    write_frame(&mut st, TAG_REQUEST, &req.encode()).unwrap();
    let (_, payload) = read_frame(&mut st).unwrap();
    let status_body = Response::decode(&payload).unwrap().body;
    let kinds = reader.join().unwrap();
    Client::new(vec![addr.clone()]).chaos(vec![], 0).unwrap();

    let refused = status.admission.refused.load(Ordering::Relaxed) - refused0;
    let queued_peak = status.admission.queued_peak.load(Ordering::Relaxed);
    eprintln!("answers {kinds:?}; refused {refused}; queued peak {queued_peak}");
    assert!(
        matches!(status_body, ResponseBody::Status(_)),
        "status got {status_body:?}"
    );
    let value = kinds.get("value").copied().unwrap_or(0);
    let overloaded = kinds.get("overloaded").copied().unwrap_or(0);
    assert_eq!(value + overloaded, N, "{kinds:?}");
    assert!(overloaded > 0, "no get was refused: {kinds:?}");
    assert_eq!(overloaded, refused);
    assert!(queued_peak <= MAX_QUEUED_REQUESTS + 1, "{queued_peak}");
    assert_eq!(
        admin.leader(0).map(|(n, s)| (n, s.term)).ok(),
        Some((leader, before.term))
    );
}
