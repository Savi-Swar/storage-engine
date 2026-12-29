//! A read admitted before a split and served after the split and a
//! merge's first step, on real nodes over localhost TCP.
//!
//! Its own test binary: run beside `a_write_logged_behind_a_split_is_\
//! redirected_not_dropped` in tests/rebalance.rs, that timing-bound test
//! (followers slowed 300 ms, check-quorum off) failed in most runs of the
//! binary on one Mac (round 0, "has no leader" or a 30 s read timeout),
//! and in none without this test. Cargo runs test binaries one at a time.

use lsm::replicated::txn::{Read, TxnOp, TxnReply};
use lsm::replicated::{
    Admin, Client, ClientError, RequestKind, ResponseBody, ShardMap, ShardedClient,
};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

mod common;
use common::{free_bases, Cluster};

fn key(i: usize) -> Vec<u8> {
    format!("k{i:04}").into_bytes()
}

fn client(map: &ShardMap) -> ShardedClient {
    let mut c = ShardedClient::new(map.clone());
    c.timeout = Duration::from_secs(20);
    c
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
    // A held read whose read index has applied is served once released,
    // whatever its deadline. One whose index has not applied by then and
    // is past its request timeout is answered `Timeout` by expiry, and its
    // retry meets admission, never the serve-time check this test is
    // about. 30 s, far past every hold (asserted below), keeps that out.
    cl.request_timeout_ticks = 6_000;
    let hold_limit = Duration::from_secs(15);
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
    let held_since = Instant::now();
    // Reads shard 0's three replicas have admitted (placement checked
    // against the bounds of the moment, then held).
    let admitted = |cl: &Cluster| -> u64 {
        (1..=3)
            .map(|id| {
                cl.running[&id]
                    .status(0)
                    .unwrap()
                    .reads_admitted
                    .load(Ordering::Relaxed)
            })
            .sum()
    };
    let admitted_before = admitted(&cl);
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
    // Split only once every read is admitted, under the bounds from
    // before the split: a fixed 300 ms sleep assumed they all were, and a
    // read that arrives after its replica applies the split is answered
    // WrongShard instead.
    let deadline = Instant::now() + Duration::from_secs(30);
    while admitted(&cl) < admitted_before + readers.len() as u64 {
        assert!(
            Instant::now() < deadline,
            "not every held read was admitted"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(admitted(&cl), admitted_before + readers.len() as u64);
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
    // Shard 1's replicas: reads admitted, and reads refused when served.
    let right_count = |cl: &Cluster, refused: bool| -> u64 {
        (1..=3)
            .map(|id| {
                let s = cl.running[&id].status(1).unwrap();
                if refused {
                    s.reads_refused_at_serve.load(Ordering::SeqCst)
                } else {
                    s.reads_admitted.load(Ordering::SeqCst)
                }
            })
            .sum()
    };
    for addr in &right_addrs {
        let mut probe = Client::new(vec![addr.clone()]);
        let deadline = Instant::now() + Duration::from_secs(10);
        while probe.call(RequestKind::Get { key: key(99) }).ok()
            != Some(ResponseBody::Value(Some(b"v".to_vec())))
        {
            assert!(Instant::now() < deadline, "{addr} never caught up");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    // Counted after the probes (reads too), before the held gets.
    let (right_admitted, right_refused) = (right_count(&cl, false), right_count(&cl, true));
    let mut frozen_readers = Vec::new();
    for addr in &right_addrs {
        Client::new(vec![addr.clone()]).hold_reads(true).unwrap();
        frozen_readers.push((addr.clone(), held(addr, RequestKind::Get { key: key(75) })));
    }
    // Freeze only once every one is admitted, before the freeze: a fixed
    // 300 ms sleep assumed they were, and a get that arrives after its
    // replica applies the freeze is refused at admission, untested here.
    let n_frozen = frozen_readers.len() as u64;
    let deadline = Instant::now() + Duration::from_secs(30);
    while right_count(&cl, false) < right_admitted + n_frozen {
        assert!(
            Instant::now() < deadline,
            "not every get on the right shard was admitted"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(right_count(&cl, false), right_admitted + n_frozen);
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
    }
    assert!(
        held_since.elapsed() < hold_limit,
        "reads held {:?}, too near the request timeout",
        held_since.elapsed()
    );
    for addr in &addrs {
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
    // Each was refused when served, not at a second admission: the path
    // this check is for.
    assert_eq!(
        right_count(&cl, true) - right_refused,
        n_frozen,
        "gets on the right shard refused at serve time"
    );
    // The released reads are served now, mid-merge. None may answer yet.
    std::thread::sleep(Duration::from_millis(500));
    let early: Vec<_> = readers
        .iter()
        .filter(|(_, _, r)| r.is_finished())
        .map(|(a, w, _)| format!("{w} at {a}"))
        .collect();
    // Writes into the absorbed range are refused too (`Timeout`, so a
    // client asks again), at admission: inside the widened bounds alone a
    // put would be logged and applied before the rows it lands among.
    // Every replica, so the leader is among them; nothing may be
    // acknowledged.
    for addr in &addrs {
        let mut w = Client::new(vec![addr.clone()]);
        w.timeout = Duration::from_millis(600);
        match w.call(RequestKind::Put {
            key: key(75),
            value: b"mid-merge".to_vec(),
        }) {
            Err(ClientError::Unavailable(why))
                if why.contains("timed out") || why.contains("redirected") => {}
            other => panic!("{addr}: a put into the absorbed range got {other:?}"),
        }
    }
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
