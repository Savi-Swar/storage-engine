//! Cross-shard transactions (two-phase commit over Raft groups) on three
//! real nodes with two shards: a bank-transfer invariant under concurrent
//! transfers, and recovery from clients that die mid-commit.

use lsm::replicated::txn::{self, Read, TxnOp, TxnReply};
use lsm::replicated::{
    Admin, Client, RequestKind, ResponseBody, ShardMap, ShardedClient, TxnError,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod common;
use common::{free_bases, Cluster};

const ACCOUNTS: usize = 8;
const START: i64 = 100;

fn acct(i: usize) -> Vec<u8> {
    // Half below the split key "m", half above.
    let side = if i.is_multiple_of(2) { "a" } else { "z" };
    format!("{side}/acct{i}").into_bytes()
}

fn client(map: &ShardMap) -> ShardedClient {
    let mut c = ShardedClient::new(map.clone());
    c.timeout = Duration::from_secs(20);
    c
}

fn group(map: &ShardMap, shard: u64) -> Client {
    let mut c = Client::new(map.shard_addrs(map.get(shard).unwrap()));
    c.timeout = Duration::from_secs(20);
    c
}

fn raw(c: &mut Client, op: TxnOp) -> TxnReply {
    match c.call(RequestKind::Txn(op)).unwrap() {
        ResponseBody::Txn(r) => r,
        other => panic!("{other:?}"),
    }
}

fn balance(v: Option<Vec<u8>>) -> i64 {
    String::from_utf8(v.unwrap()).unwrap().parse().unwrap()
}

fn two_shards() -> (Cluster, Admin) {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes));
    assert_eq!(admin.split(b"m").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    (cl, admin)
}

/// Sum of all balances in one snapshot.
fn total(c: &mut ShardedClient) -> i64 {
    let t = c.begin().unwrap();
    (0..ACCOUNTS)
        .map(|i| balance(c.txn_get(&t, &acct(i)).unwrap()))
        .sum()
}

#[test]
fn transfers_across_shards_keep_the_total() {
    let (_cl, admin) = two_shards();
    let mut c = client(&admin.map);
    let mut t = c.begin().unwrap();
    for i in 0..ACCOUNTS {
        t.put(&acct(i), START.to_string().as_bytes());
    }
    c.commit(t).unwrap();
    let want = START * ACCOUNTS as i64;
    assert_eq!(total(&mut c), want);

    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let conflicts = Arc::new(AtomicU64::new(0));
    let mut workers = Vec::new();
    for w in 0..4u64 {
        let map = admin.map.clone();
        let (stop, committed, conflicts) = (stop.clone(), committed.clone(), conflicts.clone());
        workers.push(std::thread::spawn(move || {
            let mut c = client(&map);
            let mut n = w;
            while !stop.load(Ordering::Relaxed) {
                n = n
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let from = (n >> 33) as usize % ACCOUNTS;
                let to = (from + 1 + (n >> 40) as usize % (ACCOUNTS - 1)) % ACCOUNTS;
                let mut t = c.begin().unwrap();
                let a = balance(c.txn_get(&t, &acct(from)).unwrap());
                let b = balance(c.txn_get(&t, &acct(to)).unwrap());
                t.put(&acct(from), (a - 7).to_string().as_bytes());
                t.put(&acct(to), (b + 7).to_string().as_bytes());
                match c.commit(t) {
                    Ok(_) => committed.fetch_add(1, Ordering::Relaxed),
                    Err(TxnError::Conflict(_)) => conflicts.fetch_add(1, Ordering::Relaxed),
                    Err(e) => panic!("transfer: {e}"),
                };
            }
        }));
    }
    // Every snapshot taken while transfers run sees the same total: no
    // half-applied transfer is ever visible, on either shard. Run until
    // TARGET transfers commit (or a generous deadline on a loaded machine)
    // instead of for a fixed number of snapshots: how many commit in a
    // fixed window depends on the machine's load, the invariant does not.
    const TARGET: u64 = 50;
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    let mut snapshots = 0;
    while snapshots < 40
        || (committed.load(Ordering::Relaxed) < TARGET && std::time::Instant::now() < deadline)
    {
        assert_eq!(total(&mut c), want);
        snapshots += 1;
    }
    stop.store(true, Ordering::Relaxed);
    for w in workers {
        w.join().unwrap();
    }
    assert_eq!(total(&mut c), want);
    let ok = committed.load(Ordering::Relaxed);
    // The invariant is the test; at least one commit shows the transfers
    // were not all refused.
    assert!(ok >= 1, "no transfer committed");
    eprintln!(
        "transfers: {ok} committed, {} conflicts, {snapshots} snapshots",
        conflicts.load(Ordering::Relaxed)
    );
}

/// The client's phase counters (used by the TPC-C profile) attribute one
/// cross-shard transaction correctly: two oracle calls, one remote read (a
/// read of the transaction's own write is served locally), one prewrite
/// per shard, a phase 2, and no rollback or lock wait.
#[test]
fn the_client_attributes_a_transaction_to_its_phases() {
    let (_cl, admin) = two_shards();
    let mut c = client(&admin.map);
    let before = c.stats;
    let mut t = c.begin().unwrap();
    c.txn_get(&t, &acct(0)).unwrap();
    t.put(&acct(0), b"1");
    t.put(&acct(ACCOUNTS - 1), b"2");
    c.txn_get(&t, &acct(0)).unwrap();
    c.commit(t).unwrap();
    let d = c.stats.since(&before);
    assert_eq!(
        (d.tso_calls, d.reads, d.prewrite_groups, d.lock_waits),
        (2, 1, 2, 0),
        "{d:?}"
    );
    let zero = Duration::ZERO;
    assert!(
        d.tso > zero && d.read > zero && d.prewrite > zero && d.commit > zero,
        "{d:?}"
    );
    assert_eq!((d.lock_wait, d.rollback), (zero, zero), "{d:?}");
}

/// The servers' own split of a read's time (Status `reads`, summed by the
/// TPC-C profile): N reads served by the leader count N, the ReadIndex
/// round is timed, Raft traffic is counted, and the parts add up to no more
/// than the client's wall time around them.
///
/// The counters are one leader's, so a round in which leadership moved
/// (an election on a starved CI runner, 5 ms ticks; CI run 47586355685)
/// measures nothing and is run again. Every assert below still applies,
/// unchanged, to the round that is kept. At most 2 rounds are redone: one
/// starved round is noise, but leadership moving again and again under
/// reads alone is a bug worth failing on.
#[test]
fn the_server_splits_each_reads_time() {
    let (_cl, admin) = two_shards();
    const N: u64 = 200;
    const MAX_REDONE: usize = 2;
    let mut moved = Vec::new();
    let (d, wall) = loop {
        let (l, before) = admin.leader(0).unwrap();
        let mut c = Client::new(vec![admin.map.shard_addr(l, 0).unwrap()]);
        c.timeout = Duration::from_secs(20);
        let t0 = Instant::now();
        for _ in 0..N {
            c.get(b"a/k").unwrap();
        }
        let wall = t0.elapsed().as_micros() as u64;
        let (l2, after) = admin.leader(0).unwrap();
        if l2 == l && after.term == before.term {
            break (after.reads.since(&before.reads), wall);
        }
        moved.push((l, before.term, l2, after.term));
        assert!(
            moved.len() <= MAX_REDONE,
            "leadership moved in {} rounds (at most {MAX_REDONE} may be redone): {moved:?}",
            moved.len()
        );
    };
    println!(
        "rounds redone after a leadership change: {} {moved:?}",
        moved.len()
    );
    assert_eq!(d.reads, N, "{d:?}");
    assert!(d.index_us > 0 && d.serve_us > 0, "{d:?}");
    let parts = d.queue_us + d.index_us + d.apply_us + d.serve_us;
    assert!(
        parts <= wall,
        "server time {parts} us > client wall {wall} us: {d:?}"
    );
    // Every read needs a heartbeat round to two followers and their replies.
    assert!(d.msgs_out >= 2 * N && d.msgs_in >= 2 * N, "{d:?}");
}

#[test]
fn readers_finish_transactions_whose_client_died() {
    let (_cl, admin) = two_shards();
    let mut c = client(&admin.map);
    let (p, s) = (b"a/primary".to_vec(), b"z/secondary".to_vec());
    let mut g0 = group(&admin.map, 0);
    let mut g1 = group(&admin.map, 1);

    // 1. Died after prewriting both keys, before committing: once the lock
    //    expires, a reader rolls it back and sees the old (absent) value.
    let t1 = c.timestamp().unwrap();
    let pre = |k: &[u8], v: &str| TxnOp::Prewrite {
        start_ts: t1,
        primary: p.clone(),
        ttl: txn::ms(50),
        muts: vec![(k.to_vec(), Some(v.as_bytes().to_vec()))],
    };
    assert_eq!(
        raw(&mut g0, pre(&p, "p1")),
        TxnReply::Outcome(txn::Outcome::Ok)
    );
    assert_eq!(
        raw(&mut g1, pre(&s, "s1")),
        TxnReply::Outcome(txn::Outcome::Ok)
    );
    std::thread::sleep(Duration::from_millis(100));
    let r = c.begin().unwrap();
    assert_eq!(c.txn_get(&r, &s).unwrap(), None);
    assert_eq!(c.txn_get(&r, &p).unwrap(), None);
    // The dead client's commit can no longer succeed.
    let late = TxnOp::Commit {
        keys: vec![p.clone()],
        start_ts: t1,
        commit_ts: c.timestamp().unwrap(),
    };
    assert_eq!(raw(&mut g0, late), TxnReply::Outcome(txn::Outcome::Aborted));

    // 2. Died after committing the primary, before the secondary: the
    //    transaction is committed, and a reader rolls the secondary forward.
    let t2 = c.timestamp().unwrap();
    let pre = |k: &[u8], v: &str| TxnOp::Prewrite {
        start_ts: t2,
        primary: p.clone(),
        ttl: txn::ms(60_000),
        muts: vec![(k.to_vec(), Some(v.as_bytes().to_vec()))],
    };
    raw(&mut g0, pre(&p, "p2"));
    raw(&mut g1, pre(&s, "s2"));
    let c2 = c.timestamp().unwrap();
    let commit_p = TxnOp::Commit {
        keys: vec![p.clone()],
        start_ts: t2,
        commit_ts: c2,
    };
    assert_eq!(raw(&mut g0, commit_p), TxnReply::Outcome(txn::Outcome::Ok));
    let r = c.begin().unwrap();
    assert_eq!(c.txn_get(&r, &s).unwrap().as_deref(), Some(&b"s2"[..]));
    assert_eq!(c.txn_get(&r, &p).unwrap().as_deref(), Some(&b"p2"[..]));
    // The secondary is now committed at the primary's timestamp.
    let check = TxnOp::Check {
        key: s.clone(),
        start_ts: t2,
    };
    assert_eq!(
        raw(&mut g1, check),
        TxnReply::Status(txn::KeyStatus::Committed { commit_ts: c2 })
    );
    // A snapshot from before the commit still reads nothing there.
    let get = TxnOp::Get {
        key: s.clone(),
        ts: c2 - 1,
    };
    assert_eq!(raw(&mut g1, get), TxnReply::Read(Read::Value(None)));

    // 3. Plain keys may not alias transactional rows.
    assert!(c.put(b"a/x\x00\x00l", b"v").is_err());
}

/// `txn_get_many` gives the answers `txn_get` gives, key by key, in one
/// request per shard: own writes, missing keys, an older snapshot, and
/// keys locked by a client that died (rolled forward or back).
#[test]
fn batched_reads_answer_like_single_reads() {
    let (_cl, admin) = two_shards();
    let mut c = client(&admin.map);
    let mut g0 = group(&admin.map, 0);
    let mut g1 = group(&admin.map, 1);
    let ok = TxnReply::Outcome(txn::Outcome::Ok);

    let mut t = c.begin().unwrap();
    for i in 0..6 {
        t.put(&acct(i), format!("v1-{i}").as_bytes());
    }
    c.commit(t).unwrap();
    let old = c.begin().unwrap();
    let mut t = c.begin().unwrap();
    t.put(&acct(0), b"v2-0");
    t.put(&acct(1), b"v2-1");
    t.delete(&acct(2));
    c.commit(t).unwrap();

    // A client that died after committing its primary: two secondaries
    // (one per shard) still locked. And one that died before committing.
    let (p, s0, s1) = (b"a/p".to_vec(), b"a/s".to_vec(), b"z/s".to_vec());
    let t2 = c.timestamp().unwrap();
    let pre = |start_ts: u64, primary: &[u8], ttl: u64, ks: &[&[u8]]| TxnOp::Prewrite {
        start_ts,
        primary: primary.to_vec(),
        ttl: txn::ms(ttl),
        muts: ks.iter().map(|k| (k.to_vec(), Some(k.to_vec()))).collect(),
    };
    assert_eq!(raw(&mut g0, pre(t2, &p, 60_000, &[&p, &s0])), ok);
    assert_eq!(raw(&mut g1, pre(t2, &p, 60_000, &[&s1])), ok);
    let commit_p = TxnOp::Commit {
        keys: vec![p.clone()],
        start_ts: t2,
        commit_ts: c.timestamp().unwrap(),
    };
    assert_eq!(raw(&mut g0, commit_p), ok);
    let (dp, ds) = (b"z/dead-p".to_vec(), b"a/dead-s".to_vec());
    let t3 = c.timestamp().unwrap();
    assert_eq!(raw(&mut g1, pre(t3, &dp, 50, &[&dp])), ok);
    assert_eq!(raw(&mut g0, pre(t3, &dp, 50, &[&ds])), ok);
    std::thread::sleep(Duration::from_millis(100));

    let mut r = c.begin().unwrap();
    r.put(&acct(3), b"mine");
    r.delete(&acct(5));
    let keys = vec![
        acct(0),
        acct(1),
        acct(2),
        acct(3),
        acct(4),
        acct(5),
        b"a/none".to_vec(),
        b"z/none".to_vec(),
        s0.clone(),
        s1.clone(),
        p.clone(),
        ds.clone(),
        dp.clone(),
        acct(0),
    ];
    let v = |s: &[u8]| Some(s.to_vec());
    let want = vec![
        v(b"v2-0"),
        v(b"v2-1"),
        None,
        v(b"mine"),
        v(b"v1-4"),
        None,
        None,
        None,
        v(&s0),
        v(&s1),
        v(&p),
        None,
        None,
        v(b"v2-0"),
    ];
    let before = c.stats;
    assert_eq!(c.txn_get_many(&r, &keys).unwrap(), want);
    let d = c.stats.since(&before);
    // 12 keys go to the shards (2 are the reader's own writes): one request
    // per shard, then one each for the 4 keys that were locked.
    assert_eq!((d.reads, d.read_rounds), (12, 6), "{d:?}");
    for (k, w) in keys.iter().zip(&want) {
        assert_eq!(
            &c.txn_get(&r, k).unwrap(),
            w,
            "{}",
            String::from_utf8_lossy(k)
        );
    }
    // The locks are settled now: the same batch is two requests.
    let before = c.stats;
    assert_eq!(c.txn_get_many(&r, &keys).unwrap(), want);
    let d = c.stats.since(&before);
    assert_eq!((d.reads, d.read_rounds), (12, 2), "{d:?}");

    // An older snapshot reads the older versions.
    let first: Vec<Vec<u8>> = (0..3).map(acct).collect();
    assert_eq!(
        c.txn_get_many(&old, &first).unwrap(),
        [v(b"v1-0"), v(b"v1-1"), v(b"v1-2")]
    );
    assert_eq!(
        c.txn_get_many(&old, &[]).unwrap(),
        Vec::<Option<Vec<u8>>>::new()
    );

    // A shard refuses a batch that holds a key it does not own, and a
    // client whose map predates the split still gets every answer.
    let stray = TxnOp::MultiGet {
        keys: vec![acct(0), acct(1)],
        ts: r.start_ts,
    };
    match g0.call(RequestKind::Txn(stray)).unwrap() {
        ResponseBody::WrongShard { shard: 1, .. } => {}
        other => panic!("{other:?}"),
    }
    let mut stale = client(&ShardMap::single(admin.map.nodes.clone()));
    let fresh = stale.begin().unwrap();
    assert_eq!(
        stale.txn_get_many(&fresh, &first).unwrap(),
        [v(b"v2-0"), v(b"v2-1"), None]
    );
}
