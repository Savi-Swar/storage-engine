//! Cross-shard transactions (two-phase commit over Raft groups) on three
//! real nodes with two shards: a bank-transfer invariant under concurrent
//! transfers, and recovery from clients that die mid-commit.

use lsm::replicated::command::{Request, Response};
use lsm::replicated::server::MAX_HOLD_MS;
use lsm::replicated::transport::{read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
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

/// Phase 2 is one commit request per shard: the request for the primary's
/// shard carries every key the transaction wrote there, so nothing is sent
/// for them again. Afterwards no key is left locked: a reader of all of
/// them waits on nothing and sees the new values.
#[test]
fn a_commit_is_one_request_per_shard_and_leaves_no_lock() {
    let (_cl, admin) = two_shards();
    let mut c = client(&admin.map);
    // Three keys in the primary's shard (below the split key "m"), two
    // in the other (`acct`: even below, odd above).
    let keys = [acct(0), acct(2), acct(4), acct(1), acct(3)];
    assert!(keys[..3].iter().all(|k| k.as_slice() < b"m".as_slice()));
    assert!(keys[3..].iter().all(|k| k.as_slice() > b"m".as_slice()));
    let before = c.stats;
    let mut t = c.begin().unwrap();
    for (i, k) in keys.iter().enumerate() {
        t.put(k, format!("v{i}").as_bytes());
    }
    c.commit(t).unwrap();
    let d = c.stats.since(&before);
    assert_eq!((d.prewrite_groups, d.commit_requests), (2, 2), "{d:?}");

    let before = c.stats;
    let t = c.begin().unwrap();
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(
            c.txn_get(&t, k).unwrap(),
            Some(format!("v{i}").into_bytes()),
            "key {i}"
        );
    }
    let d = c.stats.since(&before);
    assert_eq!(d.lock_waits, 0, "a key was still locked: {d:?}");

    // One shard only: one request.
    let before = c.stats;
    let mut t = c.begin().unwrap();
    t.put(&acct(0), b"a");
    t.put(&acct(2), b"b");
    c.commit(t).unwrap();
    assert_eq!(c.stats.since(&before).commit_requests, 1);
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

/// Read a counter and write it back plus one, in one transaction; with
/// `hold`, queue for the row first.
fn bump(c: &mut ShardedClient, key: &[u8], hold: bool) -> Result<u64, TxnError> {
    let held = hold.then(|| c.hold_rows(&[key.to_vec()]));
    let mut t = c.begin()?;
    let n = c.txn_get(&t, key)?.map_or(0, |v| balance(Some(v)));
    t.put(key, (n + 1).to_string().as_bytes());
    let r = c.commit(t);
    if let Some(h) = held {
        c.release_rows(h);
    }
    r
}

/// Retried, under `under_one_leader`, only if shard 0's leader moved: a
/// leader that steps down drops its holds, so a holder that took its start
/// timestamp before can conflict with the next holder the new leader lets
/// in. In run 48428079181 shard 0's leader stepped down 65 ms after the
/// first transaction (term 3, back at term 4), and one holder conflicted
/// that way with no hold missed.
#[test]
fn holders_of_a_row_take_turns_instead_of_conflicting() {
    let (cl, admin) = two_shards();
    const WORKERS: u64 = 4;
    const EACH: u64 = 15;
    let mut round = 0;
    under_one_leader(&cl, &admin, || {
        // A fresh row per attempt, so each counts from 0.
        round += 1;
        let key = format!("a/counter{round}").into_bytes();
        let mut workers = Vec::new();
        for _ in 0..WORKERS {
            let (map, key) = (admin.map.clone(), key.clone());
            workers.push(std::thread::spawn(move || {
                let mut c = client(&map);
                c.hold_wait_ms = 1_500;
                let (mut done, mut conflicts) = (0, 0u64);
                while done < EACH {
                    match bump(&mut c, &key, true) {
                        Ok(_) => done += 1,
                        Err(TxnError::Conflict(_)) => conflicts += 1,
                        Err(e) => panic!("bump: {e}"),
                    }
                }
                (conflicts, c.stats)
            }));
        }
        let (mut conflicts, mut holds, mut missed) = (0, 0, 0);
        for w in workers {
            let (c, stats) = w.join().unwrap();
            conflicts += c;
            holds += stats.holds;
            missed += stats.holds_missed;
        }
        // Whatever the leader did, every increment landed exactly once.
        let mut c = client(&admin.map);
        let t = c.begin().unwrap();
        assert_eq!(
            balance(c.txn_get(&t, &key).unwrap()),
            (WORKERS * EACH) as i64
        );
        eprintln!("holds: {holds} granted, {missed} missed, {conflicts} conflicts");
        // One hold per attempt. A transaction that held its row started after
        // the previous holder committed, so nothing refused its prewrite: there
        // is a conflict only if some attempt went ahead without the hold (its
        // wait ran out) or lost it with its leader. One such attempt can
        // refuse more than one holder, so the count of misses does not bound
        // the count of conflicts.
        assert_eq!(holds + missed, WORKERS * EACH + conflicts);
        if missed == 0 && conflicts != 0 {
            return Err(format!(
                "every attempt held its row, yet {conflicts} conflicted"
            ));
        }
        Ok(())
    });
}

#[test]
fn rows_in_two_shards_are_held_and_given_back_shard_by_shard() {
    let (_cl, admin) = two_shards();
    // The split is at "m": one row in each shard.
    let (left, right) = (b"a/two".to_vec(), b"z/two".to_vec());
    let mut a = client(&admin.map);
    let held = a.hold_rows(&[right.clone(), left.clone()]);
    assert_eq!(held.len(), 2);
    assert_eq!(a.stats.holds, 2, "one request to each shard");

    // Each shard's leader holds its row: nobody else gets either.
    let mut b = client(&admin.map);
    b.hold_wait_ms = 100;
    for k in [&left, &right] {
        assert!(b.hold_rows(std::slice::from_ref(k)).is_empty(), "{k:?}");
    }

    // Giving the hold back frees the rows of both shards, long before the
    // 3 s they would otherwise last.
    let t0 = Instant::now();
    a.release_rows(held);
    for k in [&left, &right] {
        let h = b.hold_rows(std::slice::from_ref(k));
        assert_eq!(h.len(), 1, "{k:?} was not given back");
        b.release_rows(h);
    }
    assert!(t0.elapsed() < Duration::from_secs(2), "{:?}", t0.elapsed());

    // A shard that says no ends the request: the next shard is not asked,
    // so its row stays free for others.
    let first = a.hold_rows(std::slice::from_ref(&left));
    assert_eq!(first.len(), 1);
    let (holds, missed) = (b.stats.holds, b.stats.holds_missed);
    let none = b.hold_rows(&[left.clone(), right.clone()]);
    assert!(none.is_empty());
    assert_eq!((b.stats.holds, b.stats.holds_missed), (holds, missed + 1));
    let mut c = client(&admin.map);
    c.hold_wait_ms = 100;
    let free = c.hold_rows(std::slice::from_ref(&right));
    assert_eq!(free.len(), 1, "a refused request took the next shard's row");
    c.release_rows(free);
    b.release_rows(none);
    a.release_rows(first);
}

/// Return an error from an attempt run by [`under_one_leader`].
macro_rules! check {
    ($cond:expr, $($msg:tt)+) => {
        if !$cond {
            return Err(format!($($msg)+));
        }
    };
}

/// Holds live in the shard leader's memory and are dropped when it stops
/// leading (`rowhold.rs`), so what a hold keeps out can be checked only
/// while one leader serves it. Runs `attempt` until it passes. A failed
/// check is retried only if shard 0's leader or term changed during the
/// attempt, and fails the test otherwise. A CI run lost shard 0's leader
/// 400 ms into this test (run 48148327131: n1 at term 2, then n3 at term 3).
fn under_one_leader(cl: &Cluster, admin: &Admin, mut attempt: impl FnMut() -> Result<(), String>) {
    let leader = || {
        let (id, s) = admin.leader(0).unwrap();
        (id, s.term)
    };
    for n in 1..=5 {
        let before = leader();
        let Err(e) = attempt() else { return };
        let after = leader();
        assert_ne!(
            before, after,
            "{e}; shard 0 kept leader {} at term {}",
            before.0, before.1
        );
        eprintln!("attempt {n}: {e}; shard 0's leader moved from {before:?} to {after:?}, dropping its holds: again");
        // A failed attempt can leave holds the new leader granted (it
        // returns before its releases), and waiters that may still be
        // granted one. Wait until no replica has either, so the next
        // attempt starts with the row free. (A sleep of the hold's time,
        // ROW_HOLD_TTL_MS + 200 ms, assumed they had run out by then; holds
        // run out in server ticks, which a loaded server drops.)
        wait_for_holds_to_run_out(cl);
    }
    panic!("shard 0's leader moved during each of 5 attempts");
}

/// Ticks a replica may run while it still has a hold or a waiter before
/// the wait fails: a waiter waits at most the request timeout, then the
/// hold it may be granted lasts at most `MAX_HOLD_MS`, as may one granted
/// just before; plus half a hold of margin. In the replica's 5 ms ticks
/// (tests/common/mod.rs).
const HOLD_BOUND_TICKS: u64 = 2 * MAX_HOLD_MS / 5 + 400 + MAX_HOLD_MS / 10;

/// Wait until no replica of shard 0 or 1 has a row hold or a hold waiter.
/// Holds and waits run out in the replica's own ticks, and a slow runner
/// runs ticks slower than their interval: on hosted macOS a 6 s hold of
/// 5 ms ticks took about 30 s (main push CI 51352331641). So the bound is
/// in ticks: the wait fails only when a replica that still has one has
/// run `HOLD_BOUND_TICKS` since the wait began. A wall-clock backstop
/// many times longer catches replicas that stopped ticking altogether.
fn wait_for_holds_to_run_out(cl: &Cluster) {
    let statuses: Vec<_> = (1..=3u64)
        .flat_map(|id| (0..=1u64).map(move |shard| (id, shard)))
        .filter_map(|(id, shard)| Some(((id, shard), cl.running[&id].status(shard)?)))
        .collect();
    let start: Vec<u64> = statuses
        .iter()
        .map(|(_, s)| s.ticks.load(Ordering::SeqCst))
        .collect();
    let backstop = Instant::now() + Duration::from_secs(300);
    loop {
        let mut live = 0;
        for ((at, s), t0) in statuses.iter().zip(&start) {
            let n = s.row_holds.load(Ordering::SeqCst) + s.row_hold_waiters.load(Ordering::SeqCst);
            if n == 0 {
                continue;
            }
            live += n;
            let ran = s.ticks.load(Ordering::SeqCst) - t0;
            assert!(
                ran <= HOLD_BOUND_TICKS,
                "holds or waiters never ran out: replica {at:?} still has {n} after {ran} ticks"
            );
        }
        if live == 0 {
            return;
        }
        assert!(
            Instant::now() < backstop,
            "holds or waiters never ran out in 300 s: a replica stopped ticking"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// `under_one_leader`'s retry after a leader move: the failed attempt left
/// a hold on the new leader, longer than any fixed wait would cover. The
/// retry starts only once no replica has a hold or a waiter left
/// (`Status::row_holds`, `row_hold_waiters`), so the row is free for it.
#[test]
fn a_retry_after_a_leader_move_finds_the_row_free() {
    let (cl, admin) = two_shards();
    let key = b"a/row".to_vec();
    let mut first = true;
    under_one_leader(&cl, &admin, || {
        if std::mem::take(&mut first) {
            // Move shard 0's leader, take a hold from the new one that
            // outlasts the old wait (ROW_HOLD_TTL_MS + 200 ms), and fail:
            // the retry must start with the row free.
            let (id, _) = admin.leader(0).unwrap();
            let to = (1..=3).find(|n| *n != id).unwrap();
            let deadline = Instant::now() + Duration::from_secs(20);
            while admin.leader(0).unwrap().0 != to {
                let _ = group(&admin.map, 0).call(RequestKind::TransferLeader { to });
                assert!(Instant::now() < deadline, "no transfer");
                std::thread::sleep(Duration::from_millis(50));
            }
            let mut a = client(&admin.map);
            a.hold_ttl_ms = 4_000;
            let h = a.hold_rows(std::slice::from_ref(&key));
            assert_eq!(h.len(), 1);
            return Err("injected: a hold left behind by a leader move".to_string());
        }
        let mut b = client(&admin.map);
        b.hold_wait_ms = 0;
        let h = b.hold_rows(std::slice::from_ref(&key));
        check!(h.len() == 1, "the row was still held");
        Ok(())
    });
}

/// `under_one_leader` retries a failed attempt only when shard 0's leader
/// or term moved during it. Under one leader the failure is the test's.
#[test]
#[should_panic(expected = "kept leader")]
fn a_check_that_fails_under_one_leader_fails_the_test() {
    let (cl, admin) = two_shards();
    under_one_leader(&cl, &admin, || Err("this attempt always fails".to_string()));
}

#[test]
fn a_hold_ends_when_its_owner_gives_it_back_or_its_time_runs_out() {
    let (cl, admin) = two_shards();
    let key = b"a/row".to_vec();
    under_one_leader(&cl, &admin, || {
        let mut a = client(&admin.map);
        let held = a.hold_rows(std::slice::from_ref(&key));
        check!(held.len() == 1, "A did not get a free row");

        // B waits for the row and gets it only once A has given it back.
        let released = Arc::new(AtomicBool::new(false));
        let waiter = {
            let (map, key, released) = (admin.map.clone(), key.clone(), released.clone());
            std::thread::spawn(move || {
                let mut b = client(&map);
                b.hold_wait_ms = 1_500;
                let h = b.hold_rows(&[key]);
                let after_release = released.load(Ordering::SeqCst);
                (h.len(), after_release, b.stats, b, h)
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        released.store(true, Ordering::SeqCst);
        a.release_rows(held);
        let (got, after_release, stats, mut b, b_hold) = waiter.join().unwrap();
        check!(got == 1, "B never got the row A released");
        check!(after_release, "B held the row while A still did");
        check!(
            (stats.holds, stats.holds_missed) == (1, 0),
            "B's holds and misses: {:?}",
            (stats.holds, stats.holds_missed)
        );

        // A hold is advice: a transaction that never asked is not held up by
        // B's hold, and commits.
        let mut c = client(&admin.map);
        if let Err(e) = bump(&mut c, &key, false) {
            panic!("a transaction that did not ask for the row: {e}");
        }

        // A request that cannot have the row in its wait goes ahead without
        // it (the wait is counted in the server's 10 ms ticks).
        c.hold_wait_ms = 100;
        let t0 = Instant::now();
        let none = c.hold_rows(std::slice::from_ref(&key));
        let (got, waited) = (none.len(), t0.elapsed());
        c.release_rows(none);
        b.release_rows(b_hold);
        check!(got == 0, "C got the row B holds");
        check!(
            (c.stats.holds, c.stats.holds_missed) == (0, 1),
            "C's holds and misses: {:?}",
            (c.stats.holds, c.stats.holds_missed)
        );
        check!(waited >= Duration::from_millis(70), "C waited {waited:?}");

        // An owner that never gives the row back loses it when its time is up.
        a.hold_ttl_ms = 300;
        let t0 = Instant::now();
        let kept = a.hold_rows(std::slice::from_ref(&key));
        check!(kept.len() == 1, "A did not get the free row back");
        c.hold_wait_ms = 1_500;
        let late = c.hold_rows(std::slice::from_ref(&key));
        let (got, waited) = (late.len(), t0.elapsed());
        check!(got == 1, "the row never came free");
        check!(
            waited >= Duration::from_millis(250),
            "C had the row after {waited:?}"
        );
        // A's late release must not take the row from its new owner.
        a.release_rows(kept);
        b.hold_wait_ms = 0;
        let taken = b.hold_rows(std::slice::from_ref(&key));
        let stolen = taken.len();
        b.release_rows(taken);
        c.release_rows(late);
        check!(stolen == 0, "A's late release freed the row C holds");
        Ok(())
    });
}

/// Move shard 0's leadership to `to` and wait until it leads.
fn lead_with(admin: &Admin, to: u64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while admin.leader(0).unwrap().0 != to {
        let _ = group(&admin.map, 0).call(RequestKind::TransferLeader { to });
        assert!(Instant::now() < deadline, "leadership did not move to {to}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// One request to one replica, with no redirect followed.
fn ask_replica(addr: &str, kind: RequestKind) -> ResponseBody {
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let req = Request {
        id: 1,
        kind,
        session: None,
    };
    write_frame(&mut s, TAG_REQUEST, &req.encode()).unwrap();
    let (tag, payload) = read_frame(&mut s).unwrap();
    assert_eq!(tag, TAG_RESPONSE);
    Response::decode(&payload).unwrap().body
}

#[test]
fn holds_stay_behind_when_leadership_moves() {
    let (_cl, admin) = two_shards();
    let key = b"a/row".to_vec();
    let one = std::slice::from_ref(&key);
    let (first, _) = admin.leader(0).unwrap();
    let second = (1..=3).find(|n| *n != first).unwrap();

    let mut a = client(&admin.map);
    a.hold_ttl_ms = 10_000;
    let held = a.hold_rows(one);
    assert_eq!(held.len(), 1);
    let mut b = client(&admin.map);
    b.hold_wait_ms = 0;
    assert!(b.hold_rows(one).is_empty());

    // The new leader knows of no hold: B gets the row at once, ten seconds
    // before A's hold would have run out. Holds are advice, so this costs
    // at most a retried transaction.
    lead_with(&admin, second);
    let b_held = b.hold_rows(one);
    assert_eq!(b_held.len(), 1);

    // Only the leader keeps holds. The first leader is a follower now and
    // says so, instead of answering from a table of its own.
    let hold = RequestKind::Txn(TxnOp::Hold {
        owner: 99,
        keys: vec![key.clone()],
        ttl_ms: 1_000,
        wait_ms: 0,
    });
    let reply = ask_replica(&admin.map.shard_addr(first, 0).unwrap(), hold);
    if admin.leader(0).unwrap().0 == second {
        assert!(matches!(reply, ResponseBody::NotLeader(_)), "{reply:?}");
    }

    // And it forgot A's hold when it stepped down: leading again, it
    // grants the row although A never gave it back.
    lead_with(&admin, first);
    let mut c = client(&admin.map);
    c.hold_wait_ms = 0;
    let c_held = c.hold_rows(one);
    assert_eq!(
        c_held.len(),
        1,
        "the first leader kept a hold across its step-down"
    );
    c.release_rows(c_held);
    b.release_rows(b_held);
    a.release_rows(held);
}

/// A batch whose shard cannot answer is an error, never rows read as
/// missing. Once the shard answers again, the same batch at the same
/// snapshot reads its values.
#[test]
fn a_batch_that_cannot_be_answered_is_an_error_not_missing_rows() {
    let (mut cl, admin) = two_shards();
    let mut c = client(&admin.map);
    // Three rows of one shard, so they travel as one batch.
    let keys = vec![acct(0), acct(2), acct(4)];
    let mut t = c.begin().unwrap();
    for k in &keys {
        t.put(k, b"v");
    }
    c.commit(t).unwrap();
    let r = c.begin().unwrap();

    // One node of three: no read index round can finish.
    cl.stop(2);
    cl.stop(3);
    let mut short = ShardedClient::new(admin.map.clone());
    short.timeout = Duration::from_secs(2);
    let got = short.txn_get_many(&r, &keys);
    assert!(got.is_err(), "a batch nobody answered read as {got:?}");

    cl.restart(2);
    cl.restart(3);
    assert_eq!(
        c.txn_get_many(&r, &keys).unwrap(),
        vec![Some(b"v".to_vec()); 3]
    );
}

/// A commit whose written keys a split parted after the client grouped
/// them by shard. The shard that owns the first key answers `WrongShard`
/// for the other, however often the batch is sent, so the client gives the
/// batch up at once and sends one request per key. It used to send the
/// same batch until its timeout ran out, once for the prewrite and once
/// for the primary's commit, before doing that.
#[test]
fn a_commit_whose_keys_a_split_parted_does_not_wait_out_the_timeout() {
    let (cl, mut admin) = two_shards();
    let mut c = client(&admin.map);
    c.timeout = Duration::from_secs(20);
    // Two rows of shard 1, on either side of the split made below.
    let (p, q) = (acct(1), acct(7));
    let mut t = c.begin().unwrap();
    t.put(&p, b"100");
    t.put(&q, b"100");
    c.commit(t).unwrap();

    let mut t = c.begin().unwrap();
    let vp = balance(c.txn_get(&t, &p).unwrap());
    let vq = balance(c.txn_get(&t, &q).unwrap());
    assert_eq!(admin.split(b"z/acct5").unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    t.put(&p, (vp - 5).to_string().as_bytes());
    t.put(&q, (vq + 5).to_string().as_bytes());
    let t0 = Instant::now();
    c.commit(t).expect("commit whose keys a split parted");
    let took = t0.elapsed();
    assert!(
        took < Duration::from_secs(10),
        "the commit took {took:?} with a 20 s timeout"
    );
    assert_eq!(c.map().shards.len(), 3);

    let mut fresh = client(&admin.map);
    let t = fresh.begin().unwrap();
    assert_eq!(balance(fresh.txn_get(&t, &p).unwrap()), 95);
    assert_eq!(balance(fresh.txn_get(&t, &q).unwrap()), 105);
}

/// Dec 17: a merge copies the right shard's rows through `Ingest`, whose
/// admission refused any key holding the transaction separator, so a merge
/// whose right shard held transactional rows failed ("ingest key outside
/// the merged range") and left that shard frozen. The merge must complete
/// and the merged shard must answer every transactional read as the two
/// shards did: committed values, an older snapshot, and a transaction whose
/// client died between committing its primary and its secondary.
#[test]
fn a_merge_keeps_the_right_shards_transactional_rows() {
    let (_cl, mut admin) = two_shards();
    let mut c = client(&admin.map);
    // Committed transactions on both sides of "m", the second overwriting
    // the first, so each key has two versions.
    let mut t = c.begin().unwrap();
    for i in 0..ACCOUNTS {
        t.put(&acct(i), b"1");
    }
    // A key ending in a zero byte: its rows hold three zero bytes in a row.
    t.put(b"z/end\x00", b"zero");
    c.commit(t).unwrap();
    let old = c.timestamp().unwrap();
    let mut t = c.begin().unwrap();
    for i in 0..ACCOUNTS {
        t.put(&acct(i), format!("{}", 10 + i).as_bytes());
    }
    c.commit(t).unwrap();
    // A client that died after committing its primary (left shard), before
    // its secondary (right shard): the secondary's lock and data rows stay
    // on the right shard until a reader rolls it forward.
    let (p, s) = (b"a/primary".to_vec(), b"z/secondary".to_vec());
    let mut g0 = group(&admin.map, 0);
    let mut g1 = group(&admin.map, 1);
    let t2 = c.timestamp().unwrap();
    let pre = |k: &[u8], v: &str| TxnOp::Prewrite {
        start_ts: t2,
        primary: p.clone(),
        ttl: txn::ms(60_000),
        muts: vec![(k.to_vec(), Some(v.as_bytes().to_vec()))],
    };
    assert_eq!(
        raw(&mut g0, pre(&p, "p2")),
        TxnReply::Outcome(txn::Outcome::Ok)
    );
    assert_eq!(
        raw(&mut g1, pre(&s, "s2")),
        TxnReply::Outcome(txn::Outcome::Ok)
    );
    let c2 = c.timestamp().unwrap();
    let commit_p = TxnOp::Commit {
        keys: vec![p.clone()],
        start_ts: t2,
        commit_ts: c2,
    };
    assert_eq!(raw(&mut g0, commit_p), TxnReply::Outcome(txn::Outcome::Ok));

    admin.merge(0).unwrap();
    assert_eq!(admin.map.shards.len(), 1);

    let mut c = client(&admin.map);
    let r = c.begin().unwrap();
    for i in 0..ACCOUNTS {
        assert_eq!(
            c.txn_get(&r, &acct(i)).unwrap(),
            Some(format!("{}", 10 + i).into_bytes()),
            "{}",
            String::from_utf8_lossy(&acct(i))
        );
    }
    assert_eq!(
        c.txn_get(&r, b"z/end\x00").unwrap().as_deref(),
        Some(&b"zero"[..])
    );
    // The older snapshot still sees the first versions.
    let mut g = group(&admin.map, 0);
    for i in 0..ACCOUNTS {
        let get = TxnOp::Get {
            key: acct(i),
            ts: old,
        };
        assert_eq!(
            raw(&mut g, get),
            TxnReply::Read(Read::Value(Some(b"1".to_vec()))),
            "{}",
            String::from_utf8_lossy(&acct(i))
        );
    }
    // The dead client's secondary, copied with its lock, is rolled forward
    // at the primary's commit timestamp.
    assert_eq!(c.txn_get(&r, &s).unwrap().as_deref(), Some(&b"s2"[..]));
    let check = TxnOp::Check {
        key: s.clone(),
        start_ts: t2,
    };
    assert_eq!(
        raw(&mut g, check),
        TxnReply::Status(txn::KeyStatus::Committed { commit_ts: c2 })
    );
    // New transactions run on the merged shard, and plain keys still may
    // not alias transactional rows.
    let mut t = c.begin().unwrap();
    t.put(&acct(1), b"after");
    c.commit(t).unwrap();
    let r = c.begin().unwrap();
    assert_eq!(
        c.txn_get(&r, &acct(1)).unwrap().as_deref(),
        Some(&b"after"[..])
    );
    assert!(c.put(b"z/x\x00\x00l", b"v").is_err());
}

/// A merge while transfers run across the two shards: the merge completes,
/// every snapshot before, during and after it sees the same total (a lock
/// or a half-committed transfer copied from the right shard is finished or
/// rolled back on the merged one, never lost), and transfers commit on the
/// merged shard afterwards. The workers keep the two-shard map and find the
/// merge through the right shard's Frozen reply.
#[test]
fn a_merge_while_transfers_run_keeps_the_total() {
    let (_cl, mut admin) = two_shards();
    let mut c = client(&admin.map);
    let mut t = c.begin().unwrap();
    for i in 0..ACCOUNTS {
        t.put(&acct(i), START.to_string().as_bytes());
    }
    c.commit(t).unwrap();
    let want = START * ACCOUNTS as i64;

    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let mut workers = Vec::new();
    for w in 0..4u64 {
        let map = admin.map.clone();
        let (stop, committed, errors) = (stop.clone(), committed.clone(), errors.clone());
        workers.push(std::thread::spawn(move || {
            let mut c = client(&map);
            let mut n = w;
            while !stop.load(Ordering::Relaxed) {
                n = n
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let from = (n >> 33) as usize % ACCOUNTS;
                let to = (from + 1 + (n >> 40) as usize % (ACCOUNTS - 1)) % ACCOUNTS;
                let r = (|| -> Result<_, TxnError> {
                    let mut t = c.begin()?;
                    let a = balance(c.txn_get(&t, &acct(from))?);
                    let b = balance(c.txn_get(&t, &acct(to))?);
                    t.put(&acct(from), (a - 7).to_string().as_bytes());
                    t.put(&acct(to), (b + 7).to_string().as_bytes());
                    c.commit(t)
                })();
                match r {
                    Ok(_) => {
                        committed.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(TxnError::Conflict(_)) => {}
                    Err(e) => errors.lock().unwrap().push(e.to_string()),
                }
            }
        }));
    }
    let wait_for = |n: u64| {
        let deadline = Instant::now() + Duration::from_secs(120);
        while committed.load(Ordering::Relaxed) < n && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        committed.load(Ordering::Relaxed)
    };
    let before = wait_for(20);
    assert!(before >= 20, "only {before} transfers before the merge");
    assert_eq!(total(&mut c), want);

    admin.merge(0).unwrap();
    assert_eq!(admin.map.shards.len(), 1);
    let mut m = client(&admin.map);
    assert_eq!(total(&mut m), want);

    let at_merge = committed.load(Ordering::Relaxed);
    let after = wait_for(at_merge + 20);
    stop.store(true, Ordering::Relaxed);
    for w in workers {
        w.join().unwrap();
    }
    assert!(
        after >= at_merge + 20,
        "only {} transfers after the merge",
        after - at_merge
    );
    assert_eq!(total(&mut m), want);
    let errors = errors.lock().unwrap();
    assert!(
        errors.is_empty(),
        "{} transfers failed: {:?}",
        errors.len(),
        &errors[..errors.len().min(5)]
    );
    eprintln!("transfers: {before} before the merge, {after} in all");
}

/// Ingest admission during a merge, probed directly with the merge held
/// open after MergeBegin: a transaction's rows of the right range are
/// taken, its rows of the left range and malformed separator keys are
/// refused, as plain keys of the left range are; the held merge then
/// completes.
#[test]
fn ingest_takes_a_transactions_rows_of_the_merged_range_only() {
    let (_cl, mut admin) = two_shards();
    let mut c = client(&admin.map);
    let mut t = c.begin().unwrap();
    t.put(b"a", b"left");
    t.put(b"z", b"right");
    c.commit(t).unwrap();
    let mut right = group(&admin.map, 1);
    assert_eq!(
        right.call(RequestKind::Freeze { into: 0 }).unwrap(),
        ResponseBody::Ok
    );
    let mut left = group(&admin.map, 0);
    let begin = RequestKind::MergeBegin {
        right: 1,
        end: vec![],
    };
    assert_eq!(left.call(begin).unwrap(), ResponseBody::Ok);

    let ingest = |c: &mut Client, k: Vec<u8>| {
        c.call(RequestKind::Ingest {
            kvs: vec![(k, b"v".to_vec())],
        })
    };
    for (k, why) in [
        (txn::data_key(b"a/x", 5), "a data row of the left range"),
        (txn::lock_key(b"a"), "a lock of the left range"),
        (b"a/y".to_vec(), "a plain key of the left range"),
        (b"z\x00\x00q".to_vec(), "an unknown row family"),
        (b"z\x00\x00l\x00".to_vec(), "a lock row with a suffix"),
        (b"z\x00\x00d\x00\x00\x00".to_vec(), "a short timestamp"),
        (b"\x00\x00rkv/tso".to_vec(), "the oracle's row"),
    ] {
        assert!(
            matches!(
                ingest(&mut left, k),
                Err(lsm::replicated::ClientError::Rejected(_))
            ),
            "{why} was taken"
        );
    }
    // A data row with no write record is invisible to readers.
    assert_eq!(
        ingest(&mut left, txn::data_key(b"z/new", 5)).unwrap(),
        ResponseBody::Ok
    );

    admin.merge(0).unwrap();
    assert_eq!(admin.map.shards.len(), 1);
    let mut c = client(&admin.map);
    let r = c.begin().unwrap();
    assert_eq!(c.txn_get(&r, b"a").unwrap().as_deref(), Some(&b"left"[..]));
    assert_eq!(c.txn_get(&r, b"z").unwrap().as_deref(), Some(&b"right"[..]));
    assert_eq!(c.txn_get(&r, b"z/new").unwrap(), None);
}

/// At a boundary ending in one zero byte ("b\0"), key "b"'s transactional
/// rows ("b\0\0...") sort after the boundary, so the right shard's export
/// holds them. Ingest range-checks the raw key, as Export and the shard's
/// bounds do: the merge takes those rows and completes, and "b" reads back.
/// (A check by the rows' user key refused them and the merge failed.)
#[test]
fn a_merge_at_a_boundary_ending_in_a_zero_byte() {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes));
    let mut c = client(&admin.map);
    let mut t = c.begin().unwrap();
    t.put(b"b", b"zero");
    t.put(b"c", b"right");
    c.commit(t).unwrap();
    assert_eq!(admin.split(b"b\x00").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    admin.merge(0).unwrap();
    assert_eq!(admin.map.shards.len(), 1);
    let mut c = client(&admin.map);
    let r = c.begin().unwrap();
    assert_eq!(c.txn_get(&r, b"b").unwrap().as_deref(), Some(&b"zero"[..]));
    assert_eq!(c.txn_get(&r, b"c").unwrap().as_deref(), Some(&b"right"[..]));
}
