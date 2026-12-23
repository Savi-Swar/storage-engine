//! Secondary indexes on the sharded store (`docs/secondary-indexes.md`):
//! three real nodes, split so rows (`r/...`) and index entries (`x/...`)
//! live on different shards, and every row change is one cross-shard
//! transaction.

use lsm::replicated::index::{IndexDef, IndexError, IndexedTable, SCAN_PAGE};
use lsm::replicated::txn::{self, KeyStatus, Mutation, Outcome, Read, TxnOp, TxnReply};
use lsm::replicated::{Admin, Client, RequestKind, ResponseBody, ShardMap, ShardedClient};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

mod common;
use common::{free_bases, Cluster};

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

/// Three nodes, two shards split at "s": rows `r/...` on shard 0, entries
/// `x/...` on shard 1.
fn two_shards() -> (Cluster, Admin) {
    let nodes = free_bases(3, 6);
    let mut cl = Cluster::new(10_000);
    for id in 1..=3 {
        cl.start_node(id, nodes.clone(), false);
    }
    let mut admin = Admin::new(ShardMap::single(nodes));
    assert_eq!(admin.split(b"s").unwrap(), 1);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1]);
    }
    (cl, admin)
}

/// A row is `field=value;field=value`.
fn field(row: &[u8], name: &str) -> Option<Vec<u8>> {
    let s = std::str::from_utf8(row).ok()?;
    s.split(';')
        .find_map(|f| f.strip_prefix(name)?.strip_prefix('='))
        .map(|v| v.as_bytes().to_vec())
}

fn city(row: &[u8]) -> Option<Vec<u8>> {
    field(row, "city")
}

fn email(row: &[u8]) -> Option<Vec<u8>> {
    field(row, "email")
}

fn people() -> IndexedTable {
    IndexedTable::new(
        "people",
        vec![
            IndexDef::new("city", city),
            IndexDef::unique("email", email),
        ],
    )
    .unwrap()
}

fn pks(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<String> {
    rows.iter()
        .map(|(pk, _)| String::from_utf8_lossy(pk).into_owned())
        .collect()
}

fn put(c: &mut ShardedClient, tb: &IndexedTable, pk: &str, row: &str) -> u64 {
    IndexedTable::run(c, |c, t| tb.put(c, t, pk.as_bytes(), row.as_bytes()))
        .unwrap()
        .1
}

fn audit(c: &mut ShardedClient, tb: &IndexedTable) -> usize {
    let t = c.begin().unwrap();
    tb.audit(c, &t).unwrap()
}

#[test]
fn an_entry_lives_on_another_shard_than_its_row() {
    let (_cl, admin) = two_shards();
    let tb = people();
    let mut c = client(&admin.map);
    put(&mut c, &tb, "ann", "city=paris;email=ann@x");
    put(&mut c, &tb, "bob", "city=paris;email=bob@x");
    put(&mut c, &tb, "cat", "city=rome;email=cat@x");

    let city_ix = &tb.indexes()[0];
    let row = tb.row_key(b"ann");
    let entry = tb.entry_key(city_ix, b"paris", b"ann");
    assert_eq!(admin.map.locate(&row).unwrap().id, 0);
    assert_eq!(admin.map.locate(&entry).unwrap().id, 1);
    // Each shard's own replicas serve it: the row from shard 0, the entry
    // (whose value is the pk) from shard 1.
    let now = c.timestamp().unwrap();
    let mut g0 = group(&admin.map, 0);
    let mut g1 = group(&admin.map, 1);
    let get = |key: &[u8]| TxnOp::Get {
        key: key.to_vec(),
        ts: now,
    };
    assert_eq!(
        raw(&mut g0, get(&row)),
        TxnReply::Read(Read::Value(Some(b"city=paris;email=ann@x".to_vec())))
    );
    assert_eq!(
        raw(&mut g1, get(&entry)),
        TxnReply::Read(Read::Value(Some(b"ann".to_vec())))
    );

    let t = c.begin().unwrap();
    assert_eq!(
        pks(&tb.lookup(&mut c, &t, "city", b"paris").unwrap()),
        ["ann", "bob"]
    );
    assert_eq!(
        pks(&tb.lookup(&mut c, &t, "city", b"rome").unwrap()),
        ["cat"]
    );
    assert!(tb.lookup(&mut c, &t, "city", b"oslo").unwrap().is_empty());
    let hit = tb.lookup(&mut c, &t, "email", b"bob@x").unwrap();
    assert_eq!(
        hit,
        vec![(b"bob".to_vec(), b"city=paris;email=bob@x".to_vec())]
    );
    assert_eq!(
        pks(&tb.range(&mut c, &t, "city", b"p", Some(b"q")).unwrap()),
        ["ann", "bob"]
    );
    assert_eq!(
        pks(&tb.range(&mut c, &t, "city", b"", None).unwrap()),
        ["ann", "bob", "cat"]
    );
    // A transaction's own uncommitted writes are visible to its lookups.
    let mut t = c.begin().unwrap();
    tb.put(&mut c, &mut t, b"dan", b"city=rome").unwrap();
    tb.delete(&mut c, &mut t, b"cat").unwrap();
    assert_eq!(
        pks(&tb.lookup(&mut c, &t, "city", b"rome").unwrap()),
        ["dan"]
    );
    drop(t);
    assert_eq!(audit(&mut c, &tb), 6);

    // Deletes take the entries with them.
    IndexedTable::run(&mut c, |c, t| tb.delete(c, t, b"ann")).unwrap();
    let t = c.begin().unwrap();
    assert_eq!(
        pks(&tb.lookup(&mut c, &t, "city", b"paris").unwrap()),
        ["bob"]
    );
    assert!(tb.lookup(&mut c, &t, "email", b"ann@x").unwrap().is_empty());
    assert_eq!(audit(&mut c, &tb), 4);
}

/// One writer moves rows between "a" and "b" while readers look up both
/// values in one snapshot: each row is found under exactly one of them,
/// and its own value agrees.
#[test]
fn a_reader_never_sees_a_moved_entry_twice_or_not_at_all() {
    let (_cl, admin) = two_shards();
    let tb = people();
    let mut c = client(&admin.map);
    const ROWS: [&str; 2] = ["p1", "p2"];
    for pk in ROWS {
        put(&mut c, &tb, pk, "city=a;n=0");
    }
    let stop = Arc::new(AtomicBool::new(false));
    let moves = Arc::new(AtomicU64::new(0));
    let writer = {
        let (map, tb, stop, moves) = (admin.map.clone(), tb.clone(), stop.clone(), moves.clone());
        std::thread::spawn(move || {
            let mut c = client(&map);
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let pk = ROWS[n as usize % ROWS.len()];
                let to = if (n / 2).is_multiple_of(2) { "b" } else { "a" };
                let row = format!("city={to};n={n}");
                IndexedTable::run(&mut c, |c, t| tb.put(c, t, pk.as_bytes(), row.as_bytes()))
                    .unwrap();
                moves.fetch_add(1, Ordering::Relaxed);
            }
        })
    };
    let mut readers = Vec::new();
    let snapshots = Arc::new(AtomicU64::new(0));
    for _ in 0..2 {
        let (map, tb, stop, snapshots) = (
            admin.map.clone(),
            tb.clone(),
            stop.clone(),
            snapshots.clone(),
        );
        readers.push(std::thread::spawn(move || {
            let mut c = client(&map);
            while !stop.load(Ordering::Relaxed) {
                let t = c.begin().unwrap();
                let a = tb.lookup(&mut c, &t, "city", b"a").unwrap();
                let b = tb.lookup(&mut c, &t, "city", b"b").unwrap();
                let all = tb.range(&mut c, &t, "city", b"a", Some(b"c")).unwrap();
                assert_eq!(all.len(), ROWS.len(), "range at {}: {all:?}", t.start_ts);
                for pk in ROWS {
                    let in_a = a.iter().any(|(p, _)| p == pk.as_bytes());
                    let in_b = b.iter().any(|(p, _)| p == pk.as_bytes());
                    assert!(
                        in_a != in_b,
                        "{pk} at {}: under a {in_a}, under b {in_b}",
                        t.start_ts
                    );
                    let row = tb.get(&mut c, &t, pk.as_bytes()).unwrap().unwrap();
                    let want: &[u8] = if in_a { b"a" } else { b"b" };
                    assert_eq!(city(&row).as_deref(), Some(want), "{pk} at {}", t.start_ts);
                }
                snapshots.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    // Run until enough moves and snapshots overlapped (or a deadline on a
    // loaded machine): the invariant is the test, the counts only show
    // that the two ran together.
    let deadline = Instant::now() + Duration::from_secs(120);
    // A thread that panicked ends the wait: its failure is the result.
    let all_running = |w: &std::thread::JoinHandle<()>, rs: &[std::thread::JoinHandle<()>]| {
        !w.is_finished() && rs.iter().all(|r| !r.is_finished())
    };
    while (moves.load(Ordering::Relaxed) < 40 || snapshots.load(Ordering::Relaxed) < 40)
        && Instant::now() < deadline
        && all_running(&writer, &readers)
    {
        std::thread::sleep(Duration::from_millis(20));
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    for r in readers {
        r.join().unwrap();
    }
    let (m, s) = (
        moves.load(Ordering::Relaxed),
        snapshots.load(Ordering::Relaxed),
    );
    eprintln!("moves: {m}, snapshots: {s}");
    assert!(m >= 1 && s >= 1, "moves {m}, snapshots {s}");
    assert_eq!(audit(&mut c, &tb), ROWS.len());
}

/// Several clients rewrite one row, each change moving its index entry:
/// no update is lost, the last commit wins, and the index holds exactly
/// the final row's entry.
#[test]
fn concurrent_writers_of_one_row_keep_its_entries_right() {
    let (_cl, admin) = two_shards();
    let tb = people();
    let mut c = client(&admin.map);
    put(&mut c, &tb, "hot", "city=c0;n=0");
    const WRITERS: u64 = 4;
    const EACH: u64 = 8;
    let commits = Arc::new(Mutex::new(Vec::new()));
    let mut workers = Vec::new();
    for w in 0..WRITERS {
        let (map, tb, commits) = (admin.map.clone(), tb.clone(), commits.clone());
        workers.push(std::thread::spawn(move || {
            let mut c = client(&map);
            for j in 0..EACH {
                let city = format!("w{w}j{j}");
                let (row, ts) = IndexedTable::run(&mut c, |c, t| {
                    let cur = tb.get(c, t, b"hot")?.unwrap();
                    let n: u64 = String::from_utf8(field(&cur, "n").unwrap())
                        .unwrap()
                        .parse()
                        .unwrap();
                    let row = format!("city={city};n={}", n + 1);
                    tb.put(c, t, b"hot", row.as_bytes())?;
                    Ok(row)
                })
                .unwrap();
                commits.lock().unwrap().push((ts, row));
            }
        }));
    }
    for w in workers {
        w.join().unwrap();
    }
    let commits = commits.lock().unwrap().clone();
    let (_, last) = commits.iter().max().unwrap().clone();
    let t = c.begin().unwrap();
    let row = String::from_utf8(tb.get(&mut c, &t, b"hot").unwrap().unwrap()).unwrap();
    assert_eq!(row, last);
    // Every increment survived: no two overlapping writers both committed.
    assert_eq!(
        row,
        format!("{};n={}", last.split(';').next().unwrap(), WRITERS * EACH)
    );
    let final_city = city(row.as_bytes()).unwrap();
    assert_eq!(
        pks(&tb.lookup(&mut c, &t, "city", &final_city).unwrap()),
        ["hot"]
    );
    assert_eq!(
        tb.range(&mut c, &t, "city", b"", None).unwrap().len(),
        1,
        "exactly one entry for the row"
    );
    assert!(tb.lookup(&mut c, &t, "city", b"c0").unwrap().is_empty());
    assert_eq!(tb.audit(&mut c, &t).unwrap(), 1);
}

/// Clients insert different rows with one unique value at once: exactly
/// one commits, the rest are told who holds it.
#[test]
fn a_unique_value_goes_to_exactly_one_of_concurrent_inserts() {
    let (_cl, admin) = two_shards();
    let tb = people();
    const WRITERS: usize = 4;
    let start = Arc::new(std::sync::Barrier::new(WRITERS));
    let mut workers = Vec::new();
    for w in 0..WRITERS {
        let (map, tb, start) = (admin.map.clone(), tb.clone(), start.clone());
        workers.push(std::thread::spawn(move || {
            let mut c = client(&map);
            let pk = format!("u{w}");
            let row = format!("city=x;email=same@x;w={w}");
            start.wait();
            IndexedTable::run(&mut c, |c, t| tb.put(c, t, pk.as_bytes(), row.as_bytes()))
                .map(|_| pk)
        }));
    }
    let results: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
    let won: Vec<&String> = results.iter().filter_map(|r| r.as_ref().ok()).collect();
    assert_eq!(won.len(), 1, "{results:?}");
    let winner = won[0].clone();
    for r in &results {
        match r {
            Ok(_) => {}
            Err(IndexError::Unique { holder, value, .. }) => {
                assert_eq!(holder, winner.as_bytes());
                assert_eq!(value, b"same@x");
            }
            Err(e) => panic!("{e}"),
        }
    }
    let mut c = client(&admin.map);
    let t = c.begin().unwrap();
    assert_eq!(
        pks(&tb.lookup(&mut c, &t, "email", b"same@x").unwrap()),
        [winner.as_str()]
    );
    assert_eq!(audit(&mut c, &tb), 2);
    // Moving the holder off the value frees it.
    put(&mut c, &tb, &winner, "city=x;email=moved@x");
    put(&mut c, &tb, "late", "city=x;email=same@x");
    let t = c.begin().unwrap();
    assert_eq!(
        pks(&tb.lookup(&mut c, &t, "email", b"same@x").unwrap()),
        ["late"]
    );
    assert_eq!(audit(&mut c, &tb), 4);
}

/// Prewrite `muts` (as the client would, one entry per shard) with
/// `primary` and `ttl`, from a "coordinator" that then stops.
fn prewrite_by_hand(
    map: &ShardMap,
    start_ts: u64,
    primary: &[u8],
    ttl: u64,
    muts: &[Mutation],
) -> Vec<(u64, Vec<Vec<u8>>)> {
    let mut by_shard: std::collections::BTreeMap<u64, Vec<Mutation>> = Default::default();
    for m in muts {
        by_shard
            .entry(map.locate(&m.0).unwrap().id)
            .or_default()
            .push(m.clone());
    }
    assert_eq!(by_shard.len(), 2, "the change spans both shards");
    let mut out = Vec::new();
    for (shard, group_muts) in by_shard {
        let op = TxnOp::Prewrite {
            start_ts,
            primary: primary.to_vec(),
            ttl,
            muts: group_muts.clone(),
        };
        assert_eq!(
            raw(&mut group(map, shard), op),
            TxnReply::Outcome(Outcome::Ok)
        );
        out.push((shard, group_muts.into_iter().map(|m| m.0).collect()));
    }
    out
}

/// The coordinator (the committing client) dies mid-commit; readers finish
/// its transaction with the existing 2PC recovery, and the index stays
/// consistent with the row either way.
#[test]
fn a_coordinator_killed_mid_commit_is_recovered_by_readers() {
    let (_cl, admin) = two_shards();
    let tb = people();
    let mut c = client(&admin.map);
    put(&mut c, &tb, "pat", "city=a;email=pat@a");
    let row_key = tb.row_key(b"pat");

    // 1. Dies after prewriting on both shards, before any commit: once the
    //    lock expires, a reader rolls it back; the old entry stays live.
    let t1 = c.begin().unwrap();
    let muts = tb
        .mutations(&mut c, &t1, b"pat", Some(b"city=b;email=pat@b"))
        .unwrap();
    let primary = muts.iter().map(|m| m.0.clone()).min().unwrap();
    assert_eq!(primary, row_key, "the row key is the primary");
    assert_eq!(muts.len(), 5, "row + old and new entry in two indexes");
    prewrite_by_hand(&admin.map, t1.start_ts, &primary, txn::ms(50), &muts);
    std::thread::sleep(Duration::from_millis(100));
    let r = c.begin().unwrap();
    // The lookup of the new value meets the new entry's lock first.
    assert!(tb.lookup(&mut c, &r, "city", b"b").unwrap().is_empty());
    assert!(tb.lookup(&mut c, &r, "email", b"pat@b").unwrap().is_empty());
    assert_eq!(pks(&tb.lookup(&mut c, &r, "city", b"a").unwrap()), ["pat"]);
    assert_eq!(
        pks(&tb.lookup(&mut c, &r, "email", b"pat@a").unwrap()),
        ["pat"]
    );
    assert_eq!(tb.audit(&mut c, &r).unwrap(), 2);
    let late = TxnOp::Commit {
        keys: vec![primary.clone()],
        start_ts: t1.start_ts,
        commit_ts: c.timestamp().unwrap(),
    };
    assert_eq!(
        raw(&mut group(&admin.map, 0), late),
        TxnReply::Outcome(Outcome::Aborted)
    );

    // 2. Dies after committing the primary (the row), before the entries'
    //    shard: committed; a reader rolls the entries forward.
    let t2 = c.begin().unwrap();
    let muts = tb
        .mutations(&mut c, &t2, b"pat", Some(b"city=c;email=pat@c"))
        .unwrap();
    let groups = prewrite_by_hand(&admin.map, t2.start_ts, &row_key, txn::ms(60_000), &muts);
    let before = c.begin().unwrap();
    let c2 = c.timestamp().unwrap();
    let commit_p = TxnOp::Commit {
        keys: vec![row_key.clone()],
        start_ts: t2.start_ts,
        commit_ts: c2,
    };
    assert_eq!(
        raw(&mut group(&admin.map, 0), commit_p),
        TxnReply::Outcome(Outcome::Ok)
    );
    // A snapshot from before the commit still sees the old value only.
    assert_eq!(
        pks(&tb.lookup(&mut c, &before, "city", b"a").unwrap()),
        ["pat"]
    );
    assert!(tb.lookup(&mut c, &before, "city", b"c").unwrap().is_empty());
    let r = c.begin().unwrap();
    assert_eq!(pks(&tb.lookup(&mut c, &r, "city", b"c").unwrap()), ["pat"]);
    assert_eq!(
        pks(&tb.lookup(&mut c, &r, "email", b"pat@c").unwrap()),
        ["pat"]
    );
    assert!(tb.lookup(&mut c, &r, "city", b"a").unwrap().is_empty());
    assert!(tb.lookup(&mut c, &r, "email", b"pat@a").unwrap().is_empty());
    assert_eq!(tb.audit(&mut c, &r).unwrap(), 2);
    // Every entry key on shard 1 is now committed at the primary's
    // timestamp.
    let (shard, keys) = &groups[1];
    assert_eq!(*shard, 1);
    let mut g1 = group(&admin.map, 1);
    for k in keys {
        let check = TxnOp::Check {
            key: k.clone(),
            start_ts: t2.start_ts,
        };
        assert_eq!(
            raw(&mut g1, check),
            TxnReply::Status(KeyStatus::Committed { commit_ts: c2 }),
            "{k:?}"
        );
    }
}

/// A split inside one value's entries: lookups and ranges cross it, from
/// a client with the new map and from one with the old map.
#[test]
fn lookups_cross_a_split_inside_an_index() {
    let (cl, mut admin) = two_shards();
    let tb = people();
    let mut stale = client(&admin.map);
    for i in 0..6 {
        put(&mut stale, &tb, &format!("m{i}"), "city=mid");
    }
    put(&mut stale, &tb, "k0", "city=low");
    put(&mut stale, &tb, "z0", "city=top");
    let at = tb.entry_key(&tb.indexes()[0], b"mid", b"m3");
    assert_eq!(admin.split(&at).unwrap(), 2);
    for id in 1..=3 {
        cl.wait_shards(id, &[0, 1, 2]);
    }
    assert_eq!(admin.map.locate(&at).unwrap().id, 2);
    let mut fresh = client(&admin.map);
    for c in [&mut fresh, &mut stale] {
        let t = c.begin().unwrap();
        assert_eq!(
            pks(&tb.lookup(c, &t, "city", b"mid").unwrap()),
            ["m0", "m1", "m2", "m3", "m4", "m5"]
        );
        assert_eq!(
            pks(&tb.range(c, &t, "city", b"low", Some(b"n")).unwrap()),
            ["k0", "m0", "m1", "m2", "m3", "m4", "m5"]
        );
        assert_eq!(tb.audit(c, &t).unwrap(), 8);
    }
    // Writes after the split move entries across it.
    put(&mut stale, &tb, "m1", "city=top");
    put(&mut fresh, &tb, "z0", "city=mid");
    let t = fresh.begin().unwrap();
    assert_eq!(
        pks(&tb.lookup(&mut fresh, &t, "city", b"mid").unwrap()),
        ["m0", "m2", "m3", "m4", "m5", "z0"]
    );
    assert_eq!(audit(&mut fresh, &tb), 8);
}

/// One value's entry range holds more raw rows than one scan page (every
/// version of every entry stays, nothing collects them), and the live
/// entries sort last: a lookup that read only the first page would miss
/// them all.
#[test]
fn a_lookup_reads_past_the_first_scan_page() {
    let (_cl, admin) = two_shards();
    let tb = people();
    let mut c = client(&admin.map);
    const ROWS: usize = 700;
    const DELETED: usize = 600;
    // One transaction each: one prewrite per shard, not one per row.
    IndexedTable::run(&mut c, |c, t| {
        for i in 0..ROWS {
            tb.put(c, t, format!("p{i:04}").as_bytes(), b"city=v")?;
        }
        Ok(())
    })
    .unwrap();
    IndexedTable::run(&mut c, |c, t| {
        for i in 0..DELETED {
            tb.delete(c, t, format!("p{i:04}").as_bytes())?;
        }
        Ok(())
    })
    .unwrap();
    // The premise: the value's range holds more than a page of raw rows
    // (a data row and a write record per version of each entry).
    let raw_rows = c
        .scan(
            b"x/people/city/v\x00",
            Some(b"x/people/city/v\x01"),
            u64::MAX,
        )
        .unwrap()
        .len() as u64;
    assert!(raw_rows > 2 * SCAN_PAGE, "{raw_rows} raw rows");
    let want: Vec<String> = (DELETED..ROWS).map(|i| format!("p{i:04}")).collect();
    let t = c.begin().unwrap();
    assert_eq!(pks(&tb.lookup(&mut c, &t, "city", b"v").unwrap()), want);
    assert_eq!(pks(&tb.range(&mut c, &t, "city", b"", None).unwrap()), want);
    assert_eq!(pks(&tb.rows(&mut c, &t).unwrap()), want);
    assert_eq!(tb.audit(&mut c, &t).unwrap(), ROWS - DELETED);
}

/// One transaction changes a row twice (a, then b, then c): the second
/// change reads the first from the transaction's own writes, so after the
/// commit only c's entry is left, with no stale b and a's delete kept.
#[test]
fn a_row_changed_twice_in_one_transaction_keeps_one_entry() {
    let (_cl, admin) = two_shards();
    let tb = people();
    let mut c = client(&admin.map);
    put(&mut c, &tb, "twice", "city=a;email=e1");
    IndexedTable::run(&mut c, |c, t| {
        tb.put(c, t, b"twice", b"city=b;email=e2")?;
        tb.put(c, t, b"twice", b"city=c;email=e3")?;
        // Inside the transaction, its own writes already read that way.
        assert_eq!(pks(&tb.lookup(c, t, "city", b"c")?), ["twice"]);
        assert!(tb.lookup(c, t, "city", b"b")?.is_empty());
        Ok(())
    })
    .unwrap();
    let t = c.begin().unwrap();
    for (ix, gone) in [("city", ["a", "b"]), ("email", ["e1", "e2"])] {
        for v in gone {
            assert!(
                tb.lookup(&mut c, &t, ix, v.as_bytes()).unwrap().is_empty(),
                "{ix} {v}"
            );
        }
    }
    assert_eq!(
        pks(&tb.lookup(&mut c, &t, "city", b"c").unwrap()),
        ["twice"]
    );
    assert_eq!(
        pks(&tb.lookup(&mut c, &t, "email", b"e3").unwrap()),
        ["twice"]
    );
    assert_eq!(
        pks(&tb.range(&mut c, &t, "city", b"", None).unwrap()),
        ["twice"]
    );
    assert_eq!(tb.audit(&mut c, &t).unwrap(), 2);
}

/// Values that are byte prefixes of each other ("a", "ab", "ab\0", "abc"):
/// each lookup returns its own rows and no one else's, and a range ending
/// at a value excludes it.
#[test]
fn a_lookup_of_a_prefix_value_returns_only_its_own_rows() {
    let (_cl, admin) = two_shards();
    let tb = people();
    let mut c = client(&admin.map);
    let rows: [(&str, &[u8]); 6] = [
        ("r1", b"a"),
        ("r2", b"ab"),
        ("r3", b"ab"),
        ("r4", b"ab\x00"),
        ("r5", b"abc"),
        ("r6", b"abd"),
    ];
    IndexedTable::run(&mut c, |c, t| {
        for (pk, v) in rows {
            let row = [&b"city="[..], v].concat();
            tb.put(c, t, pk.as_bytes(), &row)?;
        }
        Ok(())
    })
    .unwrap();
    let t = c.begin().unwrap();
    for v in [&b"a"[..], b"ab", b"ab\x00", b"abc", b"abd"] {
        let want: Vec<&str> = rows
            .iter()
            .filter(|(_, rv)| *rv == v)
            .map(|(pk, _)| *pk)
            .collect();
        assert_eq!(
            pks(&tb.lookup(&mut c, &t, "city", v).unwrap()),
            want,
            "{v:?}"
        );
    }
    assert!(tb.lookup(&mut c, &t, "city", b"").unwrap().is_empty());
    assert!(tb.lookup(&mut c, &t, "city", b"abcd").unwrap().is_empty());
    assert_eq!(
        pks(&tb.range(&mut c, &t, "city", b"ab", Some(b"abc")).unwrap()),
        ["r2", "r3", "r4"]
    );
    assert_eq!(
        pks(&tb
            .range(&mut c, &t, "city", b"ab\x00", Some(b"abd"))
            .unwrap()),
        ["r4", "r5"]
    );
}

/// A table like `people` under another name, so each planted disagreement
/// below sits alone in its own key space.
fn people_named(name: &str) -> IndexedTable {
    IndexedTable::new(
        name,
        vec![
            IndexDef::new("city", city),
            IndexDef::unique("email", email),
        ],
    )
    .unwrap()
}

/// Write `muts` with a plain transaction, bypassing `IndexedTable`.
fn plant(c: &mut ShardedClient, muts: &[(Vec<u8>, Option<&[u8]>)]) {
    let mut t = c.begin().unwrap();
    for (k, v) in muts {
        match v {
            Some(v) => t.put(k, v),
            None => t.delete(k),
        }
    }
    c.commit(t).unwrap();
}

/// The `Inconsistent` message of `r`, or a panic naming what came instead.
fn inconsistent<T: std::fmt::Debug>(r: Result<T, IndexError>) -> String {
    match r {
        Err(IndexError::Inconsistent(m)) => m,
        other => panic!("expected Inconsistent, got {other:?}"),
    }
}

/// Entries that disagree with their rows, planted by hand through plain
/// transactions: every check that compares an entry with its row reports
/// it, from lookups on both index kinds and from the audit.
#[test]
fn entries_that_disagree_with_their_rows_are_reported() {
    let (_cl, admin) = two_shards();
    let mut c = client(&admin.map);

    // 1. A plain entry for "b" naming a row whose value is "a".
    let tb = people_named("t1");
    put(&mut c, &tb, "r1", "city=a;email=e1");
    let ix = tb.indexes()[0].clone();
    plant(&mut c, &[(tb.entry_key(&ix, b"b", b"r1"), Some(b"r1"))]);
    let t = c.begin().unwrap();
    let m = inconsistent(tb.lookup(&mut c, &t, "city", b"b"));
    assert!(m.contains("whose value is Some(\"a\")"), "{m}");
    let m = inconsistent(tb.range(&mut c, &t, "city", b"", None));
    assert!(m.contains("whose value is"), "{m}");
    assert_eq!(pks(&tb.lookup(&mut c, &t, "city", b"a").unwrap()), ["r1"]);
    let m = inconsistent(tb.audit(&mut c, &t));
    assert!(m.contains("stale entry \"b\" -> \"r1\""), "{m}");

    // 2. A plain entry naming a row that does not exist.
    let tb = people_named("t2");
    put(&mut c, &tb, "r1", "city=a");
    let ix = tb.indexes()[0].clone();
    plant(
        &mut c,
        &[(tb.entry_key(&ix, b"a", b"ghost"), Some(b"ghost"))],
    );
    let t = c.begin().unwrap();
    let m = inconsistent(tb.lookup(&mut c, &t, "city", b"a"));
    assert!(m.contains("names missing row \"ghost\""), "{m}");
    let m = inconsistent(tb.audit(&mut c, &t));
    assert!(m.contains("stale entry \"a\" -> \"ghost\""), "{m}");

    // 3. Unique entries that disagree: one names a row whose email
    //    differs, one names a row that does not exist.
    let tb = people_named("t3");
    put(&mut c, &tb, "r1", "city=a;email=e1");
    let ux = tb.indexes()[1].clone();
    plant(
        &mut c,
        &[
            (tb.entry_key(&ux, b"e9", b"r1"), Some(b"r1")),
            (tb.entry_key(&ux, b"e8", b"ghost"), Some(b"ghost")),
        ],
    );
    let t = c.begin().unwrap();
    let m = inconsistent(tb.lookup(&mut c, &t, "email", b"e9"));
    assert!(
        m.contains("names row \"r1\" whose value is Some(\"e1\")"),
        "{m}"
    );
    let m = inconsistent(tb.lookup(&mut c, &t, "email", b"e8"));
    assert!(m.contains("names row \"ghost\" whose value is None"), "{m}");
    assert_eq!(pks(&tb.lookup(&mut c, &t, "email", b"e1").unwrap()), ["r1"]);
    let m = inconsistent(tb.audit(&mut c, &t));
    assert!(m.contains("index email: stale entry"), "{m}");

    // 4. A row whose entry was deleted: lookups find nothing (there is no
    //    entry to check), the audit reports the missing entry.
    let tb = people_named("t4");
    put(&mut c, &tb, "r1", "city=a");
    let ix = tb.indexes()[0].clone();
    plant(&mut c, &[(tb.entry_key(&ix, b"a", b"r1"), None)]);
    let t = c.begin().unwrap();
    assert!(tb.lookup(&mut c, &t, "city", b"a").unwrap().is_empty());
    let m = inconsistent(tb.audit(&mut c, &t));
    assert!(m.contains("row \"r1\" has no entry for \"a\""), "{m}");

    // 5. A plain entry whose key names one row and whose value another.
    let tb = people_named("t5");
    put(&mut c, &tb, "r1", "city=a");
    put(&mut c, &tb, "r2", "city=a");
    let ix = tb.indexes()[0].clone();
    plant(&mut c, &[(tb.entry_key(&ix, b"a", b"r1"), Some(b"r2"))]);
    let t = c.begin().unwrap();
    let m = inconsistent(tb.audit(&mut c, &t));
    assert!(m.contains("stores pk"), "{m}");
}

/// `range` on a unique index, where an entry key equals the range's start
/// (value == lo) or its end (value == hi): lo is in, hi is out, for
/// committed rows and for the transaction's own writes alike.
#[test]
fn a_unique_range_includes_lo_and_excludes_hi() {
    let (_cl, admin) = two_shards();
    let tb = people();
    let mut c = client(&admin.map);
    put(&mut c, &tb, "c1", "email=e1");
    put(&mut c, &tb, "c3", "email=e3");
    let mut t = c.begin().unwrap();
    assert_eq!(
        pks(&tb.range(&mut c, &t, "email", b"e1", Some(b"e3")).unwrap()),
        ["c1"]
    );
    tb.put(&mut c, &mut t, b"o2", b"email=e2").unwrap();
    tb.put(&mut c, &mut t, b"o4", b"email=e4").unwrap();
    tb.put(&mut c, &mut t, b"o5", b"email=e5").unwrap();
    assert_eq!(
        pks(&tb.range(&mut c, &t, "email", b"e2", Some(b"e4")).unwrap()),
        ["o2", "c3"]
    );
    assert_eq!(
        pks(&tb.range(&mut c, &t, "email", b"e4", Some(b"e5")).unwrap()),
        ["o4"]
    );
    assert!(tb
        .range(&mut c, &t, "email", b"e4", Some(b"e4"))
        .unwrap()
        .is_empty());
}
