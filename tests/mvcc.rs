//! Snapshots, atomic batches and optimistic transactions.

use lsm::{Db, Error, Options, TxnOptions, WriteOp};
use std::sync::Arc;

fn open() -> (tempfile::TempDir, Db) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    (dir, db)
}

#[test]
fn snapshot_does_not_see_later_writes() {
    let (_d, db) = open();
    db.put(b"a", b"1").unwrap();
    let snap = db.snapshot();
    db.put(b"a", b"2").unwrap();
    db.put(b"b", b"x").unwrap();
    db.delete(b"a").unwrap();
    assert_eq!(db.get_at(&snap, b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(db.get_at(&snap, b"b").unwrap(), None);
    assert_eq!(db.get(b"a").unwrap(), None);
    let seen: Vec<_> = db
        .scan_at(&snap, None, None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(seen, vec![(b"a".to_vec(), b"1".to_vec())]);
}

#[test]
fn snapshot_survives_flush_and_compaction() {
    let (_d, db) = open();
    for i in 0..500u32 {
        db.put(format!("k{i:04}").as_bytes(), b"v1").unwrap();
    }
    let snap = db.snapshot();
    for i in 0..500u32 {
        db.put(format!("k{i:04}").as_bytes(), b"v2").unwrap();
    }
    for i in 0..250u32 {
        db.delete(format!("k{i:04}").as_bytes()).unwrap();
    }
    db.flush().unwrap();
    db.compact_all().unwrap();
    // Compaction kept the versions the snapshot can see.
    assert_eq!(db.get_at(&snap, b"k0000").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(db.get_at(&snap, b"k0400").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(db.scan_at(&snap, None, None).unwrap().count(), 500);
    assert_eq!(db.get(b"k0000").unwrap(), None);
    assert_eq!(db.get(b"k0400").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(db.scan(None, None).unwrap().count(), 250);
    drop(snap);
    // Without the snapshot the old versions and tombstones can go.
    db.compact_all().unwrap();
    assert_eq!(db.scan(None, None).unwrap().count(), 250);
    assert_eq!(db.get(b"k0000").unwrap(), None);
}

#[test]
fn batch_is_atomic_to_readers() {
    let (_d, db) = open();
    let db = Arc::new(db);
    let n = 2000;
    let writer = {
        let db = db.clone();
        std::thread::spawn(move || {
            for i in 0..n {
                let v = format!("{i}").into_bytes();
                db.write_batch(vec![
                    WriteOp::Put(b"x".to_vec(), v.clone()),
                    WriteOp::Put(b"y".to_vec(), v),
                ])
                .unwrap();
            }
        })
    };
    let mut checks = 0;
    while !writer.is_finished() {
        let snap = db.snapshot();
        let x = db.get_at(&snap, b"x").unwrap();
        let y = db.get_at(&snap, b"y").unwrap();
        assert_eq!(x, y, "batch torn");
        checks += 1;
    }
    writer.join().unwrap();
    assert!(checks > 0);
    assert_eq!(
        db.get(b"x").unwrap(),
        Some(format!("{}", n - 1).into_bytes())
    );
}

#[test]
fn write_write_conflict_aborts_second_committer() {
    let (_d, db) = open();
    db.put(b"k", b"0").unwrap();
    let mut t1 = db.begin();
    let mut t2 = db.begin();
    assert_eq!(t1.get(b"k").unwrap(), Some(b"0".to_vec()));
    assert_eq!(t2.get(b"k").unwrap(), Some(b"0".to_vec()));
    t1.put(b"k", b"1");
    t2.put(b"k", b"2");
    t1.commit().unwrap();
    assert!(matches!(t2.commit(), Err(Error::Conflict)));
    assert_eq!(db.get(b"k").unwrap(), Some(b"1".to_vec()));
}

#[test]
fn transaction_reads_its_own_writes_and_snapshot() {
    let (_d, db) = open();
    db.put(b"a", b"1").unwrap();
    db.put(b"c", b"3").unwrap();
    let mut t = db.begin();
    db.put(b"d", b"4").unwrap(); // after the snapshot: invisible
    t.put(b"b", b"2");
    t.delete(b"c");
    assert_eq!(t.get(b"b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(t.get(b"c").unwrap(), None);
    assert_eq!(t.get(b"d").unwrap(), None);
    let seen: Vec<_> = t
        .scan(None, None)
        .unwrap()
        .map(|r| r.unwrap())
        .map(|(k, v)| (String::from_utf8(k).unwrap(), String::from_utf8(v).unwrap()))
        .collect();
    assert_eq!(
        seen,
        vec![("a".into(), "1".into()), ("b".into(), "2".into())]
    );
    t.commit().unwrap();
    assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(db.get(b"c").unwrap(), None);
    assert_eq!(db.get(b"d").unwrap(), Some(b"4".to_vec()));
}

#[test]
fn concurrent_increments_lose_nothing() {
    let (_d, db) = open();
    let db = Arc::new(db);
    db.put(b"counter", b"0").unwrap();
    let threads = 6;
    let per = 150;
    let mut hs = Vec::new();
    let conflicts = Arc::new(std::sync::atomic::AtomicU64::new(0));
    for _ in 0..threads {
        let db = db.clone();
        let conflicts = conflicts.clone();
        hs.push(std::thread::spawn(move || {
            for _ in 0..per {
                loop {
                    let mut t = db.begin();
                    let v: u64 = std::str::from_utf8(&t.get(b"counter").unwrap().unwrap())
                        .unwrap()
                        .parse()
                        .unwrap();
                    t.put(b"counter", (v + 1).to_string().as_bytes());
                    match t.commit() {
                        Ok(()) => break,
                        Err(Error::Conflict) => {
                            conflicts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        Err(e) => panic!("{e}"),
                    }
                }
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    let v: u64 = std::str::from_utf8(&db.get(b"counter").unwrap().unwrap())
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(v, threads * per);
    eprintln!(
        "increments: {} commits, {} conflicts",
        threads * per,
        conflicts.load(std::sync::atomic::Ordering::Relaxed)
    );
}

#[test]
fn write_skew_allowed_under_si_rejected_when_serializable() {
    // Two accounts, invariant x + y >= 0; each txn reads both and
    // withdraws from one. SI lets both commit (write skew); serializable
    // mode aborts the second.
    for serializable in [false, true] {
        let (_d, db) = open();
        db.put(b"x", b"50").unwrap();
        db.put(b"y", b"50").unwrap();
        let opts = TxnOptions { serializable };
        let mut t1 = db.begin_with(opts);
        let mut t2 = db.begin_with(opts);
        let read = |t: &mut lsm::Txn, k: &[u8]| -> i64 {
            std::str::from_utf8(&t.get(k).unwrap().unwrap())
                .unwrap()
                .parse()
                .unwrap()
        };
        let (x1, y1) = (read(&mut t1, b"x"), read(&mut t1, b"y"));
        let (x2, y2) = (read(&mut t2, b"x"), read(&mut t2, b"y"));
        assert!(x1 + y1 - 80 >= 0);
        t1.put(b"x", (x1 - 80).to_string().as_bytes());
        assert!(x2 + y2 - 80 >= 0);
        t2.put(b"y", (y2 - 80).to_string().as_bytes());
        t1.commit().unwrap();
        let r = t2.commit();
        let x: i64 = std::str::from_utf8(&db.get(b"x").unwrap().unwrap())
            .unwrap()
            .parse()
            .unwrap();
        let y: i64 = std::str::from_utf8(&db.get(b"y").unwrap().unwrap())
            .unwrap()
            .parse()
            .unwrap();
        if serializable {
            assert!(matches!(r, Err(Error::Conflict)));
            assert!(x + y >= 0, "invariant held: x={x} y={y}");
        } else {
            r.unwrap();
            assert!(x + y < 0, "write skew expected under SI: x={x} y={y}");
        }
    }
}

#[test]
fn serializable_scan_detects_phantoms() {
    let (_d, db) = open();
    db.put(b"p1", b"a").unwrap();
    let mut t = db.begin_with(TxnOptions { serializable: true });
    let n = t.scan(Some(b"p"), Some(b"q")).unwrap().count();
    assert_eq!(n, 1);
    db.put(b"p2", b"b").unwrap(); // phantom
    t.put(b"summary", b"1 item");
    assert!(matches!(t.commit(), Err(Error::Conflict)));

    let mut t = db.begin_with(TxnOptions { serializable: true });
    assert_eq!(t.scan(Some(b"p"), Some(b"q")).unwrap().count(), 2);
    db.put(b"zz", b"outside").unwrap(); // not in the range
    t.put(b"summary", b"2 items");
    t.commit().unwrap();
}

#[test]
fn snapshot_reads_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        db.write_batch(vec![
            WriteOp::Put(b"a".to_vec(), b"1".to_vec()),
            WriteOp::Put(b"b".to_vec(), b"2".to_vec()),
            WriteOp::Delete(b"a".to_vec()),
        ])
        .unwrap();
    }
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    assert_eq!(db.get(b"a").unwrap(), None);
    assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
    let snap = db.snapshot();
    db.put(b"a", b"3").unwrap();
    assert_eq!(db.get_at(&snap, b"a").unwrap(), None);
    assert_eq!(db.get(b"a").unwrap(), Some(b"3".to_vec()));
}

#[test]
fn compaction_without_snapshots_keeps_newest_version() {
    // Regression: the "no version emitted yet" sentinel once collided with
    // the no-snapshot floor and compaction dropped every key's newest
    // version.
    let (_d, db) = open();
    for i in 0..500u32 {
        db.put(format!("k{i:04}").as_bytes(), b"v1").unwrap();
    }
    db.flush().unwrap();
    for i in 0..500u32 {
        db.put(format!("k{i:04}").as_bytes(), b"v2").unwrap();
    }
    db.flush().unwrap();
    db.compact_all().unwrap();
    assert_eq!(db.scan(None, None).unwrap().count(), 500);
    assert_eq!(db.get(b"k0000").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(db.get(b"k0499").unwrap(), Some(b"v2".to_vec()));
}
