use lsm::{Db, Options};

fn kv(i: u32) -> (Vec<u8>, Vec<u8>) {
    (
        format!("key{i:06}").into_bytes(),
        format!("value-{i}-{}", "x".repeat(i as usize % 200)).into_bytes(),
    )
}

#[test]
fn put_get_delete_scan_in_memory() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::default()).unwrap();
    assert_eq!(db.get(b"missing").unwrap(), None);
    for i in 0..1000 {
        let (k, v) = kv(i);
        db.put(&k, &v).unwrap();
    }
    for i in (0..1000).step_by(3) {
        db.delete(&kv(i).0).unwrap();
    }
    db.put(&kv(5).0, b"overwritten").unwrap();
    for i in 0..1000 {
        let (k, v) = kv(i);
        let expect = if i == 5 {
            Some(b"overwritten".to_vec())
        } else if i % 3 == 0 {
            None
        } else {
            Some(v)
        };
        assert_eq!(db.get(&k).unwrap(), expect, "key {i}");
    }
    let got: Vec<_> = db
        .scan(Some(b"key000100"), Some(b"key000110"))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let keys: Vec<String> = got
        .iter()
        .map(|(k, _)| String::from_utf8(k.clone()).unwrap())
        .collect();
    assert_eq!(
        keys,
        [
            "key000100",
            "key000101",
            "key000103",
            "key000104",
            "key000106",
            "key000107",
            "key000109"
        ]
    );
    let all = db.scan(None, None).unwrap().count();
    assert_eq!(all, 1000 - 334);
    assert!(db.put(b"", b"x").is_err());
}

#[test]
fn survives_flush_compaction_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let n = 20_000u32;
    {
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        for i in 0..n {
            let (k, v) = kv(i);
            db.put(&k, &v).unwrap();
        }
        // Overwrite and delete across what are now many files.
        for i in (0..n).step_by(7) {
            db.put(&kv(i).0, b"second").unwrap();
        }
        for i in (0..n).step_by(11) {
            db.delete(&kv(i).0).unwrap();
        }
        db.compact_all().unwrap();
        let s = db.stats();
        assert!(s.flushes > 5, "{s:?}");
        assert!(s.compactions > 0, "{s:?}");
        assert!(
            s.levels[0].0 < 4,
            "L0 should be compacted away: {:?}",
            s.levels
        );
        assert!(
            s.levels.iter().skip(2).any(|(n, _)| *n > 0),
            "data should reach L2+: {:?}",
            s.levels
        );
        check(&db, n);
        db.close().unwrap();
    }
    // Second open: nothing in the WAL, everything from tables.
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    check(&db, n);
    // Write more without flushing, drop (no clean close), reopen: WAL replay.
    for i in n..n + 500 {
        let (k, v) = kv(i);
        db.put(&k, &v).unwrap();
    }
    drop(db);
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    check(&db, n);
    for i in n..n + 500 {
        let (k, v) = kv(i);
        assert_eq!(db.get(&k).unwrap(), Some(v));
    }
    // Only one handle at a time.
    assert!(matches!(
        Db::open(dir.path(), Options::small_for_tests()),
        Err(lsm::Error::Locked)
    ));
}

fn check(db: &Db, n: u32) {
    let mut expected = 0usize;
    for i in 0..n {
        let (k, v) = kv(i);
        let expect = if i % 11 == 0 {
            None
        } else if i % 7 == 0 {
            Some(b"second".to_vec())
        } else {
            Some(v)
        };
        if expect.is_some() {
            expected += 1;
        }
        assert_eq!(db.get(&k).unwrap(), expect, "key {i}");
    }
    let mut count = 0usize;
    let mut last: Option<Vec<u8>> = None;
    for r in db.scan(None, Some(&kv(n).0)).unwrap() {
        let (k, _) = r.unwrap();
        if let Some(l) = &last {
            assert!(k > *l, "scan out of order");
        }
        last = Some(k);
        count += 1;
    }
    assert_eq!(count, expected);
}

#[test]
fn concurrent_writers_group_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let threads = 8u32;
    let per = 2000u32;
    std::thread::scope(|s| {
        for t in 0..threads {
            let db = &db;
            s.spawn(move || {
                for i in 0..per {
                    let (k, v) = kv(t * per + i);
                    db.put(&k, &v).unwrap();
                }
            });
        }
    });
    for i in 0..threads * per {
        let (k, v) = kv(i);
        assert_eq!(db.get(&k).unwrap(), Some(v), "key {i}");
    }
    let s = db.stats();
    assert!(s.group_commits <= (threads * per) as u64, "{s:?}");
    assert!(s.group_commits > 0);
    eprintln!(
        "{} writes in {} group commits",
        threads * per,
        s.group_commits
    );
    drop(db);
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    assert_eq!(
        db.scan(None, None).unwrap().count(),
        (threads * per) as usize
    );
}
