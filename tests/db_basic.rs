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
    // At least one group held two or more writes (one group per write is
    // what no grouping at all would give).
    assert!(s.group_commits > 0);
    assert!(s.group_commits < (threads * per) as u64, "{s:?}");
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

#[test]
fn group_commit_batches_writers_behind_a_sync() {
    // With an fsync per group, writers that arrive while the leader syncs
    // queue up and go out together: at least two writes per syscall, on
    // any machine. If grouping broke, this would be one sync per write.
    let dir = tempfile::tempdir().unwrap();
    let opts = Options {
        sync: lsm::SyncPolicy::Always,
        ..Options::small_for_tests()
    };
    let db = Db::open(dir.path(), opts).unwrap();
    let threads = 8u32;
    let per = 100u32;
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
    let writes = (threads * per) as u64;
    let groups = db.stats().group_commits;
    eprintln!("{writes} synced writes in {groups} group commits");
    assert!(groups * 2 <= writes, "{groups} groups for {writes} writes");
}

#[test]
fn writers_stall_at_the_l0_stop_trigger_and_resume_after_compaction() {
    // The back-pressure path never ran in any benchmark (stalls = 0 in
    // every record): at those sizes compaction keeps up. Force it: no
    // background compaction and a stop trigger of 4 L0 files.
    let dir = tempfile::tempdir().unwrap();
    let opts = Options {
        disable_auto_compaction: true,
        l0_compaction_trigger: 2,
        l0_slowdown_trigger: 3,
        l0_stop_trigger: 4,
        ..Options::small_for_tests()
    };
    let db = Db::open(dir.path(), opts).unwrap();
    let n = 20_000u32; // ~2 MB of values: far more than 4 memtables
    std::thread::scope(|s| {
        let writer = s.spawn(|| {
            for i in 0..n {
                let (k, v) = kv(i);
                db.put(&k, &v).unwrap();
            }
        });
        let t = std::time::Instant::now();
        while db.stats().stalls == 0 {
            assert!(t.elapsed().as_secs() < 30, "writer never stalled");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(!writer.is_finished(), "writer finished while stalled");
        // Compacting by hand drains L0 and lets the writer go on.
        while !writer.is_finished() {
            db.compact_all().unwrap();
            assert!(t.elapsed().as_secs() < 60, "writer never resumed");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    });
    let st = db.stats();
    assert!(st.stalls > 0 && st.stall_micros > 0, "{st:?}");
    for i in (0..n).step_by(97) {
        let (k, v) = kv(i);
        assert_eq!(db.get(&k).unwrap(), Some(v), "key {i}");
    }
}

#[test]
fn scan_exempt_reaches_reserved_keys_below_the_bounds() {
    // A shard whose range starts at "m" still keeps its reserved rows at
    // \x00\x00...; a plain scan clips them away, scan_exempt must not.
    let dir = tempfile::tempdir().unwrap();
    let opts = Options {
        bounds_exempt_prefix: Some(b"\x00\x00".to_vec()),
        ..Options::small_for_tests()
    };
    let db = Db::open(dir.path(), opts).unwrap();
    db.put(b"\x00\x00s/1", b"one").unwrap();
    db.put(b"\x00\x00s/2", b"two").unwrap();
    db.put(b"q", b"row").unwrap();
    db.set_bounds(lsm::version::Bounds {
        start: b"m".to_vec(),
        end: vec![],
    })
    .unwrap();
    db.flush().unwrap();
    let plain: Vec<_> = db.scan(None, None).unwrap().map(|r| r.unwrap().0).collect();
    assert_eq!(plain, vec![b"q".to_vec()]);
    let exempt: Vec<_> = db
        .scan_exempt(b"\x00\x00s/", b"\x00\x00s0")
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        exempt,
        vec![
            (b"\x00\x00s/1".to_vec(), b"one".to_vec()),
            (b"\x00\x00s/2".to_vec(), b"two".to_vec())
        ]
    );
    assert!(db.scan_exempt(b"a", b"z").is_err());
}

#[test]
fn concurrent_readers_through_a_small_table_cache() {
    // Eight readers check every key while a writer keeps flushing new
    // tables, with room for only a few open table handles: the table cache
    // evicts and reopens handles under contention on every shard.
    let dir = tempfile::tempdir().unwrap();
    let mut opts = Options::small_for_tests();
    opts.max_open_files = 4;
    let db = Db::open(dir.path(), opts).unwrap();
    let n = 5_000u32;
    for i in 0..n {
        let (k, v) = kv(i);
        db.put(&k, &v).unwrap();
    }
    db.flush().unwrap();
    let tables: usize = db.stats().levels.iter().map(|(n, _)| *n).sum();
    assert!(tables > 4, "need more tables than open handles: {tables}");
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        let (db, stop) = (&db, &stop);
        s.spawn(move || {
            let mut i = n;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let (k, v) = kv(i);
                db.put(&k, &v).unwrap();
                i += 1;
                if i.is_multiple_of(500) {
                    db.flush().unwrap();
                }
            }
        });
        let readers: Vec<_> = (0..8u32)
            .map(|t| {
                s.spawn(move || {
                    for r in 0..3 {
                        for i in (t..n).step_by(3 + r) {
                            let (k, v) = kv(i);
                            assert_eq!(db.get(&k).unwrap(), Some(v), "key {i}");
                        }
                    }
                })
            })
            .collect();
        for h in readers {
            h.join().unwrap();
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    });
    for i in 0..n {
        let (k, v) = kv(i);
        assert_eq!(db.get(&k).unwrap(), Some(v), "key {i} after the run");
    }
}
