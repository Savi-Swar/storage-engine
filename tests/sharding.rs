//! Engine-level range sharding: bounds in the MANIFEST, split by hard link.

use lsm::{Bounds, Db, Error, Options, WriteOp};
use std::os::unix::fs::MetadataExt;

fn key(i: u32) -> Vec<u8> {
    format!("k{i:05}").into_bytes()
}

fn dir_bytes(dir: &std::path::Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().len())
        .sum()
}

#[test]
fn split_serves_each_half_and_shares_files() {
    let root = tempfile::tempdir().unwrap();
    let left_dir = root.path().join("left");
    let right_dir = root.path().join("right");
    let db = Db::open(&left_dir, Options::small_for_tests()).unwrap();
    for i in 0..2000 {
        db.put(&key(i), format!("v{i}").as_bytes()).unwrap();
    }
    db.flush().unwrap();
    assert_eq!(db.bounds(), Bounds::unbounded());
    db.split(&key(1000), &right_dir).unwrap();
    assert_eq!(
        db.bounds(),
        Bounds {
            start: vec![],
            end: key(1000)
        }
    );
    // Shared blocks: same inode for a linked table (the left side may have
    // compacted some inputs away already; compare the ones still present).
    let linked_bytes = dir_bytes(&right_dir);
    let shared = std::fs::read_dir(&right_dir)
        .unwrap()
        .filter_map(|e| {
            let e = e.unwrap();
            let name = e.file_name().to_string_lossy().into_owned();
            if !name.ends_with(".sst") {
                return None;
            }
            let l = std::fs::metadata(left_dir.join(&name)).ok()?;
            Some((l.ino(), e.metadata().unwrap().ino()))
        })
        .collect::<Vec<_>>();
    assert!(shared.iter().all(|(a, b)| a == b), "tables not hard-linked");

    let right = Db::open(&right_dir, Options::small_for_tests()).unwrap();
    assert_eq!(
        right.bounds(),
        Bounds {
            start: key(1000),
            end: vec![]
        }
    );
    // Reads clip.
    assert_eq!(db.get(&key(999)).unwrap(), Some(b"v999".to_vec()));
    assert_eq!(db.get(&key(1000)).unwrap(), None);
    assert_eq!(right.get(&key(999)).unwrap(), None);
    assert_eq!(right.get(&key(1000)).unwrap(), Some(b"v1000".to_vec()));
    assert_eq!(db.scan(None, None).unwrap().count(), 1000);
    assert_eq!(right.scan(None, None).unwrap().count(), 1000);
    assert_eq!(
        db.scan(Some(&key(990)), Some(&key(1010))).unwrap().count(),
        10
    );
    assert_eq!(
        right
            .scan(Some(&key(990)), Some(&key(1010)))
            .unwrap()
            .count(),
        10
    );
    // Writes are refused outside the bounds and accepted inside.
    assert!(matches!(
        db.put(&key(1500), b"x"),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        right.write_batch(vec![WriteOp::Put(key(5), b"x".to_vec())]),
        Err(Error::InvalidArgument(_))
    ));
    db.put(&key(5), b"new").unwrap();
    right.put(&key(1500), b"new").unwrap();
    assert_eq!(db.get(&key(5)).unwrap(), Some(b"new".to_vec()));
    assert_eq!(right.get(&key(1500)).unwrap(), Some(b"new".to_vec()));

    // Compaction drops the other side's keys: after compacting both, the
    // directories no longer share bytes and each holds about half.
    db.flush().unwrap();
    db.compact_all().unwrap();
    right.flush().unwrap();
    right.compact_all().unwrap();
    assert_eq!(db.scan(None, None).unwrap().count(), 1000);
    assert_eq!(right.scan(None, None).unwrap().count(), 1000);
    let after_left = dir_bytes(&left_dir);
    let after_right = dir_bytes(&right_dir);
    eprintln!(
        "linked {linked_bytes} bytes; after compaction left {after_left}, right {after_right}"
    );
    assert!(
        after_left < linked_bytes * 3 / 4 && after_right < linked_bytes * 3 / 4,
        "sides did not shrink: {linked_bytes} -> {after_left} / {after_right}"
    );

    // Bounds survive reopen.
    drop(db);
    drop(right);
    let db = Db::open(&left_dir, Options::small_for_tests()).unwrap();
    let right = Db::open(&right_dir, Options::small_for_tests()).unwrap();
    assert_eq!(db.bounds().end, key(1000));
    assert_eq!(right.bounds().start, key(1000));
    assert_eq!(db.get(&key(5)).unwrap(), Some(b"new".to_vec()));
    assert_eq!(right.get(&key(1999)).unwrap(), Some(b"v1999".to_vec()));
}

#[test]
fn split_twice_and_invalid_split_keys() {
    let root = tempfile::tempdir().unwrap();
    let a = Db::open(root.path().join("a"), Options::small_for_tests()).unwrap();
    for i in 0..300 {
        a.put(&key(i), b"v").unwrap();
    }
    a.split(&key(200), &root.path().join("c")).unwrap();
    a.split(&key(100), &root.path().join("b")).unwrap();
    let b = Db::open(root.path().join("b"), Options::small_for_tests()).unwrap();
    let c = Db::open(root.path().join("c"), Options::small_for_tests()).unwrap();
    assert_eq!(a.scan(None, None).unwrap().count(), 100);
    assert_eq!(b.scan(None, None).unwrap().count(), 100);
    assert_eq!(c.scan(None, None).unwrap().count(), 100);
    assert_eq!(
        b.bounds(),
        Bounds {
            start: key(100),
            end: key(200)
        }
    );
    // Outside, at the start, or at/after the end: refused.
    assert!(b.split(&key(50), &root.path().join("x")).is_err());
    assert!(b.split(&key(100), &root.path().join("x")).is_err());
    assert!(b.split(&key(200), &root.path().join("x")).is_err());
    assert!(!root.path().join("x").exists());
    // Memtable data (never flushed) is split too.
    b.put(&key(150), b"mem").unwrap();
    b.split(&key(150), &root.path().join("b2")).unwrap();
    let b2 = Db::open(root.path().join("b2"), Options::small_for_tests()).unwrap();
    assert_eq!(b2.get(&key(150)).unwrap(), Some(b"mem".to_vec()));
    assert_eq!(b.get(&key(150)).unwrap(), None);
    assert_eq!(b.scan(None, None).unwrap().count(), 50);
    assert_eq!(b2.scan(None, None).unwrap().count(), 50);
}
