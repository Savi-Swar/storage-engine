//! Online backup and verified restore.

use lsm::backup::{backup, read_manifest, restore, verify};
use lsm::db::{Db, Options};
use std::sync::atomic::{AtomicU32, Ordering};

fn key(i: u32) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

fn value(i: u32) -> Vec<u8> {
    format!("value-{i}-{}", "x".repeat(200)).into_bytes()
}

fn opts() -> Options {
    Options::small_for_tests()
}

#[test]
fn backup_under_writes_restores_a_point_in_time_prefix() {
    // One writer writes keys in order. A point-in-time copy must hold a
    // prefix with no gaps, including every key acknowledged before the
    // backup started.
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path().join("db"), opts()).unwrap();
    let written = AtomicU32::new(0);
    let total = 30_000u32;
    let out = dir.path().join("backup");
    let before = std::thread::scope(|s| {
        s.spawn(|| {
            for i in 0..total {
                db.put(&key(i), &value(i)).unwrap();
                written.store(i + 1, Ordering::Release);
            }
        });
        while written.load(Ordering::Acquire) < total / 3 {
            std::thread::yield_now();
        }
        let before = written.load(Ordering::Acquire);
        let (m, report) = backup(&db, &out, 4).unwrap();
        assert!(report.bytes > 0 && m.files.iter().any(|f| f.name == "MANIFEST"));
        before
    });
    verify(&out, 2).unwrap();

    let restored = dir.path().join("restored");
    restore(&out, &restored, 4).unwrap();
    let r = Db::open(&restored, opts()).unwrap();
    let mut n = 0u32;
    while n < total && r.get(&key(n)).unwrap().is_some() {
        assert_eq!(r.get(&key(n)).unwrap(), Some(value(n)), "key {n}");
        n += 1;
    }
    assert!(
        n >= before,
        "restored {n} keys, {before} were acknowledged before the backup"
    );
    for i in n..total {
        assert_eq!(
            r.get(&key(i)).unwrap(),
            None,
            "gap: key {i} present after missing {n}"
        );
    }
    assert!(
        n < total,
        "backup finished after every write: no concurrency was tested"
    );
    // The source kept going and is unaffected.
    for i in (0..total).step_by(997) {
        assert_eq!(db.get(&key(i)).unwrap(), Some(value(i)));
    }
    eprintln!("restored prefix {n} of {total}; {before} acknowledged before the backup");
}

#[test]
fn restore_refuses_a_corrupted_or_incomplete_backup() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path().join("db"), opts()).unwrap();
    for i in 0..5_000 {
        db.put(&key(i), &value(i)).unwrap();
    }
    let out = dir.path().join("backup");
    backup(&db, &out, 2).unwrap();

    // Flip one byte in the largest table.
    let m = read_manifest(&out).unwrap();
    let f = m
        .files
        .iter()
        .filter(|f| f.name.ends_with(".sst"))
        .max_by_key(|f| f.bytes)
        .unwrap();
    let path = out.join("data").join(&f.name);
    let mut bytes = std::fs::read(&path).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x40;
    std::fs::write(&path, &bytes).unwrap();
    let e = restore(&out, &dir.path().join("r1"), 2).unwrap_err();
    assert!(e.to_string().contains(&f.name), "{e}");
    assert!(verify(&out, 2).is_err());

    // A backup without backup.json (interrupted) is refused.
    std::fs::remove_file(out.join("backup.json")).unwrap();
    let e = restore(&out, &dir.path().join("r2"), 2).unwrap_err();
    assert!(e.to_string().contains("incomplete"), "{e}");
}

#[test]
fn backup_and_restore_refuse_non_empty_targets() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path().join("db"), opts()).unwrap();
    db.put(b"k", b"v").unwrap();
    let busy = dir.path().join("busy");
    std::fs::create_dir_all(&busy).unwrap();
    std::fs::write(busy.join("x"), b"x").unwrap();
    assert!(backup(&db, &busy, 1).is_err());
    let out = dir.path().join("backup");
    backup(&db, &out, 1).unwrap();
    assert!(restore(&out, &busy, 1).is_err());
    // And a restored copy is independent of the source.
    let r = dir.path().join("r");
    restore(&out, &r, 1).unwrap();
    db.put(b"k", b"changed").unwrap();
    let rd = Db::open(&r, opts()).unwrap();
    assert_eq!(rd.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
}
