//! After a split, a side's files may hold keys under
//! `Options::bounds_exempt_prefix` that sort outside its range (the
//! replicated layer keeps its own records there). Those keys are the
//! side's own: a file holding them is not a file left to clean up, and
//! compaction must come to rest.

use lsm::{Bounds, Db, Options};
use std::sync::{mpsc, Arc};
use std::time::Duration;

const RESERVED: &[u8] = b"\x00\x00";

fn opts() -> Options {
    Options {
        disable_auto_compaction: true,
        l0_compaction_trigger: 4,
        level_base_size: 1 << 30,
        bounds_exempt_prefix: Some(RESERVED.to_vec()),
        ..Options::default()
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

fn reserved(name: &str) -> Vec<u8> {
    [RESERVED, name.as_bytes()].concat()
}

/// One L0 file holding `keys` set to `tag` and one reserved key.
fn l0_file(db: &Db, keys: impl IntoIterator<Item = u32>, tag: &str) {
    db.put(&reserved("applied"), tag.as_bytes()).unwrap();
    for i in keys {
        db.put(&key(i), format!("{tag}-{i}").as_bytes()).unwrap();
    }
    db.flush().unwrap();
}

fn check(db: &Db, keys: impl IntoIterator<Item = u32>, tag: &str) {
    for i in keys {
        assert_eq!(
            db.get(&key(i)).unwrap(),
            Some(format!("{tag}-{i}").into_bytes()),
            "key {i}"
        );
    }
}

/// `compact_all`, failing the test if compaction is still finding work
/// after 20 seconds.
///
/// The thread drops its handle before it answers: a test that drops `db`
/// and reopens the directory once this returns must find the database
/// closed, not still open (and its lock file held) through this thread.
fn settle(db: &Arc<Db>) {
    let (tx, rx) = mpsc::channel();
    let d = db.clone();
    std::thread::spawn(move || {
        let done = d.compact_all();
        drop(d);
        let _ = tx.send(done);
    });
    rx.recv_timeout(Duration::from_secs(20))
        .expect("compaction never came to rest")
        .unwrap();
}

/// A store split at key 250; returns the right side, `[key000250, end)`,
/// whose range the reserved keys sort below.
fn right_side(left: &std::path::Path, right: &std::path::Path) -> Arc<Db> {
    let db = Db::open(left, opts()).unwrap();
    for f in 0..4 {
        l0_file(&db, f * 100..f * 100 + 100, "a");
    }
    db.split(&key(250), right).unwrap();
    drop(db);
    Arc::new(Db::open(right, opts()).unwrap())
}

#[test]
fn a_side_whose_files_hold_reserved_keys_comes_to_rest() {
    let (l, r) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let db = right_side(l.path(), r.path());
    settle(&db);
    db.check_level_invariants().unwrap();
    check(&db, 250..400, "a");
    assert_eq!(db.get(&reserved("applied")).unwrap(), Some(b"a".to_vec()));

    // It goes on writing reserved keys. One new L0 file is under the L0
    // trigger and holds nothing of another shard: nothing is due.
    let before = db.stats();
    l0_file(&db, 300..310, "b");
    settle(&db);
    let after = db.stats();
    assert_eq!(after.compactions, before.compactions, "{after:?}");
    assert_eq!(after.trivial_moves, before.trivial_moves, "{after:?}");
    assert_eq!(after.levels[0].0, 1, "levels {:?}", after.levels);
    check(&db, 300..310, "b");
    assert_eq!(db.get(&reserved("applied")).unwrap(), Some(b"b".to_vec()));
}

#[test]
fn the_other_sides_keys_are_still_dropped_from_such_files() {
    let (l, r) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let db = right_side(l.path(), r.path());
    let before = db.stats();
    settle(&db);
    let after = db.stats();
    assert!(after.compactions > before.compactions, "{after:?}");
    let bytes = |s: &lsm::StatsSnapshot| s.levels.iter().map(|l| l.1).sum::<u64>();
    assert!(bytes(&after) < bytes(&before), "{before:?} then {after:?}");
    // Seen without the range in the way: the left side's keys are gone
    // from this side's files, and its own and the reserved one are there.
    db.set_bounds(Bounds::unbounded()).unwrap();
    for i in [0, 100, 249] {
        assert_eq!(db.get(&key(i)).unwrap(), None, "key {i}");
    }
    check(&db, 250..400, "a");
    assert_eq!(db.get(&reserved("applied")).unwrap(), Some(b"a".to_vec()));
}

#[test]
fn a_settled_side_has_nothing_to_compact_after_a_restart() {
    let (l, r) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let db = right_side(l.path(), r.path());
    settle(&db);
    drop(db);
    let db = Arc::new(Db::open(r.path(), opts()).unwrap());
    settle(&db);
    let s = db.stats();
    assert_eq!((s.compactions, s.trivial_moves), (0, 0), "{s:?}");
    check(&db, 250..400, "a");
}

#[test]
fn a_second_split_cleans_the_files_the_first_one_settled() {
    let (l, r) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let third = tempfile::tempdir().unwrap();
    let db = right_side(l.path(), r.path());
    settle(&db);
    // Now `[key000250, key000350)`: files written under the wider range
    // hold keys this side no longer serves.
    db.split(&key(350), third.path()).unwrap();
    settle(&db);
    db.check_level_invariants().unwrap();
    check(&db, 250..350, "a");
    let other = Db::open(third.path(), opts()).unwrap();
    check(&other, 350..400, "a");
    drop(other);
    db.set_bounds(Bounds::unbounded()).unwrap();
    for i in [350, 399] {
        assert_eq!(db.get(&key(i)).unwrap(), None, "key {i}");
    }
}
