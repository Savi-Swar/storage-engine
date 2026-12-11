//! `Db::compact_l0` leaves L0 empty and keeps every key readable.

use lsm::{Db, Options};

fn key(i: u32) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

#[test]
fn compact_l0_empties_level_zero_below_the_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let value = vec![7u8; 100];
    // Write in batches, flushing each, until a settled tree still has L0
    // files (fewer than the trigger, so nothing is due).
    let mut n = 0u32;
    let mut l0 = 0;
    for _ in 0..40 {
        for _ in 0..500 {
            db.put(&key(n), &value).unwrap();
            n += 1;
        }
        db.flush().unwrap();
        db.compact_all().unwrap();
        l0 = db.stats().levels[0].0;
        if l0 > 0 {
            break;
        }
    }
    assert!(l0 > 0, "no settled tree with L0 files after {n} keys");
    assert!(l0 < Options::small_for_tests().l0_compaction_trigger);

    db.compact_l0().unwrap();

    let levels = db.stats().levels;
    assert_eq!(levels[0].0, 0, "L0 not empty: {levels:?}");
    db.check_level_invariants().unwrap();
    for i in 0..n {
        assert_eq!(
            db.get(&key(i)).unwrap().as_deref(),
            Some(&value[..]),
            "key {i}"
        );
    }
    // Idempotent on an empty L0.
    db.compact_l0().unwrap();
    assert_eq!(db.stats().levels[0].0, 0);
}
