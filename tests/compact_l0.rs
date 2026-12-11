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

#[test]
fn compact_l0_leaves_nothing_due_when_l0_pushes_l1_over_its_size() {
    let dir = tempfile::tempdir().unwrap();
    // No background compaction: otherwise its thread does the cascade on
    // its own and the test cannot tell whether compact_l0 did.
    let opts = Options {
        disable_auto_compaction: true,
        ..Options::small_for_tests()
    };
    let l1_max = opts.level_base_size;
    let db = Db::open(dir.path(), opts).unwrap();
    let value = vec![9u8; 100];
    // Settle after each batch until L0 holds files whose bytes, merged
    // into L1, put L1 over its size: then only the final `compact_all` in
    // `compact_l0` brings the tree back to a settled state.
    let mut n = 0u32;
    let mut found = false;
    for _ in 0..200 {
        for _ in 0..500 {
            db.put(&key(n), &value).unwrap();
            n += 1;
        }
        db.flush().unwrap();
        db.compact_all().unwrap();
        let levels = db.stats().levels;
        if levels[0].0 > 0 && levels[0].1 + levels[1].1 > l1_max as u64 {
            found = true;
            break;
        }
    }
    assert!(
        found,
        "no settled tree with L0 + L1 over L1's size after {n} keys"
    );

    db.compact_l0().unwrap();
    assert_eq!(db.stats().levels[0].0, 0);
    // Settled: another compact_all finds nothing to do. (Sequential keys
    // make these moves trivial, so compare the tree, not the compaction
    // counter.)
    let before = db.stats().levels;
    db.compact_all().unwrap();
    assert_eq!(
        db.stats().levels,
        before,
        "compact_l0 left a compaction due"
    );
    assert!(before[1].1 <= l1_max, "L1 over its size: {before:?}");
    db.check_level_invariants().unwrap();
    for i in 0..n {
        assert!(db.get(&key(i)).unwrap().is_some(), "key {i}");
    }
}
