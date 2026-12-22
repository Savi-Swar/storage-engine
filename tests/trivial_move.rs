//! L0 to L1 trivial moves: L0 files whose key ranges overlap neither each
//! other nor any L1 file are moved down without being rewritten.

use lsm::{Db, Options};

fn opts() -> Options {
    Options {
        disable_auto_compaction: true,
        l0_compaction_trigger: 4,
        // Large enough that L1 is never due: only L0 to L1 runs.
        level_base_size: 1 << 30,
        ..Options::default()
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

/// One L0 file holding `keys`, each set to `tag`.
fn l0_file(db: &Db, keys: impl IntoIterator<Item = u32>, tag: &str) {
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

#[test]
fn disjoint_l0_files_move_to_l1_without_a_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), opts()).unwrap();
        for f in 0..4 {
            l0_file(&db, f * 100..f * 100 + 100, "a");
        }
        assert_eq!(db.stats().levels[0].0, 4);
        db.compact_all().unwrap();
        let s = db.stats();
        assert_eq!(s.levels[0].0, 0, "levels {:?}", s.levels);
        assert_eq!(s.levels[1].0, 4, "levels {:?}", s.levels);
        assert_eq!(s.compaction_write_bytes, 0, "{s:?}");
        assert_eq!(s.trivial_moves, 4, "{s:?}");
        // By output level: the four files moved into L1, nothing merged.
        let l1 = &s.compaction_by_level[1];
        assert_eq!(l1.compactions, 0, "{s:?}");
        assert_eq!(l1.write_bytes, 0, "{s:?}");
        assert_eq!(l1.moved_bytes, s.levels[1].1, "{s:?}");
        db.check_level_invariants().unwrap();
        check(&db, 0..400, "a");
    }
    // The move is in the manifest: a reopen finds the files in L1.
    let db = Db::open(dir.path(), opts()).unwrap();
    assert_eq!(db.stats().levels[1].0, 4);
    db.check_level_invariants().unwrap();
    check(&db, 0..400, "a");
}

#[test]
fn overlapping_l0_files_are_merged_and_the_newest_wins() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), opts()).unwrap();
    // Files 1 and 2 overlap (100..200 is in both); 0 and 3 do not.
    l0_file(&db, 0..100, "a");
    l0_file(&db, 100..300, "a");
    let snap = db.snapshot();
    l0_file(&db, 150..250, "b");
    l0_file(&db, 300..400, "a");
    db.compact_all().unwrap();
    let s = db.stats();
    assert_eq!(s.trivial_moves, 0, "{s:?}");
    assert!(s.compaction_write_bytes > 0, "{s:?}");
    // By output level: one L0 -> L1 merge holds every byte compaction
    // read and wrote; the inputs were the four L0 files, L1 was empty.
    let l1 = &s.compaction_by_level[1];
    assert_eq!(l1.compactions, 1, "{s:?}");
    assert_eq!(l1.write_bytes, s.compaction_write_bytes, "{s:?}");
    assert_eq!(l1.read_input_bytes, s.compaction_read_bytes, "{s:?}");
    assert_eq!(l1.read_parent_bytes, 0, "{s:?}");
    assert_eq!(l1.moved_bytes, 0, "{s:?}");
    let other: u64 = s
        .compaction_by_level
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != 1)
        .map(|(_, c)| c.write_bytes + c.moved_bytes + c.compactions)
        .sum();
    assert_eq!(other, 0, "{s:?}");
    assert_eq!(s.levels[0].0, 0, "levels {:?}", s.levels);
    db.check_level_invariants().unwrap();
    check(&db, 0..150, "a");
    check(&db, 150..250, "b");
    check(&db, 250..400, "a");
    // The older versions a snapshot reads survive the merge.
    for i in 150..250 {
        assert_eq!(
            db.get_at(&snap, &key(i)).unwrap(),
            Some(format!("a-{i}").into_bytes()),
            "key {i} at the snapshot"
        );
    }
}

#[test]
fn disjoint_l0_files_that_overlap_l1_are_merged() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), opts()).unwrap();
    // Build an L1 that covers 0..400.
    l0_file(&db, 0..400, "a");
    for f in 0..3 {
        // Three more L0 files so the trigger fires (these overlap the
        // first, so this compaction merges).
        l0_file(&db, f * 100..f * 100 + 50, "a");
    }
    db.compact_all().unwrap();
    assert_eq!(db.stats().levels[0].0, 0);
    // Now L1 holds 0..400. New disjoint L0 files inside that range must
    // merge with it, not move past it.
    let before = db.stats();
    for f in 0..4 {
        l0_file(&db, f * 100 + 10..f * 100 + 20, "b");
    }
    db.compact_all().unwrap();
    let s = db.stats();
    assert_eq!(s.trivial_moves, before.trivial_moves, "{s:?}");
    assert!(
        s.compaction_write_bytes > before.compaction_write_bytes,
        "{s:?}"
    );
    assert_eq!(s.levels[0].0, 0, "levels {:?}", s.levels);
    db.check_level_invariants().unwrap();
    for f in 0..4u32 {
        check(&db, f * 100..f * 100 + 10, "a");
        check(&db, f * 100 + 10..f * 100 + 20, "b");
        check(&db, f * 100 + 20..f * 100 + 100, "a");
    }
}

#[test]
fn l0_files_that_share_a_boundary_key_are_merged() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), opts()).unwrap();
    // The first file ends at key 100 and the second starts there: the same
    // key written in two flushes. Moving both would put two versions of
    // that key in two L1 files.
    l0_file(&db, 0..101, "a");
    l0_file(&db, 100..200, "b");
    l0_file(&db, 200..300, "a");
    l0_file(&db, 300..400, "a");
    db.compact_all().unwrap();
    let s = db.stats();
    assert_eq!(s.trivial_moves, 0, "{s:?}");
    assert!(s.compaction_write_bytes > 0, "{s:?}");
    db.check_level_invariants().unwrap();
    check(&db, 0..100, "a");
    check(&db, 100..200, "b");
    check(&db, 200..400, "a");
}

#[test]
fn l0_files_holding_the_other_shards_keys_after_a_split_are_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    let right = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), opts()).unwrap();
    for f in 0..4 {
        l0_file(&db, f * 100..f * 100 + 100, "a");
    }
    // This side keeps [start, key000250): the third file straddles the
    // split and the fourth holds only the other side's keys. Moving them
    // would keep those keys in this side's files for good.
    db.split(&key(250), right.path()).unwrap();
    db.compact_all().unwrap();
    let s = db.stats();
    assert_eq!(s.trivial_moves, 0, "{s:?}");
    assert!(s.compaction_write_bytes > 0, "{s:?}");
    assert_eq!(s.levels[0].0, 0, "levels {:?}", s.levels);
    db.check_level_invariants().unwrap();
    check(&db, 0..250, "a");
    let other = Db::open(right.path(), opts()).unwrap();
    check(&other, 250..400, "a");
}
