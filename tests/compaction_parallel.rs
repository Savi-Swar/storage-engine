//! Several compaction threads at once: the tree must stay a valid leveled
//! tree (no overlapping files in a level) and every read must agree with a
//! model, for both file-pick policies, with snapshots pinning old versions
//! while compactions drop shadowed ones.

use lsm::db::CompactionPick;
use lsm::{Db, Options};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;

fn opts(threads: usize, pick: CompactionPick) -> Options {
    opts_aligned(threads, pick, false)
}

fn opts_aligned(threads: usize, pick: CompactionPick, align: bool) -> Options {
    Options {
        compaction_threads: threads,
        compaction_pick: pick,
        align_compaction_outputs: align,
        // Smaller than small_for_tests so a few seconds of writes reach L3.
        memtable_size: 32 << 10,
        level_base_size: 128 << 10,
        level_size_multiplier: 4,
        target_file_size: 16 << 10,
        ..Options::small_for_tests()
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("k{i:06}").into_bytes()
}

fn run(threads: usize, pick: CompactionPick, seed: u64) {
    run_with(opts(threads, pick), seed)
}

fn run_with(o: Options, seed: u64) {
    let (threads, pick) = (o.compaction_threads, o.compaction_pick);
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), o.clone()).unwrap();
    let mut rng = StdRng::seed_from_u64(seed);
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut pinned = Vec::new();
    for op in 0..24_000u32 {
        let k = key(rng.gen_range(0..8_000));
        if rng.gen_range(0..10) < 8 {
            let v = format!("{op}-{}", "x".repeat(rng.gen_range(10..120))).into_bytes();
            db.put(&k, &v).unwrap();
            model.insert(k, v);
        } else {
            db.delete(&k).unwrap();
            model.remove(&k);
        }
        if op % 6_000 == 0 {
            pinned.push((db.snapshot(), model.clone()));
        }
        if op % 2_000 == 0 {
            db.check_level_invariants().unwrap();
        }
    }
    db.compact_all().unwrap();
    db.check_level_invariants().unwrap();
    let stats = db.stats();
    assert!(
        stats.levels.iter().skip(2).any(|(n, _)| *n > 0),
        "data never reached L2: {:?}",
        stats.levels
    );
    let got: BTreeMap<Vec<u8>, Vec<u8>> =
        db.scan(None, None).unwrap().map(|kv| kv.unwrap()).collect();
    assert_eq!(got.len(), model.len());
    assert!(got == model, "scan differs from the model");
    for (snap, m) in &pinned {
        let at: BTreeMap<Vec<u8>, Vec<u8>> = db
            .scan_at(snap, None, None)
            .unwrap()
            .map(|kv| kv.unwrap())
            .collect();
        assert!(&at == m, "snapshot {} differs", snap.sequence());
    }
    drop(pinned);
    drop(db);
    // And after reopen.
    let db = Db::open(dir.path(), o).unwrap();
    db.check_level_invariants().unwrap();
    for i in (0..8_000).step_by(17) {
        assert_eq!(db.get(&key(i)).unwrap(), model.get(&key(i)).cloned());
    }
    eprintln!(
        "threads {threads} {pick:?}: {} compactions, {} trivial moves, levels {:?}",
        stats.compactions, stats.trivial_moves, stats.levels
    );
}

#[test]
fn four_threads_round_robin() {
    run(4, CompactionPick::RoundRobin, 1);
}

#[test]
fn four_threads_min_overlap() {
    run(4, CompactionPick::MinOverlap, 2);
}

#[test]
fn one_thread_min_overlap() {
    run(1, CompactionPick::MinOverlap, 3);
}

#[test]
fn outputs_cut_at_grandparent_boundaries_one_thread() {
    run_with(opts_aligned(1, CompactionPick::MinOverlap, true), 4);
}

#[test]
fn outputs_cut_at_grandparent_boundaries_four_threads() {
    run_with(opts_aligned(4, CompactionPick::RoundRobin, true), 5);
}

#[test]
fn versions_of_one_key_never_straddle_two_files_of_a_level() {
    // 400 versions of one key, each pinned by a snapshot, are far more than
    // one output file's target size. Cutting the compaction output inside
    // that key would leave it in two files of L1, and a later compaction of
    // just one of them could put a newer version below an older one.
    let dir = tempfile::tempdir().unwrap();
    let o = Options {
        memtable_size: 32 << 10,
        target_file_size: 8 << 10,
        ..Options::small_for_tests()
    };
    let db = Db::open(dir.path(), o).unwrap();
    let val = |i: u32| format!("{i:05}-{}", "v".repeat(200)).into_bytes();
    let mut snaps = Vec::new();
    for i in 0..400u32 {
        db.put(b"hot", &val(i)).unwrap();
        db.put(format!("filler{i:05}").as_bytes(), &[b'f'; 100])
            .unwrap();
        snaps.push(db.snapshot());
    }
    db.compact_all().unwrap();
    let stats = db.stats();
    assert!(
        stats.levels.iter().skip(1).any(|(n, _)| *n > 1),
        "expected several files below L0: {:?}",
        stats.levels
    );
    db.check_level_invariants().unwrap();
    assert_eq!(db.get(b"hot").unwrap(), Some(val(399)));
    for i in [0u32, 137, 398] {
        assert_eq!(db.get_at(&snaps[i as usize], b"hot").unwrap(), Some(val(i)));
    }
}
