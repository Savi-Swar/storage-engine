//! `Options::align_compaction_outputs`: an L0 to L1 compaction over an L2
//! of small files cuts its outputs at L2's file boundaries, so the option
//! changes L1's files (more, smaller ones), never the data.

use lsm::{Db, Options};

/// Eight 4 KiB blocks: an output's estimated size grows a block at a
/// time, so the 50% to 90% cut needs a target of several blocks.
const TARGET: u64 = 32 << 10;
const KEYS: u32 = 20_000;

fn key(i: u32) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

/// A value of about `len` bytes.
fn value(i: u32, tag: &str, len: usize) -> Vec<u8> {
    format!("{tag}-{i}-{}", "x".repeat(len)).into_bytes()
}

/// L1 after one L0 to L1 compaction over an L2 of `TARGET`-sized files:
/// (files, bytes).
fn l1_after(align: bool) -> (usize, u64) {
    let dir = tempfile::tempdir().unwrap();
    // 1. Every key once, pushed down until it sits in L2: a small L1
    // target sends L1's overflow down.
    {
        let opts = Options {
            disable_auto_compaction: true,
            target_file_size: TARGET,
            level_base_size: 2 * TARGET,
            align_compaction_outputs: align,
            ..Options::default()
        };
        let db = Db::open(dir.path(), opts).unwrap();
        // Interleaved, so the L0 files overlap and are merged (rewritten
        // at the target size) rather than moved down whole.
        for chunk in 0..4u32 {
            for i in (0..KEYS).filter(|i| i % 4 == chunk) {
                db.put(&key(i), &value(i, "a", 80)).unwrap();
            }
            db.flush().unwrap();
        }
        db.compact_all().unwrap();
        let s = db.stats();
        assert!(
            s.levels[2].0 >= 10,
            "L2 should hold many files: {:?}",
            s.levels
        );
        db.check_level_invariants().unwrap();
    }
    // 2. Reopen with a large L1 target, so compact_all runs only L0 to L1,
    // and overwrite every key once with shorter values: L2's files are the
    // grandparents, and the new outputs' size cuts no longer fall on their
    // boundaries (same-length values would cut on the same keys).
    let opts = Options {
        disable_auto_compaction: true,
        target_file_size: TARGET,
        level_base_size: 1 << 30,
        // One L0 file is enough to compact into L1.
        l0_compaction_trigger: 1,
        align_compaction_outputs: align,
        ..Options::default()
    };
    let db = Db::open(dir.path(), opts).unwrap();
    let l2_before = db.stats().levels[2];
    for i in 0..KEYS {
        db.put(&key(i), &value(i, "b", 30)).unwrap();
    }
    db.flush().unwrap();
    db.compact_all().unwrap();
    let s = db.stats();
    assert_eq!(s.levels[0].0, 0, "{:?}", s.levels);
    assert_eq!(s.levels[2], l2_before, "L2 is left alone: {:?}", s.levels);
    db.check_level_invariants().unwrap();
    for i in 0..KEYS {
        assert_eq!(db.get(&key(i)).unwrap(), Some(value(i, "b", 30)), "key {i}");
    }
    s.levels[1]
}

#[test]
fn aligned_outputs_cut_l1_files_at_l2_boundaries() {
    let (plain_files, plain_bytes) = l1_after(false);
    let (aligned_files, aligned_bytes) = l1_after(true);
    // Cutting before the target at grandparent boundaries makes more,
    // smaller files over the same data.
    assert!(
        aligned_files > plain_files,
        "aligned {aligned_files} files ({aligned_bytes} B), plain {plain_files} ({plain_bytes} B)"
    );
    // Same records either way; table overheads differ by a few blocks.
    let diff = aligned_bytes.abs_diff(plain_bytes);
    assert!(
        diff * 10 < plain_bytes,
        "aligned {aligned_bytes} B, plain {plain_bytes} B"
    );
}
