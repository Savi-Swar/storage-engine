//! A restore killed at any step leaves a directory that `Db::open` refuses;
//! only a finished restore opens, and then with every key.
//!
//! `restore_until` stops the restore at its N-th stop point and returns, as
//! a killed process would: no cleanup, files as written so far. The stop
//! points are the start, half of each file (written, not synced), each whole
//! file, the directory sync and the end. This models a process kill, not a
//! power loss: page-cache contents survive it.

use lsm::backup::{backup, read_manifest, restore_until};
use lsm::db::{Db, Options};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

fn opts() -> Options {
    Options::small_for_tests()
}

fn listing(dir: &Path) -> BTreeMap<String, u64> {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                e.metadata().unwrap().len(),
            )
        })
        .collect()
}

#[test]
fn a_restore_stopped_at_any_step_refuses_to_open() {
    let dir = tempfile::tempdir().unwrap();
    let total = 6_000u32;
    let expected: Vec<(Vec<u8>, Vec<u8>)> = (0..total)
        .map(|i| {
            (
                format!("key{i:08}").into_bytes(),
                format!("value-{i}-{}", "y".repeat(300)).into_bytes(),
            )
        })
        .collect();
    let out = dir.path().join("backup");
    {
        let db = Db::open(dir.path().join("db"), opts()).unwrap();
        for (k, v) in &expected {
            db.put(k, v).unwrap();
        }
        backup(&db, &out, 2).unwrap();
    }
    let files = read_manifest(&out).unwrap().files.len();
    assert!(files >= 4, "want several tables, got {files} files");

    let mut stopped = 0usize;
    for stop in 0.. {
        let dest = dir.path().join(format!("restored-{stop}"));
        let finished = restore_until(&out, &dest, stop).unwrap();
        if finished.is_some() {
            let db = Db::open(&dest, opts()).unwrap();
            for (k, v) in &expected {
                assert_eq!(db.get(k).unwrap().as_ref(), Some(v), "finished restore");
            }
            break;
        }
        stopped += 1;
        let before = listing(&dest);
        for attempt in 0..2 {
            match Db::open(&dest, opts()) {
                Ok(_) => panic!(
                    "stop point {stop} (attempt {attempt}): a stopped restore opened; \
                     files {before:?}"
                ),
                Err(e) => assert!(
                    e.to_string().contains("restore"),
                    "stop point {stop}: refused, but not for the restore: {e}"
                ),
            }
            assert_eq!(
                listing(&dest),
                before,
                "stop point {stop}: open changed the directory"
            );
        }
    }
    // Start, half and whole of each file, the directory sync, the end.
    assert!(
        stopped > 2 * files + 1,
        "{stopped} stop points for {files} files"
    );
}

fn small_backup(dir: &Path) -> std::path::PathBuf {
    let out = dir.join("backup");
    let db = Db::open(dir.join("db"), opts()).unwrap();
    for i in 0..500u32 {
        db.put(format!("k{i:05}").as_bytes(), b"v").unwrap();
    }
    backup(&db, &out, 1).unwrap();
    out
}

#[test]
fn a_sibling_left_before_the_rename_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let out = small_backup(dir.path());
    let dest = dir.path().join("restored");
    // What a kill between creating the marked sibling and renaming it leaves.
    let left = dir.path().join(".restored.restoring");
    fs::create_dir(&left).unwrap();
    fs::write(left.join(lsm::db::RESTORE_MARKER), b"x").unwrap();
    let e = lsm::backup::restore(&out, &dest, 1)
        .unwrap_err()
        .to_string();
    assert!(e.contains(".restored.restoring"), "{e}");
    assert!(!dest.exists());
}

#[test]
fn restore_into_an_existing_empty_directory_opens() {
    let dir = tempfile::tempdir().unwrap();
    let out = small_backup(dir.path());
    let dest = dir.path().join("restored");
    fs::create_dir(&dest).unwrap();
    lsm::backup::restore(&out, &dest, 2).unwrap();
    assert!(!dest.join(lsm::db::RESTORE_MARKER).exists());
    let db = Db::open(&dest, opts()).unwrap();
    assert_eq!(db.get(b"k00499").unwrap().as_deref(), Some(&b"v"[..]));
}
