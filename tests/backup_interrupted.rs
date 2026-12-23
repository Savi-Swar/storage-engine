//! A restore killed at any step leaves a target that `Db::open` refuses, or
//! no target at all; only a finished restore opens, and then with every key.
//!
//! `restore_until` stops the restore at its N-th stop point and returns, as
//! a killed process would: no cleanup, files as written so far. The stop
//! points are: for an absent target, after the sibling directory is created
//! and after it is renamed to the target; for an existing empty target,
//! once the marker file exists; then the start of the copy, half of each
//! file (written, not synced), each whole file, and the directory sync.
//! This models a process kill, not a power loss: page-cache contents
//! survive it, so the syncs are not tested here.

use lsm::backup::{backup, read_manifest, restore, restore_racing, restore_until, BackupFile};
use lsm::db::{Db, Options, RESTORE_MARKER};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

fn opts() -> Options {
    Options::small_for_tests()
}

/// Names and sizes in `dir`; `None` when it does not exist.
fn listing(dir: &Path) -> Option<BTreeMap<String, u64>> {
    let rd = fs::read_dir(dir).ok()?;
    Some(
        rd.map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                e.metadata().unwrap().len(),
            )
        })
        .collect(),
    )
}

fn sibling(dest: &Path) -> PathBuf {
    dest.with_file_name(format!(
        ".{}.restoring",
        dest.file_name().unwrap().to_string_lossy()
    ))
}

/// `Db::open` refuses `dest` for the unfinished restore, naming it, and
/// leaves it as it was.
fn refuses(dest: &Path, stop: usize) {
    let before = listing(dest);
    for attempt in 0..2 {
        match Db::open(dest, opts()) {
            Ok(_) => panic!(
                "stop {stop} (attempt {attempt}): a stopped restore opened; files {before:?}"
            ),
            Err(e) => {
                let e = e.to_string();
                assert!(
                    e.contains("did not finish")
                        && e.contains(RESTORE_MARKER)
                        && e.contains(&dest.display().to_string()),
                    "stop {stop}: refused, but not for the restore: {e}"
                );
            }
        }
        assert_eq!(listing(dest), before, "stop {stop}: open changed it");
    }
}

/// What the target holds at copy stop `j` (0 is half of the first file):
/// the files begun so far, the last one cut at half when `j` is even.
fn check_copy_stop(dest: &Path, files: &[BackupFile], j: usize, stop: usize) {
    let got = listing(dest).unwrap();
    let begun = (j / 2 + 1).min(files.len());
    let want: Vec<&str> = files[..begun].iter().map(|f| f.name.as_str()).collect();
    let mut names: Vec<&str> = got
        .keys()
        .map(String::as_str)
        .filter(|n| *n != RESTORE_MARKER)
        .collect();
    names.sort();
    let mut want_sorted = want.clone();
    want_sorted.sort();
    assert_eq!(names, want_sorted, "stop {stop}: files in the target");
    for (i, f) in files[..begun].iter().enumerate() {
        let len = got[&f.name];
        if j.is_multiple_of(2) && i == begun - 1 && j < 2 * files.len() {
            assert!(
                len < f.bytes || f.bytes < 2,
                "stop {stop}: {} not cut",
                f.name
            );
        } else {
            assert_eq!(len, f.bytes, "stop {stop}: {} not whole", f.name);
        }
    }
}

/// Keys and values, in order.
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

fn backup_of(dir: &Path, total: u32) -> (PathBuf, Pairs) {
    let expected: Pairs = (0..total)
        .map(|i| {
            (
                format!("key{i:08}").into_bytes(),
                format!("value-{i}-{}", "y".repeat(300)).into_bytes(),
            )
        })
        .collect();
    let out = dir.join("backup");
    let db = Db::open(dir.join("db"), opts()).unwrap();
    for (k, v) in &expected {
        db.put(k, v).unwrap();
    }
    backup(&db, &out, 2).unwrap();
    (out, expected)
}

/// Stop the restore at every stop point in turn, into an absent target
/// (`existing == false`) or an existing empty one.
fn every_stop(existing: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (out, expected) = backup_of(dir.path(), 6_000);
    let files = read_manifest(&out).unwrap().files;
    let tables = files.iter().filter(|f| f.name.ends_with(".sst")).count();
    assert!(tables >= 4, "want several tables, got {tables}");
    // Stop points before the copy's start point.
    let marking = if existing { 1 } else { 2 };

    let mut stopped = 0usize;
    for stop in 0.. {
        let dest = dir
            .path()
            .join(format!("t-{}-{stop}", if existing { "e" } else { "a" }));
        if existing {
            fs::create_dir(&dest).unwrap();
        }
        let finished = restore_until(&out, &dest, stop).unwrap();
        if finished.is_some() {
            assert!(!dest.join(RESTORE_MARKER).exists());
            assert!(!sibling(&dest).exists());
            let db = Db::open(&dest, opts()).unwrap();
            for (k, v) in &expected {
                assert_eq!(db.get(k).unwrap().as_ref(), Some(v), "finished restore");
            }
            break;
        }
        stopped += 1;
        if !existing && stop == 0 {
            // Killed before the rename: no target, and the sibling makes
            // the next restore refuse, by name, without creating one.
            assert_eq!(listing(&dest), None, "stop 0: target exists");
            assert!(sibling(&dest).exists(), "stop 0: no sibling");
            let e = restore(&out, &dest, 1).unwrap_err().to_string();
            assert!(
                e.contains(&sibling(&dest).display().to_string())
                    && e.contains("left by an interrupted restore"),
                "stop 0: {e}"
            );
            assert_eq!(listing(&dest), None, "stop 0: the retry created it");
            continue;
        }
        let got =
            listing(&dest).unwrap_or_else(|| panic!("stop {stop}: target absent after the rename"));
        assert!(
            got.contains_key(RESTORE_MARKER),
            "stop {stop}: target exists without the marker: {got:?}"
        );
        assert!(!sibling(&dest).exists(), "stop {stop}: sibling left");
        if stop <= marking {
            assert_eq!(got.len(), 1, "stop {stop}: more than the marker: {got:?}");
            // In place, the first stop comes right after the marker is
            // created and before anything is written to it.
            let empty = existing && stop == 0;
            assert_eq!(
                got[RESTORE_MARKER] == 0,
                empty,
                "stop {stop}: marker size {got:?}"
            );
        } else if stop - marking - 1 < 2 * files.len() {
            check_copy_stop(&dest, &files, stop - marking - 1, stop);
        } else {
            // The directory sync: every file whole.
            check_copy_stop(&dest, &files, 2 * files.len() - 1, stop);
        }
        refuses(&dest, stop);
    }
    // Marking, the start, half and whole of each file, the directory sync.
    assert_eq!(
        stopped,
        marking + 1 + 2 * files.len() + 1,
        "{stopped} stop points for {} files",
        files.len()
    );
}

#[test]
fn a_restore_stopped_at_any_step_into_an_absent_target_never_opens() {
    every_stop(false);
}

#[test]
fn a_restore_stopped_at_any_step_into_an_empty_directory_never_opens() {
    every_stop(true);
}

fn small_backup(dir: &Path) -> PathBuf {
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
    let dest = dir.path().join("target");
    // What a kill between creating the marked sibling and renaming it leaves.
    fs::create_dir(sibling(&dest)).unwrap();
    fs::write(sibling(&dest).join(RESTORE_MARKER), b"x").unwrap();
    let e = restore(&out, &dest, 1).unwrap_err().to_string();
    assert!(
        e.contains(".target.restoring") && e.contains("left by an interrupted restore"),
        "{e}"
    );
    assert!(!dest.exists());
}

#[cfg(unix)]
fn mode(p: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(p).unwrap().permissions().mode() & 0o7777
}

#[test]
fn restore_into_an_existing_empty_directory_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let out = small_backup(dir.path());
    let dest = dir.path().join("target");
    fs::create_dir(&dest).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dest, fs::Permissions::from_mode(0o700)).unwrap();
    }
    restore(&out, &dest, 2).unwrap();
    #[cfg(unix)]
    assert_eq!(mode(&dest), 0o700, "the directory's mode changed");
    assert!(!dest.join(RESTORE_MARKER).exists());
    assert!(!sibling(&dest).exists());
    let db = Db::open(&dest, opts()).unwrap();
    assert_eq!(db.get(b"k00499").unwrap().as_deref(), Some(&b"v"[..]));
}

#[test]
fn a_non_empty_target_is_refused_and_left_as_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let out = small_backup(dir.path());
    let dest = dir.path().join("target");
    fs::create_dir(&dest).unwrap();
    fs::write(dest.join("mine"), b"keep").unwrap();
    let e = restore(&out, &dest, 1).unwrap_err().to_string();
    assert!(e.contains("is not empty"), "{e}");
    assert_eq!(fs::read(dest.join("mine")).unwrap(), b"keep");
    assert_eq!(listing(&dest).unwrap().len(), 1);
    assert!(!sibling(&dest).exists());
}

#[test]
fn a_target_created_before_the_rename_fails_by_name_and_leaves_no_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let out = small_backup(dir.path());
    let dest = dir.path().join("target");
    // Another process creates the target, not empty, after the check.
    let e = restore_racing(&out, &dest, &|| {
        fs::create_dir(&dest).unwrap();
        fs::write(dest.join("theirs"), b"x").unwrap();
    })
    .unwrap_err()
    .to_string();
    assert!(
        e.contains("rename")
            && e.contains(&sibling(&dest).display().to_string())
            && e.contains(&dest.display().to_string()),
        "{e}"
    );
    assert!(
        !sibling(&dest).exists(),
        "a failed restore left its sibling"
    );
    assert_eq!(fs::read(dest.join("theirs")).unwrap(), b"x");
    assert_eq!(listing(&dest).unwrap().len(), 1);
    // The retry is refused for what is there, not for a kill.
    let e = restore(&out, &dest, 1).unwrap_err().to_string();
    assert!(e.contains("is not empty"), "{e}");
}

#[test]
fn files_written_into_an_empty_target_after_the_check_fail_it_and_stay() {
    let dir = tempfile::tempdir().unwrap();
    let out = small_backup(dir.path());
    let dest = dir.path().join("target");
    fs::create_dir(&dest).unwrap();
    let e = restore_racing(&out, &dest, &|| {
        fs::write(dest.join("theirs"), b"x").unwrap();
    })
    .unwrap_err()
    .to_string();
    assert!(e.contains("nothing was restored"), "{e}");
    assert_eq!(fs::read(dest.join("theirs")).unwrap(), b"x");
    assert_eq!(listing(&dest).unwrap().len(), 1, "the marker was left");
}

#[test]
fn a_marker_another_restore_wrote_after_the_check_fails_this_one_and_stays() {
    let dir = tempfile::tempdir().unwrap();
    let out = small_backup(dir.path());
    let dest = dir.path().join("target");
    fs::create_dir(&dest).unwrap();
    // A second restore marks the same empty target between this one's
    // check and its marker: this one must not take that marker over.
    let e = restore_racing(&out, &dest, &|| {
        fs::write(dest.join(RESTORE_MARKER), b"theirs").unwrap();
    })
    .unwrap_err()
    .to_string();
    assert!(
        e.contains(&dest.join(RESTORE_MARKER).display().to_string()),
        "{e}"
    );
    assert_eq!(fs::read(dest.join(RESTORE_MARKER)).unwrap(), b"theirs");
    assert_eq!(listing(&dest).unwrap().len(), 1);
}

#[test]
fn a_plain_file_target_is_refused_as_not_a_directory() {
    let dir = tempfile::tempdir().unwrap();
    let out = small_backup(dir.path());
    let dest = dir.path().join("target");
    fs::write(&dest, b"mine").unwrap();
    let e = restore(&out, &dest, 1).unwrap_err().to_string();
    assert!(e.contains("is not a directory"), "{e}");
    assert_eq!(fs::read(&dest).unwrap(), b"mine");
    assert!(!sibling(&dest).exists());
}

#[cfg(unix)]
#[test]
fn a_symlink_target_is_followed_and_a_dangling_one_refused() {
    let dir = tempfile::tempdir().unwrap();
    let out = small_backup(dir.path());
    let real = dir.path().join("real");
    fs::create_dir(&real).unwrap();
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    restore(&out, &link, 1).unwrap();
    assert!(fs::symlink_metadata(&link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert!(!sibling(&link).exists());
    let db = Db::open(&real, opts()).unwrap();
    assert_eq!(db.get(b"k00499").unwrap().as_deref(), Some(&b"v"[..]));

    let dangling = dir.path().join("dangling");
    std::os::unix::fs::symlink(dir.path().join("nowhere"), &dangling).unwrap();
    let e = restore(&out, &dangling, 1).unwrap_err().to_string();
    assert!(e.contains("is a symlink that does not resolve"), "{e}");
    assert!(e.contains("os error 2"), "not ENOENT: {e}");
    assert!(!sibling(&dangling).exists());
    assert!(!dir.path().join("nowhere").exists());

    // A loop is refused too, with its own reason.
    let (x, y) = (dir.path().join("loop-x"), dir.path().join("loop-y"));
    std::os::unix::fs::symlink(&y, &x).unwrap();
    std::os::unix::fs::symlink(&x, &y).unwrap();
    let e = restore(&out, &x, 1).unwrap_err().to_string();
    assert!(e.contains("is a symlink that does not resolve"), "{e}");
    assert!(!e.contains("os error 2"), "a loop reported as missing: {e}");
    assert!(!sibling(&x).exists());
}
