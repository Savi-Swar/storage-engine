//! Crash recovery: a child process writes keys 0, 1, 2, ... as fast as it can
//! with tiny memtables (so flushes and compactions are in flight), the parent
//! SIGKILLs it at a random moment, reopens the directory and checks that the
//! recovered keys are exactly a prefix 0..k with correct values, and that k
//! is at least the count the child had acknowledged (it reports progress in
//! a side file after every 500 puts). Repeated several rounds on the same
//! directory.

use lsm::{Db, Options};
use std::process::{Command, Stdio};
use std::time::Duration;

const ENV: &str = "LSM_CRASH_CHILD_DIR";

fn value(i: u64) -> Vec<u8> {
    format!("v{i}-{}", "y".repeat((i % 97) as usize)).into_bytes()
}

fn key(i: u64) -> Vec<u8> {
    format!("{i:012}").into_bytes()
}

fn opts() -> Options {
    Options {
        memtable_size: 32 << 10,
        level_base_size: 128 << 10,
        target_file_size: 32 << 10,
        block_size: 1024,
        ..Options::default()
    }
}

/// Entry point for the child process. A no-op unless the env var is set.
#[test]
fn crash_child() {
    let Ok(dir) = std::env::var(ENV) else { return };
    let db = Db::open(&dir, opts()).unwrap();
    // Keys recovered so far form a prefix, so the count is the next key.
    let mut next = db.scan(None, None).unwrap().count() as u64;
    let progress = std::path::Path::new(&dir).join("progress");
    loop {
        db.put(&key(next), &value(next)).unwrap();
        next += 1;
        if next.is_multiple_of(500) {
            // Every key below `next` has been acknowledged by put().
            std::fs::write(&progress, next.to_string()).unwrap();
        }
    }
}

fn read_progress(dir: &std::path::Path) -> u64 {
    std::fs::read_to_string(dir.join("progress"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

fn verify(dir: &std::path::Path) -> u64 {
    let db = Db::open(dir, opts()).unwrap();
    let mut expect = 0u64;
    for r in db.scan(None, None).unwrap() {
        let (k, v) = r.unwrap();
        assert_eq!(
            k,
            key(expect),
            "recovered keys are not a prefix at {expect}"
        );
        assert_eq!(v, value(expect), "wrong value for key {expect}");
        expect += 1;
    }
    // Point reads agree with the scan at both edges.
    if expect > 0 {
        assert_eq!(db.get(&key(expect - 1)).unwrap(), Some(value(expect - 1)));
        assert_eq!(db.get(&key(0)).unwrap(), Some(value(0)));
    }
    assert_eq!(db.get(&key(expect)).unwrap(), None);
    db.close().unwrap();
    expect
}

#[test]
fn kill_mid_write_reopen_verify() {
    let dir = tempfile::tempdir().unwrap();
    let exe = std::env::current_exe().unwrap();
    let mut recovered_prev = 0u64;
    let mut total_flushes = 0u64;
    for round in 0..6 {
        let mut child = Command::new(&exe)
            .args(["--exact", "crash_child", "--nocapture"])
            .env(ENV, dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        // Wait until the child has acknowledged at least 1500 more keys
        // (so flushes are in flight), then kill it at a pseudo-random moment.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while read_progress(dir.path()) < recovered_prev + 1500 {
            assert!(
                std::time::Instant::now() < deadline,
                "round {round}: child made no progress in 60 s"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        let ms = (round * 97 + 31) % 300;
        std::thread::sleep(Duration::from_millis(ms as u64));
        let acked = read_progress(dir.path());
        child.kill().unwrap();
        child.wait().unwrap();

        let recovered = verify(dir.path());
        assert!(
            recovered >= acked,
            "round {round}: lost acknowledged keys: recovered {recovered} < acked {acked}"
        );
        recovered_prev = recovered;
        // Some of the data must have gone through the flush/compaction path,
        // not only the WAL, or the test is not testing what it claims.
        let files = std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "sst")
            })
            .count();
        total_flushes += files as u64;
        eprintln!("round {round}: killed {ms} ms after progress check, acked >= {acked}, recovered {recovered} keys, {files} tables on disk");
    }
    assert!(
        total_flushes > 0,
        "no SSTables were ever written during the crash rounds"
    );
}

/// A crash in the middle of writing a new manifest leaves a torn
/// MANIFEST.tmp beside the last complete MANIFEST (the new one is written
/// to MANIFEST.tmp, fsynced, renamed over MANIFEST, and the directory
/// fsynced). Reopening must use the complete one and drop the torn one.
/// This pins existing behaviour (it passes before the one-write change
/// too): `Db::open` writes a fresh manifest through MANIFEST.tmp, which
/// replaces a torn one even without the explicit removal.
#[test]
fn a_torn_manifest_tmp_from_a_crash_is_ignored() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), opts()).unwrap();
        for i in 0..2000 {
            db.put(&key(i), &value(i)).unwrap();
        }
        db.flush().unwrap();
        db.compact_all().unwrap();
        db.close().unwrap();
    }
    let manifest = std::fs::read(dir.path().join("MANIFEST")).unwrap();
    // The new manifest, cut off partway: what a kill during the write leaves.
    std::fs::write(
        dir.path().join("MANIFEST.tmp"),
        &manifest[..manifest.len() / 2],
    )
    .unwrap();
    let db = Db::open(dir.path(), opts()).unwrap();
    for i in 0..2000 {
        assert_eq!(db.get(&key(i)).unwrap(), Some(value(i)), "key {i}");
    }
    assert!(!dir.path().join("MANIFEST.tmp").exists());
}
