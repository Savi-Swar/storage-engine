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

// ---- Group commit under a crash ------------------------------------------
//
// 8 writer threads put concurrently, so their writes meet in group commit:
// followers park, and the leader wakes each of them (main's hand-off; the
// spin-and-broadcast variants were measured and not shipped, docs/fillbench.md).
// Each thread writes its own keys t-0, t-1, ... in order and reports, every
// 200 puts, how many put() calls have returned. After a SIGKILL every
// thread's recovered keys must be a prefix of its sequence, at least as
// long as it had reported acknowledged, with the right values.

const GC_ENV: &str = "LSM_CRASH_GROUP_CHILD_DIR";
const GC_THREADS: u64 = 8;

fn gc_key(t: u64, i: u64) -> Vec<u8> {
    format!("t{t}-{i:010}").into_bytes()
}

fn gc_progress(dir: &std::path::Path, t: u64) -> std::path::PathBuf {
    dir.join(format!("progress-{t}"))
}

/// Entry point for the child process. A no-op unless the env var is set.
#[test]
fn crash_group_child() {
    let Ok(dir) = std::env::var(GC_ENV) else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let db = std::sync::Arc::new(Db::open(&dir, opts()).unwrap());
    let puts = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut handles = Vec::new();
    for t in 0..GC_THREADS {
        let (db, dir, puts) = (db.clone(), dir.clone(), puts.clone());
        // Recovered keys of each thread form a prefix, so their count is
        // the next index.
        let mut next = db
            .scan(Some(&gc_key(t, 0)), Some(format!("t{t}.").as_bytes()))
            .unwrap()
            .count() as u64;
        handles.push(std::thread::spawn(move || loop {
            db.put(&gc_key(t, next), &value(next)).unwrap();
            next += 1;
            let n = puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if next.is_multiple_of(200) {
                std::fs::write(gc_progress(&dir, t), next.to_string()).unwrap();
                // Group commits and puts in this process, read in that
                // order: commits can only lag the puts counted after them.
                let commits = db.stats().group_commits;
                std::fs::write(dir.join(format!("groups-{t}")), format!("{commits} {n}")).unwrap();
            }
        }));
    }
    // The writers never stop; the parent kills this process.
    drop(handles);
    loop {
        std::thread::park();
    }
}

fn gc_read(path: &std::path::Path) -> u64 {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

/// Each thread's recovered count, checking prefix and values.
fn gc_verify(dir: &std::path::Path) -> Vec<u64> {
    let db = Db::open(dir, opts()).unwrap();
    let mut counts = Vec::new();
    for t in 0..GC_THREADS {
        let mut expect = 0u64;
        for r in db
            .scan(Some(&gc_key(t, 0)), Some(format!("t{t}.").as_bytes()))
            .unwrap()
        {
            let (k, v) = r.unwrap();
            assert_eq!(k, gc_key(t, expect), "thread {t}: not a prefix at {expect}");
            assert_eq!(v, value(expect), "thread {t}: wrong value at {expect}");
            expect += 1;
        }
        assert_eq!(db.get(&gc_key(t, expect)).unwrap(), None);
        counts.push(expect);
    }
    // Every put is one record and one sequence number, so the recovered
    // records are a WAL prefix exactly when their count is the recovered
    // last sequence: no sequence below it lost, none above it kept. Groups
    // insert outside the writer lock, several at once; what recovery
    // replays is still the log, in order.
    let total: u64 = counts.iter().sum();
    assert_eq!(
        total,
        db.visible_sequence(),
        "recovered {total} records, last sequence {}: not a WAL prefix",
        db.visible_sequence()
    );
    db.close().unwrap();
    counts
}

#[test]
fn kill_mid_group_commit_keeps_every_acknowledged_write() {
    let dir = tempfile::tempdir().unwrap();
    let exe = std::env::current_exe().unwrap();
    let mut prev = vec![0u64; GC_THREADS as usize];
    let mut grouped = false;
    for round in 0..6u64 {
        let mut child = Command::new(&exe)
            .args(["--exact", "crash_group_child", "--nocapture"])
            .env(GC_ENV, dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        // Every thread has acknowledged 600 more keys, then a pseudo-random
        // pause, so the kill lands while groups are forming and committing.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while (0..GC_THREADS).any(|t| gc_read(&gc_progress(dir.path(), t)) < prev[t as usize] + 600)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "round {round}: child made no progress in 60 s"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis((round * 37 + 11) % 120));
        let acked: Vec<u64> = (0..GC_THREADS)
            .map(|t| gc_read(&gc_progress(dir.path(), t)))
            .collect();
        let groups = std::fs::read_to_string(dir.path().join("groups-0")).unwrap_or_default();
        child.kill().unwrap();
        child.wait().unwrap();

        let recovered = gc_verify(dir.path());
        for t in 0..GC_THREADS as usize {
            assert!(
                recovered[t] >= acked[t],
                "round {round}: thread {t} lost acknowledged keys: recovered {} < acked {}",
                recovered[t],
                acked[t]
            );
        }
        let mut g = groups
            .split_whitespace()
            .map(|x| x.parse::<u64>().unwrap_or(0));
        let (commits, puts) = (g.next().unwrap_or(0), g.next().unwrap_or(0));
        // Any WAL write that carried more than one put means writers shared a group.
        if commits > 0 && commits < puts {
            grouped = true;
        }
        eprintln!("round {round}: acked {acked:?}, recovered {recovered:?}, {commits} group commits for {puts} puts");
        prev = recovered;
    }
    assert!(grouped, "the writers never shared a group commit");
}
