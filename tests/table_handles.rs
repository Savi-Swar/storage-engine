//! A table deleted by compaction is released: its descriptor, its disk
//! space, its index and its filter. And not before its last reader is done.
//!
//! The rule under test: every version that holds a table shares one owner of
//! the file (`LiveFile`). While any version, iterator, checkpoint or running
//! compaction holds that owner, the file is neither unlinked nor evicted
//! from the table cache; when the last one lets go, both happen.
//!
//! Descriptor counts and limits belong to the whole process, so those tests
//! run in a child process of their own (this test binary, one test).

use lsm::{Db, Options};
use std::path::Path;
use std::process::{Command, Output};
use std::time::{Duration, Instant};

const ENV: &str = "LSM_TABLE_HANDLES_DIR";

fn key(i: u64) -> Vec<u8> {
    format!("{i:08}").into_bytes()
}

fn value(i: u64, round: u64) -> Vec<u8> {
    format!("{round}-{i}-{}", "v".repeat(80)).into_bytes()
}

/// Tiny tables, and room in the table cache for all of them.
fn small() -> Options {
    Options {
        max_open_files: 1000,
        ..Options::small_for_tests()
    }
}

/// `n` keys written `rounds` times over, in an order that makes tables
/// overlap.
fn overwrite(db: &Db, n: u64, rounds: std::ops::Range<u64>) {
    for r in rounds {
        for i in 0..n {
            let i = i * 7919 % n;
            db.put(&key(i), &value(i, r)).unwrap();
        }
    }
}

fn check(db: &Db, n: u64, round: u64) {
    let mut rows = 0;
    for (i, kv) in db.scan(None, None).unwrap().enumerate() {
        let (k, v) = kv.unwrap();
        assert_eq!((k, v), (key(i as u64), value(i as u64, round)));
        rows += 1;
    }
    assert_eq!(rows, n);
}

fn live_tables(db: &Db) -> usize {
    db.stats().levels.iter().map(|l| l.0).sum()
}

fn open_tables(db: &Db) -> usize {
    db.table_cache_stats().entries.iter().sum()
}

/// Descriptors of this process on regular files that have no name any more.
fn deleted_but_open() -> usize {
    (3..4096)
        .filter(|&fd| unsafe {
            let mut s: libc::stat = std::mem::zeroed();
            libc::fstat(fd, &mut s) == 0
                && s.st_mode & libc::S_IFMT == libc::S_IFREG
                && s.st_nlink == 0
        })
        .count()
}

/// Wait for `what` to become true: a compaction thread lets go of its
/// inputs a moment after it has installed its outputs.
fn soon(what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(20), "never: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn limit_descriptors(n: u64) {
    let l = libc::rlimit {
        rlim_cur: n as libc::rlim_t,
        rlim_max: n as libc::rlim_t,
    };
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &l) }, 0);
}

/// Run test `name` of this binary alone in a child, with a directory.
fn child(name: &str, dir: &Path) -> Output {
    Command::new(std::env::current_exe().unwrap())
        .args([name, "--exact", "--nocapture", "--test-threads", "1"])
        .env(ENV, dir)
        .output()
        .unwrap()
}

fn passes(name: &str) {
    let dir = tempfile::tempdir().unwrap();
    let o = child(name, dir.path());
    assert!(
        o.status.success(),
        "{name}: {}\n{}{}",
        o.status,
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
}

const N: u64 = 4_000;

#[test]
fn child_settles() {
    let Ok(dir) = std::env::var(ENV) else { return };
    let db = Db::open(&dir, small()).unwrap();
    overwrite(&db, N, 0..1);
    // A reader that starts here and is still open while its tables go.
    let mut old = db.scan(None, None).unwrap();
    assert_eq!(old.next().unwrap().unwrap(), (key(0), value(0, 0)));
    overwrite(&db, N, 1..12);
    db.compact_all().unwrap();
    let s = db.stats();
    assert!(s.compactions > 20, "{s:?}");
    for (i, kv) in old.by_ref().enumerate() {
        let i = i as u64 + 1;
        assert_eq!(kv.unwrap(), (key(i), value(i, 0)));
    }
    drop(old);
    soon("no deleted file is open", || deleted_but_open() == 0);
    assert!(
        open_tables(&db) <= live_tables(&db),
        "{} handles for {} tables",
        open_tables(&db),
        live_tables(&db)
    );
    check(&db, N, 11);
    // Every live table is open now, so the count above can see a handle.
    assert!(open_tables(&db) > 0);
}

#[test]
fn no_deleted_table_stays_open_once_compaction_settles() {
    passes("child_settles");
}

/// The last level has nothing below it, so a compaction of deletes into it
/// writes no table: it only takes files away.
#[test]
fn child_empty_output() {
    let Ok(dir) = std::env::var(ENV) else { return };
    let o = Options {
        num_levels: 2,
        ..small()
    };
    let db = Db::open(&dir, o).unwrap();
    overwrite(&db, N, 0..1);
    db.flush().unwrap();
    db.compact_all().unwrap();
    assert!(live_tables(&db) > 0);
    for i in 0..N {
        db.delete(&key(i)).unwrap();
    }
    // `compact_all` may leave a few tables in L0, by timing.
    db.compact_l0().unwrap();
    assert_eq!(live_tables(&db), 0, "{:?}", db.stats().levels);
    soon("no file is left", || tables_on_disk(Path::new(&dir)) == 0);
    soon("no deleted file is open", || deleted_but_open() == 0);
}

#[test]
fn a_compaction_that_writes_nothing_still_deletes_its_inputs() {
    passes("child_empty_output");
}

#[test]
fn child_low_limit() {
    let Ok(dir) = std::env::var(ENV) else { return };
    limit_descriptors(128);
    let db = Db::open(&dir, small()).unwrap();
    overwrite(&db, N, 0..30);
    db.compact_all().unwrap();
    check(&db, N, 29);
    let s = db.stats();
    assert!(
        s.flushes > 3 * 128,
        "far more tables than descriptors: {s:?}"
    );
}

#[test]
fn a_fill_passes_with_far_fewer_descriptors_than_tables() {
    passes("child_low_limit");
}

/// Four shards in one process, as a node hosts them: each engine has its
/// own table cache, and they share the process's descriptors. Split the way
/// a node splits them, so they start out sharing hard-linked tables.
#[test]
fn child_shards() {
    let Ok(dir) = std::env::var(ENV) else { return };
    let dir = Path::new(&dir);
    limit_descriptors(256);
    let mut shards = vec![Db::open(dir.join("shard-0"), small()).unwrap()];
    overwrite(&shards[0], N, 0..1);
    for s in (1..4).rev() {
        let d = dir.join(format!("shard-{s}"));
        shards[0].split(&key(N / 4 * s), &d).unwrap();
        shards.push(Db::open(&d, small()).unwrap());
    }
    shards[1..].reverse();
    for r in 1..40 {
        for i in 0..N {
            let i = i * 7919 % N;
            shards[(i / (N / 4)) as usize]
                .put(&key(i), &value(i, r))
                .unwrap();
        }
    }
    for (s, db) in shards.iter().enumerate() {
        db.compact_all().unwrap();
        let rows: Vec<_> = db.scan(None, None).unwrap().map(|r| r.unwrap()).collect();
        let lo = N / 4 * s as u64;
        let want: Vec<_> = (lo..lo + N / 4).map(|i| (key(i), value(i, 39))).collect();
        assert!(rows == want, "shard {s}");
    }
    soon("no shard holds a deleted file", || deleted_but_open() == 0);
}

#[test]
fn four_shards_share_a_low_descriptor_limit() {
    passes("child_shards");
}

const FILES: u64 = 64;
const PER: u64 = 50;

/// `FILES` tables side by side in L1, then the options that make the next
/// `compact_all` move each of them down unchanged.
fn tables_in_l1(dir: &Path, max_open_files: usize) -> Db {
    let o = |base| Options {
        level_base_size: base,
        num_levels: 3,
        disable_auto_compaction: true,
        max_open_files,
        ..Options::small_for_tests()
    };
    let db = Db::open(dir, o(1 << 30)).unwrap();
    for f in 0..FILES {
        for i in f * PER..(f + 1) * PER {
            db.put(&key(i), &value(i, 0)).unwrap();
        }
        db.flush().unwrap();
        db.compact_all().unwrap();
    }
    assert_eq!(db.stats().levels[1].0, FILES as usize);
    drop(db);
    Db::open(dir, o(1)).unwrap()
}

/// Move every table to L2, then rewrite them all there.
fn move_then_merge(db: &Db) {
    db.compact_all().unwrap();
    let s = db.stats();
    assert_eq!(s.trivial_moves, FILES, "{s:?}");
    assert_eq!(s.compaction_write_bytes, 0, "moved, not rewritten: {s:?}");
    for i in 0..FILES * PER {
        db.put(&key(i), &value(i, 1)).unwrap();
    }
    db.flush().unwrap();
    db.compact_all().unwrap();
    assert!(db.stats().compaction_write_bytes > 0);
}

/// An iterator opens the tables of a level as it reaches them, so one that
/// is older than a move and a merge still needs files no version holds any
/// more. With room for few handles, none of them is in the cache by luck.
#[test]
fn an_old_iterator_reads_tables_that_were_moved_and_then_merged_away() {
    let dir = tempfile::tempdir().unwrap();
    let db = tables_in_l1(dir.path(), 1);
    let mut old = db.scan(None, None).unwrap();
    assert_eq!(old.next().unwrap().unwrap(), (key(0), value(0, 0)));
    let snap = db.snapshot();
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        for t in 0..3 {
            let (db, snap, stop) = (&db, &snap, &stop);
            s.spawn(move || {
                let mut i = t;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    i = (i * 31 + 17) % (FILES * PER);
                    assert_eq!(db.get_at(snap, &key(i)).unwrap(), Some(value(i, 0)));
                    let v = db.get(&key(i)).unwrap().unwrap();
                    assert!(v == value(i, 0) || v == value(i, 1));
                }
            });
        }
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            move_then_merge(&db);
            for (i, kv) in old.by_ref().enumerate() {
                let i = i as u64 + 1;
                assert_eq!(kv.unwrap(), (key(i), value(i, 0)));
            }
        }));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if let Err(e) = r {
            std::panic::resume_unwind(e);
        }
    });
    assert!(old.next().is_none());
    for i in 0..FILES * PER {
        assert_eq!(db.get_at(&snap, &key(i)).unwrap(), Some(value(i, 0)));
    }
}

/// A checkpoint promises that its tables stay until it is dropped.
#[test]
fn a_checkpoint_keeps_tables_that_were_moved_and_then_merged_away() {
    let (dir, dest) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let dest = dest.path().join("copy");
    let db = tables_in_l1(dir.path(), 1000);
    let c = db.checkpoint(&dest).unwrap();
    move_then_merge(&db);
    c.link_into(&dest).unwrap();
    drop(c);
    check(&Db::open(&dest, small3()).unwrap(), FILES * PER, 0);
    check(&db, FILES * PER, 1);
}

fn small3() -> Options {
    Options {
        num_levels: 3,
        ..small()
    }
}

/// Killed while an old iterator keeps moved and merged tables on disk: the
/// next open has every write and removes what no version holds.
#[test]
fn child_killed() {
    let Ok(dir) = std::env::var(ENV) else { return };
    let db = tables_in_l1(Path::new(&dir), 1000);
    let mut old = db.scan(None, None).unwrap();
    old.next().unwrap().unwrap();
    move_then_merge(&db);
    let on_disk = tables_on_disk(Path::new(&dir));
    assert!(
        on_disk >= live_tables(&db) + FILES as usize,
        "the iterator keeps its tables: {on_disk} on disk"
    );
    println!("killed here");
    unsafe { libc::raise(libc::SIGKILL) };
}

fn tables_on_disk(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter(|e| e.as_ref().unwrap().path().extension() == Some("sst".as_ref()))
        .count()
}

#[test]
fn a_crash_with_an_old_iterator_open_leaves_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let o = child("child_killed", dir.path());
    let out = String::from_utf8_lossy(&o.stdout);
    assert!(
        !o.status.success() && out.contains("killed here"),
        "{}\n{out}{}",
        o.status,
        String::from_utf8_lossy(&o.stderr)
    );
    let db = Db::open(dir.path(), small3()).unwrap();
    check(&db, FILES * PER, 1);
    assert_eq!(tables_on_disk(dir.path()), live_tables(&db));
}
