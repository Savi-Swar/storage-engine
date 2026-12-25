//! A `write_batch` is all-or-nothing against a torn log write.
//!
//! Power loss, a disk that fills part way, or on Linux a process killed
//! inside a `write(2)` can leave any prefix of the log, including one that
//! ends between two records of the same batch, where every record in the
//! file is whole.
//! Until the batch flag (`src/wal.rs`) recovery replayed those records and
//! part of a batch came back.
//!
//! The tests copy a live database's directory, cut its log at a byte offset
//! and open the copy.

use lsm::wal::read_wal;
use lsm::{Db, Options, SyncPolicy, WriteOp};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

fn copy_dir(from: &Path, to: &Path) {
    for e in std::fs::read_dir(from).unwrap() {
        let p = e.unwrap().path();
        if p.is_file() {
            std::fs::copy(&p, to.join(p.file_name().unwrap())).unwrap();
        }
    }
}

/// The directory's one log file.
fn log_of(dir: &Path) -> PathBuf {
    let logs: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .collect();
    assert_eq!(logs.len(), 1, "{logs:?}");
    logs.into_iter().next().unwrap()
}

fn log_len(dir: &Path) -> usize {
    std::fs::metadata(log_of(dir)).unwrap().len() as usize
}

/// A copy of `src` whose log holds its first `cut` bytes, opened.
fn open_cut(src: &Path, cut: usize) -> (tempfile::TempDir, Db) {
    let t = tempfile::tempdir().unwrap();
    copy_dir(src, t.path());
    let log = log_of(t.path());
    let data = std::fs::read(&log).unwrap();
    std::fs::write(&log, &data[..cut]).unwrap();
    let db = Db::open(t.path(), Options::default()).unwrap();
    (t, db)
}

fn get(db: &Db, k: &[u8]) -> Option<Vec<u8>> {
    db.get(k).unwrap()
}

#[test]
fn a_log_cut_at_every_byte_of_a_batch_is_all_or_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::default()).unwrap();
    assert_eq!(log_len(dir.path()), 0);
    db.put(b"x", b"old").unwrap();
    let after_x = log_len(dir.path());
    db.write_batch(vec![
        WriteOp::Put(b"a".to_vec(), b"1".to_vec()),
        WriteOp::Put(b"b".to_vec(), b"22".to_vec()),
        WriteOp::Delete(b"x".to_vec()),
        WriteOp::Put(b"c".to_vec(), vec![7u8; 300]),
        WriteOp::Put(b"d".to_vec(), b"4".to_vec()),
    ])
    .unwrap();
    let after_batch = log_len(dir.path());
    db.put(b"y", b"after").unwrap();
    let end = log_len(dir.path());
    assert!(0 < after_x && after_x < after_batch && after_batch < end);
    // Five records: the cuts inside the batch are most of the log.
    assert!(after_batch - after_x > 380);

    let (mut none, mut all) = (0, 0);
    for cut in 0..=end {
        let (_t, d) = open_cut(dir.path(), cut);
        let state = (
            get(&d, b"x"),
            get(&d, b"a"),
            get(&d, b"b"),
            get(&d, b"c").map(|v| v.len()),
            get(&d, b"d"),
            get(&d, b"y"),
        );
        let old = Some(b"old".to_vec());
        let whole_batch = (
            None,
            Some(b"1".to_vec()),
            Some(b"22".to_vec()),
            Some(300),
            Some(b"4".to_vec()),
        );
        let want = if cut < after_x {
            (None, None, None, None, None, None)
        } else if cut < after_batch {
            // Inside the batch, at any byte: none of it, and x as it was.
            none += 1;
            (old, None, None, None, None, None)
        } else {
            all += 1;
            let y = (cut == end).then(|| b"after".to_vec());
            let (x, a, b, c, dd) = whole_batch;
            (x, a, b, c, dd, y)
        };
        assert_eq!(state, want, "log cut at {cut} of {end}");
    }
    assert_eq!(none, after_batch - after_x);
    assert_eq!(all, end - after_batch + 1);
}

#[test]
fn a_cut_log_can_be_written_to_and_reopened() {
    // The batch a cut dropped stays dropped: its sequence numbers are used
    // again by later writes, and a second recovery agrees with the first.
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::default()).unwrap();
    db.put(b"k", b"v0").unwrap();
    let after_k = log_len(dir.path());
    db.write_batch(vec![
        WriteOp::Put(b"k".to_vec(), b"v1".to_vec()),
        WriteOp::Put(b"m".to_vec(), b"m1".to_vec()),
        WriteOp::Put(b"n".to_vec(), b"n1".to_vec()),
    ])
    .unwrap();
    let after_batch = log_len(dir.path());
    // Between the batch's second and third record: two whole records, the
    // third missing. Found by reading the log up to each length.
    let cut = (after_k + 1..after_batch)
        .rev()
        .find(|c| {
            let t = tempfile::tempdir().unwrap();
            let p = t.path().join("000001.log");
            std::fs::write(&p, &std::fs::read(log_of(dir.path())).unwrap()[..*c]).unwrap();
            read_wal(&p).unwrap().dropped_from_open_batch == 2
        })
        .unwrap();
    let (t, d) = open_cut(dir.path(), cut);
    assert_eq!(get(&d, b"k"), Some(b"v0".to_vec()));
    assert_eq!(get(&d, b"m"), None);
    d.write_batch(vec![
        WriteOp::Put(b"m".to_vec(), b"m2".to_vec()),
        WriteOp::Delete(b"k".to_vec()),
    ])
    .unwrap();
    d.put(b"n", b"n2").unwrap();
    drop(d);
    let d = Db::open(t.path(), Options::default()).unwrap();
    assert_eq!(get(&d, b"k"), None);
    assert_eq!(get(&d, b"m"), Some(b"m2".to_vec()));
    assert_eq!(get(&d, b"n"), Some(b"n2".to_vec()));
}

#[test]
fn concurrent_batches_in_one_commit_group_each_come_back_whole() {
    // Writers that queue up together are written to the log in one
    // `write(2)`: several batches side by side. Each must be all-or-nothing
    // on its own, wherever the log is cut.
    const THREADS: usize = 8;
    const BATCHES: usize = 12;
    const KEYS: usize = 3;
    // A synced write holds the writer through its sync, so the others queue
    // behind it and are committed as a group. Try again when every write
    // of a round went alone. Where no group ever forms (one CPU and a file
    // system whose sync costs nothing), the last round is checked as it
    // is: `db::wal_failure_tests` holds the writer to make one group on
    // any machine, so this test need not fail there.
    let mut found = None;
    for round in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            sync: SyncPolicy::Always,
            ..Options::default()
        };
        let db = std::sync::Arc::new(Db::open(dir.path(), opts).unwrap());
        let start = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let hs: Vec<_> = (0..THREADS)
            .map(|t| {
                let (db, start) = (db.clone(), start.clone());
                std::thread::spawn(move || {
                    start.wait();
                    for b in 0..BATCHES {
                        let ops = (0..KEYS)
                            .map(|k| {
                                let key = format!("t{t:02}/b{b:02}/k{k}");
                                WriteOp::Put(key.into_bytes(), vec![b'v'; 9])
                            })
                            .collect();
                        db.write_batch(ops).unwrap();
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        let groups = db.stats().group_commits as usize;
        if groups < THREADS * BATCHES || round == 19 {
            found = Some((dir, db));
            break;
        }
    }
    let (dir, _db) = found.unwrap();
    let data = std::fs::read(log_of(dir.path())).unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let p = scratch.path().join("000001.log");
    let mut partial_before_fix = 0;
    let mut sizes = std::collections::BTreeSet::new();
    for cut in 0..=data.len() {
        std::fs::write(&p, &data[..cut]).unwrap();
        let r = read_wal(&p).unwrap();
        let mut per_batch: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        for rec in &r.records {
            let batch = rec.key[..rec.key.len() - 3].to_vec();
            *per_batch.entry(batch).or_default() += 1;
        }
        for (batch, n) in &per_batch {
            assert_eq!(
                *n,
                KEYS,
                "log cut at {cut}: {n} of {KEYS} keys of {}",
                String::from_utf8_lossy(batch)
            );
        }
        if r.dropped_from_open_batch > 0 {
            partial_before_fix += 1;
        }
        sizes.insert(per_batch.len());
    }
    // Every count of whole batches from none to all was seen, and most
    // cuts fell inside a batch.
    assert_eq!(sizes.len(), THREADS * BATCHES + 1);
    assert!(
        partial_before_fix > data.len() / 2,
        "{partial_before_fix} of {}",
        data.len()
    );

    // End to end at a spread of cuts: the opened database holds whole
    // batches only.
    for cut in (0..=data.len()).step_by(data.len() / 40) {
        let (_t, d) = open_cut(dir.path(), cut);
        let mut per_batch: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        for kv in d.scan(None, None).unwrap() {
            let (k, _) = kv.unwrap();
            *per_batch.entry(k[..k.len() - 3].to_vec()).or_default() += 1;
        }
        assert!(
            per_batch.values().all(|n| *n == KEYS),
            "log cut at {cut}: {per_batch:?}"
        );
    }
}
