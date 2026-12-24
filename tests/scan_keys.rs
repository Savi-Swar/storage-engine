//! `Db::scan_keys_at` yields the keys `Db::scan_at` yields, for the same
//! snapshot and range, whatever lies under them: memtables, L0 tables and
//! levels, overwritten and deleted keys, values larger than a block (whose
//! blocks it does not read) and smaller, with and without compression,
//! under shard bounds, and on a table with a flipped bit.

use lsm::version::Bounds;
use lsm::{Compression, Db, Options, Snapshot};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

fn key(i: u64) -> Vec<u8> {
    format!("k/{i:05}").into_bytes()
}

fn keys(db: &Db, snap: &Snapshot, start: Option<&[u8]>, end: Option<&[u8]>) -> Vec<Vec<u8>> {
    db.scan_keys_at(snap, start, end)
        .unwrap()
        .map(|k| k.unwrap())
        .collect()
}

fn keys_of_scan(
    db: &Db,
    snap: &Snapshot,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> Vec<Vec<u8>> {
    db.scan_at(snap, start, end)
        .unwrap()
        .map(|kv| kv.unwrap().0)
        .collect()
}

/// Data blocks in the block cache and their bytes: with a cache that
/// evicts nothing, the blocks read since the engine was opened.
fn blocks(db: &Db) -> (usize, usize) {
    let s = db.block_cache_stats();
    (s.entries.iter().sum(), s.usage.iter().sum())
}

fn roomy() -> Options {
    Options {
        block_cache_size: 64 << 20,
        ..Options::small_for_tests()
    }
}

/// Least numbers of blocks the key scan of the random store must read and
/// must pass over (the store is the same every run; see the test's output).
const MIN_READ: usize = 100;
const MIN_SKIPPED: usize = 50;

#[test]
fn scan_keys_at_yields_the_keys_of_scan_at() {
    let mut rng = Rng(0x5eed_cafe_f00d);
    for compression in [Compression::None, Compression::Lz4] {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            compression,
            ..Options::small_for_tests()
        };
        let db = Db::open(dir.path(), opts).unwrap();
        let mut snaps = Vec::new();
        for step in 0..1_500 {
            let k = key(rng.below(400));
            match rng.below(10) {
                0 | 1 => db.delete(&k).unwrap(),
                // Larger than the 1 KiB block of these options: a block each.
                2..=4 => {
                    let len = 1_024 + rng.below(5_000) as usize;
                    db.put(&k, &vec![step as u8; len]).unwrap()
                }
                _ => {
                    let len = rng.below(200) as usize;
                    db.put(&k, &vec![step as u8; len]).unwrap()
                }
            }
            match rng.below(120) {
                0 => db.flush().unwrap(),
                1 => db.compact_all().unwrap(),
                2 | 3 => snaps.push(db.snapshot()),
                _ => {}
            }
            if step % 100 == 99 {
                snaps.push(db.snapshot());
                for snap in &snaps {
                    for _ in 0..6 {
                        let (a, b) = (key(rng.below(420)), key(rng.below(420)));
                        let (start, end) = match rng.below(4) {
                            0 => (None, None),
                            1 => (Some(a.as_slice()), None),
                            2 => (None, Some(b.as_slice())),
                            _ => (Some(a.as_slice()), Some(b.as_slice())),
                        };
                        let want: Vec<Vec<u8>> = db
                            .scan_at(snap, start, end)
                            .unwrap()
                            .map(|kv| kv.unwrap().0)
                            .collect();
                        let got: Vec<Vec<u8>> = db
                            .scan_keys_at(snap, start, end)
                            .unwrap()
                            .map(|k| k.unwrap())
                            .collect();
                        assert_eq!(got, want, "step {step}, {compression:?}");
                    }
                }
            }
        }
        // Everything on disk, and the whole range once more.
        db.compact_all().unwrap();
        let snap = db.snapshot();
        let want = keys_of_scan(&db, &snap, None, None);
        assert!(want.len() > 100);
        assert_eq!(keys(&db, &snap, None, None), want);

        // Both ways of getting a key ran: from a cold cache the key scan
        // reads the blocks of several entries and passes over the blocks
        // of one, which the scan for values then reads. The versions the
        // snapshots above hold are still in the tables.
        drop(snap);
        drop(snaps);
        db.close().unwrap();
        let db = Db::open(
            dir.path(),
            Options {
                compression,
                ..roomy()
            },
        )
        .unwrap();
        let snap = db.snapshot();
        assert_eq!(blocks(&db), (0, 0));
        assert_eq!(keys(&db, &snap, None, None), want);
        let (read, _) = blocks(&db);
        assert_eq!(keys_of_scan(&db, &snap, None, None), want);
        let (all, _) = blocks(&db);
        eprintln!("{compression:?}: key scan read {read} of {all} blocks");
        if compression == Compression::None {
            assert!(read >= MIN_READ, "{read} blocks read for their keys");
            assert!(
                all - read >= MIN_SKIPPED,
                "{} of {all} blocks not read",
                all - read
            );
        } else {
            // A compressed block is always read.
            assert_eq!(read, all);
        }
    }
}

#[test]
fn scan_keys_at_reads_no_block_that_holds_one_value() {
    let opts = || Options {
        block_cache_size: 64 << 20,
        ..Options::small_for_tests()
    };
    let read = |db: &Db| -> usize { db.block_cache_stats().usage.iter().sum() };
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), opts()).unwrap();
        for i in 0..200 {
            db.put(&key(i), &vec![i as u8; 3_000]).unwrap();
        }
        db.compact_all().unwrap();
        db.close().unwrap();
    }
    let db = Db::open(dir.path(), opts()).unwrap();
    let snap = db.snapshot();
    let keys: Vec<Vec<u8>> = db
        .scan_keys_at(&snap, Some(&key(20)), Some(&key(180)))
        .unwrap()
        .map(|k| k.unwrap())
        .collect();
    assert_eq!(keys, (20..180).map(key).collect::<Vec<_>>());
    assert_eq!(read(&db), 0, "160 keys and not one block read");
    // The control: the same range with values reads them.
    let n = db
        .scan_at(&snap, Some(&key(20)), Some(&key(180)))
        .unwrap()
        .count();
    assert_eq!(n, 160);
    assert!(read(&db) >= 160 * 3_000);
}

/// One-entry blocks under everything a scan resolves: a key whose newest
/// version is a tombstone, a key with versions in two tables, a tombstone
/// that is itself alone in a block, a large value that shares a block with
/// the small entries before it, the memtable on top, and reads at older
/// snapshots.
#[test]
fn scan_keys_at_over_one_entry_blocks_resolves_versions_and_tombstones() {
    // A memtable that holds each batch below, so that the two flushes make
    // two tables.
    let opts = Options {
        memtable_size: 8 << 20,
        ..roomy()
    };
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), opts).unwrap();
    let big = |tag: u8| vec![tag; 3_000];
    for i in 0..50 {
        db.put(&key(i), &big(1)).unwrap();
    }
    db.flush().unwrap();
    let first = db.snapshot();
    // Second table, in key order: ten large values, a block each; ten
    // tombstones and a large value in one block; a tombstone alone in the
    // table's last block.
    for i in 10..20 {
        db.put(&key(i), &big(2)).unwrap();
    }
    for i in 20..30 {
        db.delete(&key(i)).unwrap();
    }
    db.put(&key(40), &big(2)).unwrap();
    db.delete(&key(49)).unwrap();
    db.flush().unwrap();
    let second = db.snapshot();
    let tables = std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|x| x == "sst")
        })
        .count();
    assert_eq!(tables, 2);
    // And the memtable: a tombstone over a value of the first table, a new
    // key, a deleted key back.
    db.delete(&key(5)).unwrap();
    db.put(&key(60), b"small").unwrap();
    db.put(&key(25), b"back").unwrap();
    let third = db.snapshot();

    let all: Vec<u64> = (0..50).collect();
    let live = |gone: &dyn Fn(u64) -> bool, more: &[u64]| -> Vec<Vec<u8>> {
        let mut v: Vec<u64> = all.iter().copied().filter(|i| !gone(*i)).collect();
        v.extend_from_slice(more);
        v.sort();
        v.into_iter().map(key).collect()
    };
    let expect = [
        (&first, live(&|_| false, &[])),
        (&second, live(&|i| (20..30).contains(&i) || i == 49, &[])),
        (
            &third,
            live(
                &|i| (20..30).contains(&i) && i != 25 || i == 49 || i == 5,
                &[60],
            ),
        ),
    ];
    let check = |db: &Db, what: &str| {
        for (n, (snap, want)) in expect.iter().enumerate() {
            assert_eq!(&keys(db, snap, None, None), want, "{what}, snapshot {n}");
            for (a, b) in [
                (0, 15),
                (15, 45),
                (19, 21),
                (24, 26),
                (29, 30),
                (45, 70),
                (49, 50),
            ] {
                let (a, b) = (key(a), key(b));
                let got = keys(db, snap, Some(&a), Some(&b));
                assert_eq!(
                    got,
                    keys_of_scan(db, snap, Some(&a), Some(&b)),
                    "{what}, snapshot {n}"
                );
                let inside: Vec<Vec<u8>> = want
                    .iter()
                    .filter(|k| **k >= a && **k < b)
                    .cloned()
                    .collect();
                assert_eq!(got, inside, "{what}, snapshot {n}");
            }
        }
    };
    // The key scans first, on a cache with none of these blocks: they read
    // the one block of several entries (ten tombstones and a value, under
    // 4,000 bytes) and none of the sixty blocks of one large value.
    let (_, before) = blocks(&db);
    for (n, (snap, want)) in expect.iter().enumerate() {
        assert_eq!(&keys(&db, snap, None, None), want, "snapshot {n}");
    }
    let (_, after) = blocks(&db);
    assert!(
        after > before && after - before < 4_000,
        "{} bytes of blocks read by the key scans",
        after - before
    );
    check(&db, "two tables and a memtable");
    assert!(blocks(&db).1 - before > 55 * 3_000);
    // The same from one level: versions of a key now lie in neighbouring
    // one-entry blocks of a table.
    db.compact_all().unwrap();
    check(&db, "compacted");
}

#[test]
fn scan_keys_at_keeps_to_the_shard_bounds() {
    // Bounds closed at both ends, open at the end, open at the start. Each
    // on an engine of its own: compaction drops what bounds leave out, so
    // widening them later brings no key back.
    for (lo, hi) in [(Some(20), Some(70)), (Some(20), None), (None, Some(70))] {
        for flushed in [false, true] {
            let what = format!("bounds {lo:?} to {hi:?}, flushed {flushed}");
            let dir = tempfile::tempdir().unwrap();
            let db = Db::open(dir.path(), roomy()).unwrap();
            for i in 0..100 {
                // Large and small values.
                let len = if i % 3 == 0 { 3_000 } else { 30 };
                db.put(&key(i), &vec![i as u8; len]).unwrap();
            }
            if flushed {
                db.compact_all().unwrap();
            }
            db.set_bounds(Bounds {
                start: lo.map(key).unwrap_or_default(),
                end: hi.map(key).unwrap_or_default(),
            })
            .unwrap();
            let snap = db.snapshot();
            let inside: Vec<Vec<u8>> = (lo.unwrap_or(0)..hi.unwrap_or(100)).map(key).collect();
            assert_eq!(keys(&db, &snap, None, None), inside, "{what}");
            for (a, b) in [
                (0, 100),
                (0, 30),
                (30, 100),
                (25, 60),
                (0, 20),
                (70, 100),
                (19, 21),
                (69, 71),
            ] {
                let (a, b) = (key(a), key(b));
                let got = keys(&db, &snap, Some(&a), Some(&b));
                assert_eq!(got, keys_of_scan(&db, &snap, Some(&a), Some(&b)), "{what}");
                let want: Vec<Vec<u8>> = inside
                    .iter()
                    .filter(|k| **k >= a && **k < b)
                    .cloned()
                    .collect();
                assert_eq!(got, want, "{what}");
                assert_eq!(
                    keys(&db, &snap, Some(&a), None),
                    keys_of_scan(&db, &snap, Some(&a), None),
                    "{what}"
                );
                assert_eq!(
                    keys(&db, &snap, None, Some(&b)),
                    keys_of_scan(&db, &snap, None, Some(&b)),
                    "{what}"
                );
            }
        }
    }
}

/// The only `.sst` file under `dir`.
fn the_table(dir: &std::path::Path) -> std::path::PathBuf {
    let mut tables: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "sst"))
        .collect();
    assert_eq!(tables.len(), 1);
    tables.pop().unwrap()
}

#[test]
fn a_flipped_bit_that_makes_two_entries_look_like_one_is_an_error_not_a_lost_key() {
    // 4 KiB blocks, two keys of 27 bytes (35 with the engine's 8), values
    // of 2,047 and 2,010 bytes: one block of
    // (1 + 2 + 35 + 2047) + (1 + 2 + 35 + 2010) + 8 = 4,141 bytes. The
    // first value length is stored `FF 0F`. With one bit flipped it reads
    // `FF 1F`, 4,095, and 3 + 35 + 4095 + 8 is 4,141 too: by its lengths
    // the first entry fills the block.
    let opts = || Options {
        block_size: 4096,
        ..roomy()
    };
    let (a, b) = (vec![b'a'; 27], vec![b'b'; 27]);
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), opts()).unwrap();
        db.put(&a, &[0xa5; 2047]).unwrap();
        db.put(&b, &[0x5a; 2010]).unwrap();
        db.flush().unwrap();
        db.close().unwrap();
    }
    let table = the_table(dir.path());
    let mut bytes = std::fs::read(&table).unwrap();
    assert_eq!(&bytes[..3], &[35, 0xff, 0x0f]);
    assert_eq!(&bytes[3..30], a.as_slice());
    // The block's compression byte follows its 4,141 bytes.
    assert_eq!(bytes[4141], 0);
    assert_eq!(&bytes[3 + 35 + 2047..][..3], &[35, 0xda, 0x0f]);
    {
        let db = Db::open(dir.path(), opts()).unwrap();
        let snap = db.snapshot();
        assert_eq!(keys(&db, &snap, None, None), vec![a.clone(), b.clone()]);
        db.close().unwrap();
    }
    bytes[2] ^= 0x10;
    std::fs::write(&table, &bytes).unwrap();

    let db = Db::open(dir.path(), opts()).unwrap();
    let snap = db.snapshot();
    // The scan for values fails on the block's checksum.
    let with_values: Result<Vec<_>, _> = db
        .scan_at(&snap, None, None)
        .and_then(|it| it.collect::<Result<Vec<_>, _>>());
    assert!(with_values.is_err());
    // So must the scan for keys, from the start and from a seek to either
    // key: an error, not the second key alone.
    for start in [None, Some(a.as_slice()), Some(b.as_slice())] {
        let got: Result<Vec<_>, _> = db
            .scan_keys_at(&snap, start, None)
            .and_then(|it| it.collect::<Result<Vec<_>, _>>());
        let e = match got {
            Ok(keys) => panic!("{} keys and no error from {start:?}", keys.len()),
            Err(e) => e.to_string(),
        };
        assert!(e.contains("checksum"), "{e}");
    }
}

/// A stated limit of the key scan, pinned (docs/columnar.md, "Limits of
/// this scan"): one flipped bit can make a block of two entries pass for a
/// block of one when the keys are built for it. The case is the verifier's
/// probe on PR 196. Entry 1 is a 27-byte key and a 60-byte value; entry 2 is
/// a 7,707-byte key that repeats, with period 97, entry 1's bytes from the
/// second byte of its key on, followed by A3 3C 00. Flipping the top bit of
/// the block's first byte turns the first key length into the two-byte
/// varint A3 3C (7,715) and makes the value length read the key's first
/// byte, `a` (97): 3 + 7,715 + 97 + 8 is the block's 7,823 bytes, and the
/// bytes then read as the first key are entry 2's key, which is the key the
/// index has. A scan with values reads the block and reports the checksum;
/// the key scan passes over it and yields the second key alone.
///
/// If this test fails because the key scan now reports an error, the limit
/// is closed: say so in the docs and turn the last assertion round.
#[test]
fn a_flipped_bit_in_a_crafted_block_drops_its_first_key() {
    let opts = || Options {
        block_size: 4096,
        ..roomy()
    };
    // Put `a` then `l` into a fresh store, flush, close: the table's bytes.
    let build = |dir: &std::path::Path, a: &[u8], va: &[u8], l: &[u8]| {
        let db = Db::open(dir, opts()).unwrap();
        db.put(a, va).unwrap();
        db.put(l, &[]).unwrap();
        db.flush().unwrap();
        db.close().unwrap();
        let t = the_table(dir);
        (std::fs::read(&t).unwrap(), t)
    };
    let mut a = vec![b'b'; 27];
    a[0] = b'a';
    // Pass 1: learn the 8-byte trailers the engine gives the first and the
    // second put of a fresh store.
    let d1 = tempfile::tempdir().unwrap();
    let (b1, _) = build(d1.path(), &a, &[0u8; 60], &vec![b'c'; 7707]);
    assert_eq!(&b1[..2], &[35, 60]);
    let t1: Vec<u8> = b1[2 + 27..2 + 35].to_vec();
    assert_eq!(&b1[97..100], &[0xA3, 0x3C, 0x00]);
    let t2: Vec<u8> = b1[100 + 7707..100 + 7715].to_vec();
    // Pass 2: the crafted pair.
    let mut va = vec![0x11u8; 60];
    va[10..18].copy_from_slice(&t2);
    let mut p: Vec<u8> = a[1..].to_vec();
    p.extend_from_slice(&t1);
    p.extend_from_slice(&va);
    p.extend_from_slice(&[0xA3, 0x3C, 0x00]);
    assert_eq!(p.len(), 97);
    let l_internal: Vec<u8> = (0..7715).map(|i| p[i % 97]).collect();
    assert_eq!(&l_internal[7707..], t2.as_slice());
    let l = l_internal[..7707].to_vec();
    let d2 = tempfile::tempdir().unwrap();
    let (mut bytes, table) = build(d2.path(), &a, &va, &l);
    assert_eq!(&bytes[..3], &[35, 60, b'a']);
    assert_eq!(&bytes[100..100 + 7715], l_internal.as_slice());
    assert_eq!(
        bytes[7823], 0,
        "the compression byte after a 7,823-byte block"
    );
    {
        let db = Db::open(d2.path(), opts()).unwrap();
        let snap = db.snapshot();
        assert_eq!(keys(&db, &snap, None, None), vec![a.clone(), l.clone()]);
        assert_eq!(
            keys_of_scan(&db, &snap, None, None),
            vec![a.clone(), l.clone()]
        );
        db.close().unwrap();
    }

    bytes[0] ^= 0x80;
    std::fs::write(&table, &bytes).unwrap();
    let db = Db::open(d2.path(), opts()).unwrap();
    let snap = db.snapshot();
    let with_values: Result<Vec<_>, _> = db
        .scan_at(&snap, None, None)
        .and_then(|it| it.collect::<Result<Vec<_>, _>>());
    let e = with_values.expect_err("a scan with values reads the damaged block");
    assert!(e.to_string().contains("checksum"), "{e}");
    // The limit: no error, and the first key is gone.
    let got: Vec<Vec<u8>> = db
        .scan_keys_at(&snap, None, None)
        .unwrap()
        .map(|k| k.unwrap())
        .collect();
    assert_eq!(got, vec![l]);
}
