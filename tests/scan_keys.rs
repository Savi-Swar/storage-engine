//! `Db::scan_keys_at` yields the keys `Db::scan_at` yields, for the same
//! snapshot and range, whatever lies under them: memtables, L0 tables and
//! levels, overwritten and deleted keys, values larger than a block (whose
//! blocks it does not read) and smaller, with and without compression.

use lsm::{Compression, Db, Options};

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
        let want: Vec<Vec<u8>> = db
            .scan_at(&snap, None, None)
            .unwrap()
            .map(|kv| kv.unwrap().0)
            .collect();
        let got: Vec<Vec<u8>> = db
            .scan_keys_at(&snap, None, None)
            .unwrap()
            .map(|k| k.unwrap())
            .collect();
        assert!(want.len() > 100);
        assert_eq!(got, want);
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
