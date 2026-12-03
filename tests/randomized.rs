//! Randomized differential test: every operation is applied to the engine
//! and to a `BTreeMap`; gets, scans and reopens must agree. Tiny memtable and
//! level sizes force flushes and multi-level compactions within a few
//! thousand operations.

use lsm::{Db, Options};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;

fn run(seed: u64, ops: usize, key_space: u32) {
    let dir = tempfile::tempdir().unwrap();
    let mut rng = StdRng::seed_from_u64(seed);
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut db = Some(Db::open(dir.path(), Options::small_for_tests()).unwrap());
    let key = |i: u32| format!("k{i:05}").into_bytes();

    for op in 0..ops {
        let d = db.as_ref().unwrap();
        let k = key(rng.gen_range(0..key_space));
        match rng.gen_range(0..100) {
            0..=59 => {
                let len = rng.gen_range(0..300);
                let v: Vec<u8> = (0..len).map(|_| rng.gen()).collect();
                d.put(&k, &v).unwrap();
                model.insert(k, v);
            }
            60..=79 => {
                d.delete(&k).unwrap();
                model.remove(&k);
            }
            80..=94 => {
                assert_eq!(
                    d.get(&k).unwrap(),
                    model.get(&k).cloned(),
                    "op {op} seed {seed}"
                );
            }
            _ => {
                let a = key(rng.gen_range(0..key_space));
                let b = key(rng.gen_range(0..key_space));
                let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                let got: Vec<_> = d
                    .scan(Some(&lo), Some(&hi))
                    .unwrap()
                    .map(|r| r.unwrap())
                    .collect();
                let want: Vec<_> = model
                    .range(lo..hi)
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                assert_eq!(got, want, "scan op {op} seed {seed}");
            }
        }
        if op % 5000 == 4999 {
            let d = db.as_ref().unwrap();
            let got: Vec<_> = d.scan(None, None).unwrap().map(|r| r.unwrap()).collect();
            let want: Vec<_> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            assert_eq!(
                got.len(),
                want.len(),
                "full scan length op {op} seed {seed}"
            );
            assert_eq!(got, want, "full scan op {op} seed {seed}");
        }
        if op % 12_000 == 11_999 {
            // Alternate a clean close with an abrupt drop (WAL replay path).
            let d = db.take().unwrap();
            if rng.gen_bool(0.5) {
                d.compact_all().unwrap();
                d.close().unwrap();
            } else {
                drop(d);
            }
            db = Some(Db::open(dir.path(), Options::small_for_tests()).unwrap());
        }
    }
    let d = db.take().unwrap();
    d.compact_all().unwrap();
    let s = d.stats();
    // The handle may have just been reopened (zero counters), so judge by
    // the shape of the tree: data must have reached a level below L0.
    assert!(
        s.compactions > 0 || s.levels.iter().skip(1).any(|(n, _)| *n > 0),
        "test must exercise compaction: {s:?}"
    );
    for (k, v) in &model {
        assert_eq!(d.get(k).unwrap().as_ref(), Some(v));
    }
}

#[test]
fn differential_against_btreemap() {
    run(1, 40_000, 3000);
}

#[test]
fn differential_small_keyspace_many_overwrites() {
    run(2, 40_000, 200);
}

#[test]
#[ignore = "slow: run with cargo test --release -- --ignored"]
fn differential_long() {
    for seed in 10..13 {
        run(seed, 150_000, 20_000);
    }
}
