//! `--settle-l0-empty` empties RocksDB's L0 too, so a RocksDB arm starts its
//! run phase with the same tree condition as this engine's: no L0 files.
//! Needs the RocksDB baseline: `cargo test --features rocksdb-bench`.
#![cfg(feature = "rocksdb-bench")]

use std::process::Command;

#[test]
fn rocksdb_settle_l0_empty_leaves_no_l0_files() {
    let dir = tempfile::tempdir().unwrap();
    let json = dir.path().join("out.jsonl");
    // 1 MiB memtables over ~20 MiB of rows: many flushes, so L0 has files
    // after the plain settle unless the step empties it.
    let out = Command::new(env!("CARGO_BIN_EXE_ycsb"))
        .args([
            "--engine",
            "rocksdb",
            "--workload",
            "c",
            "--settle-l0-empty",
        ])
        .args(["--records", "20000", "--ops", "2000", "--threads", "2"])
        .args(["--memtable-mib", "1", "--rocksdb-stats", "off"])
        .arg("--dir")
        .arg(dir.path().join("data"))
        .arg("--json")
        .arg(&json)
        .env("BENCH_COMMIT", "test")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "ycsb failed: {err}");
    let settle = err
        .lines()
        .find(|l| l.starts_with("[rocksdb c] settle: "))
        .unwrap_or_else(|| panic!("no settle line: {err}"));
    assert!(settle.ends_with("l0_empty true"), "{settle}");
    let row: serde_json::Value = serde_json::from_str(
        std::fs::read_to_string(&json)
            .unwrap()
            .lines()
            .last()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(row["settle_l0_empty"], true, "{row}");
    assert_eq!(row["rocksdb_stats"], "off", "{row}");
}

/// The step moves L0 into L1 only, as this engine's does: the tree keeps
/// more than one level. A manual compaction of the whole range would leave
/// every row in a single level.
#[test]
fn rocksdb_settle_l0_empty_keeps_the_levels_below_l0() {
    let dir = tempfile::tempdir().unwrap();
    let json = dir.path().join("out.jsonl");
    // ~300 MB in 4 MiB memtables: the plain settle leaves L1 and L2.
    let out = Command::new(env!("CARGO_BIN_EXE_ycsb"))
        .args([
            "--engine",
            "rocksdb",
            "--workload",
            "c",
            "--settle-l0-empty",
        ])
        .args(["--records", "300000", "--ops", "1000", "--threads", "2"])
        .args(["--memtable-mib", "4", "--rocksdb-stats", "off"])
        .arg("--dir")
        .arg(dir.path().join("data"))
        .arg("--json")
        .arg(&json)
        .env("BENCH_COMMIT", "test")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "ycsb failed: {err}");
    let row: serde_json::Value = serde_json::from_str(
        std::fs::read_to_string(&json)
            .unwrap()
            .lines()
            .last()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(row["settle_l0_empty"], true, "{row}");
    let levels = row["engine_stats"]["levelstats"].as_str().unwrap();
    let files: Vec<(u32, u64)> = levels
        .lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            Some((f.first()?.parse().ok()?, f.get(1)?.parse().ok()?))
        })
        .collect();
    assert_eq!(files.first(), Some(&(0, 0)), "{levels}");
    let nonempty = files.iter().filter(|&&(_, n)| n > 0).count();
    assert!(nonempty >= 2, "one level left: {levels}");
}
