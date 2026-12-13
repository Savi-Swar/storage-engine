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
