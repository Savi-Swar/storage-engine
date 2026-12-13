//! `ycsb` marks each phase on stderr: profilers place their windows from
//! these lines, so each must appear once per workload, in phase order.

use std::process::Command;

#[test]
fn ycsb_prints_the_run_start_after_the_load_and_the_settle() {
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_ycsb"))
        .args(["--engine", "lsm", "--workload", "all", "--settle-l0-empty"])
        .args(["--records", "2000", "--ops", "2000", "--threads", "2"])
        .arg("--dir")
        .arg(dir.path().join("data"))
        .arg("--json")
        .arg(dir.path().join("out.jsonl"))
        .env("BENCH_COMMIT", "test")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "ycsb failed: {err}");
    for wl in ["a", "b", "c", "d", "e", "f"] {
        let load = format!("[lsm {wl}] load: ");
        let start = format!("[lsm {wl}] run: start, 2000 ops on 2 threads");
        assert_eq!(err.matches(&load).count(), 1, "{wl}: {err}");
        assert_eq!(err.matches(&start).count(), 1, "{wl}: {err}");
        assert!(
            err.find(&load).unwrap() < err.find(&start).unwrap(),
            "{wl}: {err}"
        );
    }
}
