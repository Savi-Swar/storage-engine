//! `ycsb` marks each phase on stderr (load end, settle end, run start):
//! profilers place their windows from these lines, so each must appear once
//! per workload, in phase order.

use std::process::Command;

#[test]
fn ycsb_prints_load_then_settle_then_run_start_once_per_workload() {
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
        let settle = format!("[lsm {wl}] settle: ");
        let start = format!("[lsm {wl}] run: start, 2000 ops on 2 threads");
        for line in [&load, &settle, &start] {
            assert_eq!(err.matches(line.as_str()).count(), 1, "{wl} {line}: {err}");
        }
        let at = |s: &str| err.find(s).unwrap();
        assert!(at(&load) < at(&settle), "{wl}: settle before load: {err}");
        assert!(
            at(&settle) < at(&start),
            "{wl}: run start before settle: {err}"
        );
        // With --settle-l0-empty the settle line says L0 was emptied.
        let line = err[at(&settle)..].lines().next().unwrap();
        assert!(line.ends_with("l0_empty true"), "{wl}: {line}");
    }
}
