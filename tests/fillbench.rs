//! The fill benchmarks of `ycsb` (scripts/fillbench.sh) on small sizes: each
//! run must read every record back and report sane amplification numbers.

use std::process::Command;

fn fill(workload: &str) -> serde_json::Value {
    let dir = tempfile::tempdir().unwrap();
    let json = dir.path().join("out.jsonl");
    let out = Command::new(env!("CARGO_BIN_EXE_ycsb"))
        .args(["--engine", "lsm", "--workload", workload])
        .args([
            "--records",
            "30000",
            "--value-size",
            "100",
            "--threads",
            "4",
        ])
        .args(["--memtable-mib", "1", "--cache-mib", "8"])
        .arg("--dir")
        .arg(dir.path().join("data"))
        .arg("--json")
        .arg(&json)
        .env("BENCH_COMMIT", "test")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "ycsb {workload} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = std::fs::read_to_string(&json).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 1);
    serde_json::from_str(lines[0]).unwrap()
}

fn check(r: &serde_json::Value, workload: &str) {
    assert_eq!(r["workload"], workload);
    assert_eq!(r["commit"], "test");
    assert_eq!(r["verified"]["rows"], 30000);
    assert_eq!(r["verified"]["point_reads"], 1000);
    assert_eq!(r["user_bytes"], 30000 * 120);
    assert!(r["load"]["writes_per_sec"].as_f64().unwrap() > 0.0);
    // A 1 MiB memtable over 3.6 MB of user data: several flushes, so the
    // engine wrote the WAL and the tables at least once each.
    let wa = r["write_amplification"].as_f64().unwrap();
    assert!((2.0..30.0).contains(&wa), "write amplification {wa}");
    assert!(r["engine_stats"]["flushes"].as_u64().unwrap() >= 3);
    let sa = r["space_amplification"].as_f64().unwrap();
    assert!(sa > 0.9 && sa < 3.0, "space amplification {sa}");
    // Each ratio is its byte count over the user bytes, not the other way up.
    let user = r["user_bytes"].as_f64().unwrap();
    let ratio = |bytes: &str| r[bytes].as_f64().unwrap() / user;
    assert!(
        (sa - ratio("disk_bytes")).abs() < 1e-9,
        "space amplification {sa}"
    );
    assert!(
        (wa - ratio("engine_bytes_written")).abs() < 1e-9,
        "write amplification {wa}"
    );
    if cfg!(any(target_os = "macos", target_os = "linux")) {
        let pwa = r["process_write_amplification"].as_f64().unwrap();
        assert!(
            (pwa - ratio("process_disk_bytes_written")).abs() < 1e-9,
            "process write amplification {pwa}"
        );
    }
    let at_load_end = r["load"]["write_amplification"].as_f64().unwrap();
    // The settle flushes the last memtable, so it adds bytes.
    assert!(
        wa > at_load_end,
        "{wa} after the settle vs {at_load_end} at load end"
    );
    if cfg!(any(target_os = "macos", target_os = "linux")) {
        // The OS saw at least the tables that are still on disk.
        let p = r["process_disk_bytes_written"].as_u64().unwrap();
        assert!(p >= r["disk_bytes"].as_u64().unwrap(), "process wrote {p}");
        // The OS's count covers the engine's own count (1.07 to 1.16 times
        // it at this size on an M4, Dec 6). It did with the sync() before the
        // read taken out too (a surviving mutant), so on macOS the process
        // counter counts bytes as they are written; the sync matters for the
        // device counter, which no test can check on a shared machine.
        let e = r["engine_bytes_written"].as_u64().unwrap();
        assert!(p as f64 >= 0.95 * e as f64, "process wrote {p}, engine {e}");
    }
}

#[test]
fn fillseq_writes_every_record_and_reads_it_back() {
    check(&fill("fillseq"), "fillseq");
}

#[test]
fn fillrandom_writes_every_record_and_reads_it_back() {
    check(&fill("fillrandom"), "fillrandom");
}
