//! clusterload: a short run against real `rkv` processes answers puts on
//! every shard and reports a leader for each.

mod common;

use common::free_bases;
use std::process::Command;

#[test]
fn clusterload_counts_answered_puts_on_every_shard() {
    let base: u16 = free_bases(1, 300)
        .values()
        .next()
        .unwrap()
        .rsplit(':')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_clusterload"))
        .args(["--shards", "2", "--conns", "1", "--depth", "16"])
        .args(["--secs", "1", "--warmup", "0.5"])
        .args(["--base-port", &base.to_string()])
        .args(["--rkv", env!("CARGO_BIN_EXE_rkv")])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "clusterload failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let line: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(line["shards"], 2);
    assert_eq!(line["leaders"].as_object().unwrap().len(), 2);
    assert!(line["ok"].as_u64().unwrap() > 0, "{line}");
    assert_eq!(line["errors"].as_array().unwrap().len(), 0, "{line}");
    assert_eq!(line["sent"], line["answered"], "{line}");
    let ok = line["ok"].as_u64().unwrap();
    let all: u64 = line["window_kinds"]
        .as_object()
        .unwrap()
        .values()
        .map(|v| v.as_u64().unwrap())
        .sum();
    assert_eq!(ok, all, "every counted answer is Ok: {line}");
}
