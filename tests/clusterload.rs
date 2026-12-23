//! clusterload: a short run against real `rkv` processes answers puts on
//! every shard, reports a leader and a term for each, and leaves no put
//! unanswered.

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
    // Every put is answered or listed as unanswered, and every unanswered
    // one (up to the read-back cap) is read back and classified.
    let (sent, answered) = (
        line["sent"].as_u64().unwrap(),
        line["answered"].as_u64().unwrap(),
    );
    let unanswered = line["unanswered"].as_u64().unwrap();
    assert_eq!(sent, answered + unanswered, "{line}");
    let classified: u64 = line["unanswered_readback"]
        .as_object()
        .unwrap()
        .values()
        .map(|v| v.as_u64().unwrap())
        .sum();
    assert_eq!(classified, unanswered.min(5_000), "{line}");
    assert_eq!(line["terms_before"].as_object().unwrap().len(), 2);
    // The rate is the window's Ok answers over the window alone, and the
    // window excludes the warmup: answers in the first 0.5 s are not
    // counted.
    let ok = line["ok"].as_u64().unwrap();
    assert_eq!(line["secs"].as_f64().unwrap(), 1.0, "{line}");
    assert_eq!(line["ok_per_sec"].as_f64().unwrap(), ok as f64, "{line}");
    let kinds = line["window_kinds"].as_object().unwrap();
    assert_eq!(kinds.get("Ok").and_then(|v| v.as_u64()), Some(ok), "{line}");
    let in_window: u64 = kinds.values().map(|v| v.as_u64().unwrap()).sum();
    assert!(in_window < answered, "warmup answers counted: {line}");
    // A leader change under load is answered NotLeader (the worker then
    // goes to the new leader) or Timeout (a new leader not caught up yet);
    // anything else is a failure.
    for (k, _) in line["window_kinds"].as_object().unwrap() {
        assert!(
            ["Ok", "NotLeader", "Timeout"].contains(&k.as_str()),
            "unexpected answer {k}: {line}"
        );
    }
}
