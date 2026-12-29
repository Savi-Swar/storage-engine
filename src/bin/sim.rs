//! Deterministic simulation runs (docs/simulation.md).
//!
//! `sim --seed N` runs one seed in this process and prints its outcome as
//! one JSON line. `sim --seeds A..B` runs each seed in a child process of
//! its own (a crashed node's threads are never resumed, so a process holds
//! on to them) and prints one line per seed and a summary.

use clap::Parser;
use lsm::sim::cluster::{self, ClusterConfig};
use lsm::sim::engine::{self, EngineConfig};
use std::process::{Command, Stdio};

#[derive(Parser)]
struct Args {
    /// Run one seed in this process.
    #[arg(long)]
    seed: Option<u64>,
    /// Run seeds `A..B` (B exclusive), one child process each.
    #[arg(long)]
    seeds: Option<String>,
    /// Child processes at once.
    #[arg(long, default_value_t = 1)]
    jobs: usize,
    #[arg(long, default_value_t = 10)]
    load_secs: u64,
    #[arg(long, default_value_t = 5)]
    heal_secs: u64,
    #[arg(long)]
    no_nemesis: bool,
    /// `cluster` (three nodes under a nemesis), `engine` (one engine's
    /// writers and flushes, for lost wakeups), `group-commit` (writers in
    /// lockstep through group commit), or `crash` / `crash-sync` (writers
    /// crashed at the WAL failpoints, then a reboot that must recover each
    /// writer's acknowledged puts as a prefix).
    #[arg(long, default_value = "cluster")]
    scenario: String,
}

fn config(a: &Args) -> ClusterConfig {
    ClusterConfig {
        load_secs: a.load_secs,
        heal_secs: a.heal_secs,
        nemesis: !a.no_nemesis,
        ..ClusterConfig::default()
    }
}

fn main() {
    let a = Args::parse();
    if let Some(seed) = a.seed {
        let dir = tempfile::tempdir().expect("tempdir");
        let t = std::time::Instant::now();
        let (mut v, ok) = match a.scenario.as_str() {
            "cluster" => {
                let out = cluster::run(seed, &config(&a), dir.path());
                (serde_json::to_value(&out).unwrap(), out.ok)
            }
            "engine" => {
                let out = engine::run(seed, &EngineConfig::default(), dir.path());
                (serde_json::to_value(&out).unwrap(), out.ok)
            }
            "group-commit" => {
                let out = engine::run(seed, &EngineConfig::group_commit(), dir.path());
                (serde_json::to_value(&out).unwrap(), out.ok)
            }
            "crash" | "crash-sync" => {
                let cfg = EngineConfig::crash(a.scenario == "crash-sync");
                let out = engine::run(seed, &cfg, dir.path());
                (serde_json::to_value(&out).unwrap(), out.ok)
            }
            other => {
                eprintln!("unknown --scenario {other}: give cluster, engine, group-commit, crash or crash-sync");
                std::process::exit(2);
            }
        };
        v["wall_secs"] = serde_json::json!(t.elapsed().as_secs_f64());
        println!("{v}");
        // The run's other threads are blocked for good; do not wait for them.
        std::process::exit(if ok { 0 } else { 1 });
    }
    let Some(range) = a.seeds.as_deref() else {
        eprintln!("give --seed N or --seeds A..B");
        std::process::exit(2);
    };
    let (lo, hi) = range.split_once("..").expect("--seeds A..B");
    let (lo, hi): (u64, u64) = (lo.parse().unwrap(), hi.parse().unwrap());
    let exe = std::env::current_exe().unwrap();
    let seeds: Vec<u64> = (lo..hi).collect();
    let mut failed = Vec::new();
    for chunk in seeds.chunks(a.jobs.max(1)) {
        let children: Vec<_> = chunk
            .iter()
            .map(|s| {
                let mut c = Command::new(&exe);
                c.args([
                    "--seed",
                    &s.to_string(),
                    "--load-secs",
                    &a.load_secs.to_string(),
                    "--heal-secs",
                    &a.heal_secs.to_string(),
                    "--scenario",
                    &a.scenario,
                ]);
                if a.no_nemesis {
                    c.arg("--no-nemesis");
                }
                c.stdout(Stdio::piped()).stderr(Stdio::null());
                (*s, c.spawn().expect("run child"))
            })
            .collect();
        let children: Vec<_> = children
            .into_iter()
            .map(|(s, c)| (s, c.wait_with_output().expect("wait for child")))
            .collect();
        for (s, o) in children {
            let line = String::from_utf8_lossy(&o.stdout).trim().to_string();
            if line.is_empty() {
                println!("{{\"seed\":{s},\"ok\":false,\"failure\":\"child exited with {:?} and no outcome\"}}", o.status.code());
                failed.push(s);
            } else {
                println!("{line}");
                if !o.status.success() {
                    failed.push(s);
                }
            }
        }
    }
    eprintln!("{} seeds, {} failed: {failed:?}", seeds.len(), failed.len());
    std::process::exit(if failed.is_empty() { 0 } else { 1 });
}
