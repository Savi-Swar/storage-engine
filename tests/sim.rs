//! The deterministic simulation (docs/simulation.md): the world's
//! scheduler on small programs, then whole clusters and one engine
//! through the `sim` binary, one process per seed.

use lsm::rt;
use lsm::sim::{World, WorldConfig};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

/// Two threads bounce a counter over channels with random sleeps; returns
/// the digest, the final clock and the order the messages arrived in.
fn ping_pong(seed: u64) -> (u64, u64, Vec<u64>) {
    let world = World::new(WorldConfig::new(seed));
    let w = world.clone();
    let order = world.run(move || {
        let (to_b, from_a) = mpsc::channel::<u64>();
        let (to_a, from_b) = mpsc::channel::<u64>();
        let (log_tx, log_rx) = mpsc::channel::<u64>();
        let log_b = log_tx.clone();
        let a = rt::spawn("a".into(), move || {
            for i in 0..20 {
                rt::sleep(Duration::from_micros(rt::random_u64() % 1000));
                to_b.send(i).unwrap();
                let x = rt::recv(&from_b).unwrap();
                log_tx.send(x).unwrap();
            }
        })
        .unwrap();
        let b = rt::spawn("b".into(), move || {
            while let Ok(x) = rt::recv(&from_a) {
                rt::sleep(Duration::from_micros(rt::random_u64() % 1000));
                to_a.send(x * 10).unwrap();
                log_b.send(x).unwrap();
            }
        })
        .unwrap();
        rt::join(a).unwrap();
        rt::join(b).unwrap();
        assert!(w.failure().is_none(), "{:?}", w.failure());
        let mut order = Vec::new();
        while let Ok(x) = log_rx.try_recv() {
            order.push(x);
        }
        order
    });
    (world.digest(), world.now_ns(), order)
}

#[test]
fn the_same_seed_gives_the_same_run() {
    let a = ping_pong(1);
    assert_eq!(a.2.len(), 40);
    assert_eq!(a, ping_pong(1));
    // Another seed differs at least in time.
    assert_ne!(a.1, ping_pong(2).1);
}

#[test]
fn sleeping_passes_simulated_time_only() {
    let world = World::new(WorldConfig::new(3));
    let t = std::time::Instant::now();
    let w = world.clone();
    world.run(move || {
        let t0 = w.now_ns();
        rt::sleep(Duration::from_secs(3600));
        assert!(w.now_ns() - t0 >= 3_600_000_000_000);
    });
    assert!(t.elapsed() < Duration::from_secs(5));
}

#[test]
fn a_thread_nobody_can_wake_is_a_deadlock() {
    let world = World::new(WorldConfig::new(4));
    let w = world.clone();
    world.run(move || {
        let (_tx, rx) = mpsc::channel::<()>();
        let h = rt::spawn("stuck".into(), move || {
            let _ = rt::recv(&rx);
        })
        .unwrap();
        assert!(rt::join(h).is_err());
        let f = w.failure().expect("a deadlock");
        assert!(f.starts_with("deadlock"), "{f}");
        std::mem::forget(_tx);
    });
}

#[test]
fn a_panic_on_any_thread_fails_the_run() {
    let world = World::new(WorldConfig::new(5));
    let w = world.clone();
    world.run(move || {
        let h = rt::spawn("boom".into(), || panic!("boom")).unwrap();
        let _ = rt::join(h);
        let f = w.failure().expect("a failure");
        assert!(f.contains("thread boom panicked: boom"), "{f}");
    });
}

#[test]
fn a_crashed_node_never_runs_again() {
    let world = World::new(WorldConfig::new(6));
    let w = world.clone();
    let ticks = Arc::new(AtomicU64::new(0));
    let t = ticks.clone();
    world.run(move || {
        let k = w.boot(1);
        rt::with_hooks(w.hooks(Some(k)), || {
            rt::spawn("n1-ticker".into(), move || loop {
                rt::sleep(Duration::from_millis(10));
                t.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        });
        rt::sleep(Duration::from_millis(105));
        let before = ticks.load(Ordering::SeqCst);
        assert!((9..=10).contains(&before), "{before}");
        w.crash(1);
        rt::sleep(Duration::from_secs(1));
        assert_eq!(ticks.load(Ordering::SeqCst), before);
        assert!(!w.is_alive(1));
        assert!(w.failure().is_none());
    });
}

#[test]
fn failpoints_crash_until_the_final_heal_and_not_after() {
    let mut wc = WorldConfig::new(7);
    wc.failpoint_crash_per_million = 1_000_000;
    let world = World::new(wc);
    let w = world.clone();
    world.run(move || {
        let hit = |w: &Arc<World>, n: u64| {
            let k = w.boot(n);
            rt::with_hooks(w.hooks(Some(k)), || {
                rt::spawn(format!("n{n}"), || {
                    rt::failpoint("fp");
                    // Keep the node up until the driver looks.
                    rt::sleep(Duration::from_secs(10));
                })
                .unwrap();
            });
            rt::sleep(Duration::from_millis(10));
            w.is_alive(n)
        };
        assert!(!hit(&w, 1), "a sure failpoint crash before the heal");
        w.stop_io_faults();
        assert!(hit(&w, 2), "a failpoint crashed its node after the heal");
        assert!(w.failure().is_none());
    });
}

#[test]
fn a_fail_stop_records_its_reason_until_the_next_boot() {
    let world = World::new(WorldConfig::new(7));
    let w = world.clone();
    world.run(move || {
        assert_eq!(w.stop_reason(1), None);
        let k = w.boot(1);
        rt::with_hooks(w.hooks(Some(k)), || {
            rt::spawn("n1".into(), || {
                rt::sleep(Duration::from_millis(5));
                rt::fail_stop("node 1: injected test stop");
            })
            .unwrap();
        });
        rt::sleep(Duration::from_millis(1));
        assert_eq!(w.stop_reason(1), None, "running");
        rt::sleep(Duration::from_millis(20));
        assert!(!w.is_alive(1));
        assert_eq!(
            w.stop_reason(1).as_deref(),
            Some("node 1: injected test stop")
        );
        w.boot(1);
        assert_eq!(w.stop_reason(1), None, "a new incarnation has not stopped");
        assert!(w.failure().is_none());
    });
}

#[test]
fn a_paused_node_runs_again_after_the_pause() {
    let world = World::new(WorldConfig::new(7));
    let w = world.clone();
    let ticks = Arc::new(AtomicU64::new(0));
    let t = ticks.clone();
    world.run(move || {
        let k = w.boot(1);
        rt::with_hooks(w.hooks(Some(k)), || {
            rt::spawn("n1-ticker".into(), move || loop {
                rt::sleep(Duration::from_millis(10));
                t.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        });
        rt::sleep(Duration::from_millis(55));
        w.pause(1, Duration::from_millis(500));
        let at_pause = ticks.load(Ordering::SeqCst);
        rt::sleep(Duration::from_millis(400));
        // At most the tick already due when the pause began.
        assert!(ticks.load(Ordering::SeqCst) <= at_pause + 1);
        rt::sleep(Duration::from_millis(400));
        assert!(ticks.load(Ordering::SeqCst) > at_pause + 20);
    });
}

/// A waiter checks a flag under a mutex and waits on a condition variable
/// until it is set; a setter sets it (outside the mutex, as the engine's
/// rotation pushed to `imm`) and notifies, with or without the mutex.
/// Returns whether the run ended in a deadlock.
fn check_then_wait(seed: u64, notify_under_lock: bool) -> bool {
    let world = World::new(WorldConfig::new(seed));
    let w = world.clone();
    world.run(move || {
        let m = Arc::new(parking_lot::Mutex::new(()));
        let cv = Arc::new(rt::Cv::new());
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (m2, cv2, flag2) = (m.clone(), cv.clone(), flag.clone());
        let waiter = rt::spawn("waiter".into(), move || {
            let mut g = rt::lock(&m2);
            while !flag2.load(Ordering::SeqCst) {
                cv2.wait(&mut g);
            }
        })
        .unwrap();
        let setter = rt::spawn("setter".into(), move || {
            rt::sleep(Duration::from_micros(rt::random_u64() % 50));
            flag.store(true, Ordering::SeqCst);
            if notify_under_lock {
                let _g = rt::lock(&m);
                cv.notify_all();
            } else {
                cv.notify_all();
            }
        })
        .unwrap();
        let stuck = rt::join(waiter).is_err() || rt::join(setter).is_err();
        if stuck {
            let f = w.failure().expect("a failure");
            assert!(f.starts_with("deadlock"), "{f}");
        }
        stuck
    })
}

#[test]
fn a_notify_between_check_and_wait_is_lost_unless_it_holds_the_lock() {
    // The scheduler may switch threads inside `rt::Cv::wait` before the
    // wait registers, so the lost wakeup that hung a macOS CI run on
    // Dec 6 (docs/flakes.md) is within its reach.
    let lost: Vec<u64> = (0..200).filter(|&s| check_then_wait(s, false)).collect();
    assert!(!lost.is_empty(), "no seed lost the wakeup");
    let held: Vec<u64> = (0..200).filter(|&s| check_then_wait(s, true)).collect();
    assert!(
        held.is_empty(),
        "seeds {held:?} hung with the notify under the lock"
    );
}

#[test]
fn twenty_engine_seeds_finish_every_write_and_flush() {
    let jobs = std::thread::available_parallelism()
        .map_or(2, |n| n.get())
        .clamp(1, 4)
        .to_string();
    let (ok, rows) = sim(&["--scenario", "engine", "--seeds", "0..20", "--jobs", &jobs]);
    let failed: Vec<_> = rows.iter().filter(|r| r["ok"] != true).collect();
    assert!(ok && failed.is_empty(), "failed seeds: {failed:#?}");
    assert_eq!(rows.len(), 20);
    for r in &rows {
        assert_eq!(r["puts"], 180, "{r}");
        assert!(r["flushes"].as_u64().unwrap() > 0, "{r}");
    }
}

#[test]
fn twenty_group_commit_seeds_keep_every_write() {
    let jobs = std::thread::available_parallelism()
        .map_or(2, |n| n.get())
        .clamp(1, 4)
        .to_string();
    let (ok, rows) = sim(&[
        "--scenario",
        "group-commit",
        "--seeds",
        "0..20",
        "--jobs",
        &jobs,
    ]);
    let failed: Vec<_> = rows.iter().filter(|r| r["ok"] != true).collect();
    assert!(ok && failed.is_empty(), "failed seeds: {failed:#?}");
    assert_eq!(rows.len(), 20);
    for r in &rows {
        assert_eq!(r["scenario"], "group-commit", "{r}");
        assert_eq!(r["puts"], 160, "{r}");
    }
}

/// Sim-sweep seed 18008659 (scheduled run 47902449846, main 62d1119):
/// after the final heal one node stopped on a sticky engine error from an
/// injected flush failure and another crashed at a snapshot-install
/// failpoint, so no operation succeeded. Faults now stop at the heal and a
/// node that stops on earlier damage is restarted once.
#[test]
fn sweep_seed_18008659_serves_after_the_heal() {
    let (ok, rows) = sim(&["--scenario", "cluster", "--seed", "18008659"]);
    let r = &rows[0];
    assert!(ok && r["ok"] == true, "{r:#}");
    assert!(r["ok_ops_after_heal"].as_u64().unwrap() > 0, "{r:#}");
}

/// A seed whose schedule takes the restart path: a node that was up through
/// the heal stops on damage from before it and is restarted once. Seed
/// 18008659 took it until Dec 8, then 1256 until the Raft log's own write
/// failures were injected (Dec 10), which moved every schedule; then
/// 18008662 until the leaders' FoundReplica probe (Dec 18) added a task and
/// random draws to runs where a voter stays silent through two probes, as
/// in 18008662's (18009247's digest is the same with and without the
/// probe). 18009247 took it until admission control (Dec 21) bounded how
/// many committed entries a pass applies; of the same 4,480 seeds, all
/// passing, 18008793 and 18009443 took it, then 18010657 and 18011069 once
/// each replica's election timer was mixed with its id (Dec 24; under the
/// simulator every replica had read the same clock). The last assert is what
/// pins the path. If a change to the schedule makes this fail, pin a seed
/// that does (see docs/simulation.md).
#[test]
fn a_pinned_seed_restarts_a_node_that_stops_after_the_heal() {
    let (ok, rows) = sim(&["--scenario", "cluster", "--seed", "18010657"]);
    let r = &rows[0];
    assert!(ok && r["ok"] == true, "{r:#}");
    assert!(r["ok_ops_after_heal"].as_u64().unwrap() > 0, "{r:#}");
    assert!(r["nemesis"]["heal_restarts"].as_u64().unwrap() > 0, "{r:#}");
}

fn sim(args: &[&str]) -> (bool, Vec<serde_json::Value>) {
    let out = Command::new(env!("CARGO_BIN_EXE_sim"))
        .args(args)
        .output()
        .expect("run sim");
    let rows = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).expect("one JSON outcome per line"))
        .collect();
    (out.status.success(), rows)
}

#[test]
fn fifty_cluster_seeds_pass_with_faults() {
    let jobs = std::thread::available_parallelism()
        .map_or(2, |n| n.get())
        .clamp(1, 4)
        .to_string();
    let (ok, rows) = sim(&["--seeds", "1..51", "--jobs", &jobs]);
    let failed: Vec<_> = rows.iter().filter(|r| r["ok"] != true).collect();
    assert!(ok && failed.is_empty(), "failed seeds: {failed:#?}");
    assert_eq!(rows.len(), 50);
    // The nemesis did its job: crashes, including at install failpoints.
    let crashes: u64 = rows
        .iter()
        .map(|r| r["world"]["crashes"].as_u64().unwrap())
        .sum();
    // Install failpoints fire rarely (about 0.13 crashes a seed), so they
    // are counted over 100 seeds: 1..51 gave 5 on main c1a769e, at the old
    // floor of 5, and 4 after a change to the server loop's scheduling
    // (Dec 20); 1..101 gave 14 and 13. The floor keeps the old rate, 10
    // over 100 seeds. Seeds 51..101 must pass too.
    let (ok2, more) = sim(&["--seeds", "51..101", "--jobs", &jobs]);
    let failed2: Vec<_> = more.iter().filter(|r| r["ok"] != true).collect();
    assert!(ok2 && failed2.is_empty(), "failed seeds: {failed2:#?}");
    assert_eq!(more.len(), 50);
    let at_failpoints: u64 = rows
        .iter()
        .chain(more.iter())
        .flat_map(|r| {
            r["world"]["failpoint_crashes"]
                .as_object()
                .unwrap()
                .values()
                .map(|v| v.as_u64().unwrap())
                .collect::<Vec<_>>()
        })
        .sum();
    assert!(crashes >= 50, "{crashes} crashes");
    assert!(
        at_failpoints >= 10,
        "{at_failpoints} failpoint crashes in seeds 1..101"
    );
    // Engine I/O failed at both points, and replicas stopped themselves
    // rather than serve state that missed a write.
    let count = |field: &str, key: Option<&str>| -> u64 {
        rows.iter()
            .flat_map(|r| {
                r["world"][field]
                    .as_object()
                    .unwrap()
                    .iter()
                    .filter(|(k, _)| key.is_none_or(|want| k.as_str() == want))
                    .map(|(_, v)| v.as_u64().unwrap())
                    .collect::<Vec<_>>()
            })
            .sum()
    };
    let (wal, flush) = (
        count("io_faults", Some("wal")),
        count("io_faults", Some("flush")),
    );
    let stops = count("fail_stops", None);
    assert!(
        wal >= 20 && flush >= 20,
        "{wal} WAL and {flush} flush faults"
    );
    assert!(stops >= 20, "{stops} fail-stops");
    // Each stop site fires on its own. A missed session row or applied
    // marker harms only rarely (a retried request reaching that replica, a
    // restart replaying from the wrong index), so the linearizability check
    // alone would not notice one of these stops going missing. Seeds 1..51
    // gave 52, 51 and 45 (Dec 7).
    let stops_at = |site: &str| -> u64 {
        rows.iter()
            .flat_map(|r| {
                r["world"]["fail_stops"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .filter(|(k, _)| k.contains(site))
                    .map(|(_, v)| v.as_u64().unwrap())
                    .collect::<Vec<_>>()
            })
            .sum()
    };
    for site in [
        ": apply ",
        ": session row at",
        ": cannot record the applied marker",
        ": raft log sync failed",
    ] {
        let n = stops_at(site);
        assert!(n >= 10, "{n} fail-stops at {site:?}");
    }
}

/// A failed Raft log append, hard-state write or sync stops the replica
/// (`Server::process_ready`) instead of being reported to Raft as done.
/// Until Dec 10 these failures were only logged and `advance` then counted
/// the write durable; with the stops put back to logging, this test fails.
#[test]
fn a_failed_raft_log_write_stops_the_replica() {
    let cfg = lsm::sim::cluster::ClusterConfig {
        raft_log_fault_per_million: 20_000,
        ..Default::default()
    };
    let mut stops = std::collections::BTreeMap::<String, u64>::new();
    for seed in 1..=4 {
        let dir = tempfile::tempdir().unwrap();
        let out = lsm::sim::cluster::run(seed, &cfg, dir.path());
        assert!(out.ok, "seed {seed}: {:?}, {}", out.failure, out.check);
        for (k, v) in &out.world.fail_stops {
            *stops.entry(k.clone()).or_default() += v;
        }
    }
    for site in [
        ": raft log append failed",
        ": raft hard state write failed",
        ": raft log sync failed",
    ] {
        let n: u64 = stops
            .iter()
            .filter(|(k, _)| k.contains(site))
            .map(|(_, v)| v)
            .sum();
        assert!(n > 0, "no fail-stop at {site:?}: {stops:?}");
    }
}

#[test]
fn a_seed_replays_exactly_in_another_process() {
    let (_, a) = sim(&["--seed", "11"]);
    let (_, b) = sim(&["--seed", "11"]);
    assert_eq!(a.len(), 1);
    for k in [
        "digest", "ops", "ok_ops", "sim_secs", "world", "nemesis", "check",
    ] {
        assert_eq!(a[0][k], b[0][k], "{k} differs");
    }
}
