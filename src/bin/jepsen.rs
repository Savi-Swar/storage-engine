//! Layer-2 fault-injection harness: real `rkv` processes on localhost,
//! real clients, real faults (SIGKILL + restart, SIGSTOP/SIGCONT, symmetric
//! partitions and disk stalls through each node's chaos endpoint), and a
//! linearizability check of the whole client history at the end.
//!
//! ```text
//! jepsen --nodes 3 --duration 30 --clients 4 --keys 5 --nemesis kill,pause,partition,stall
//! ```
//!
//! Writes `results/jepsen/<timestamp>.json` (machine, load average before
//! and after, parameters, nemesis schedule, per-op statistics, verdict) and
//! exits non-zero on a violation. Needs the `rkv` binary next to itself.

use clap::Parser;
use lsm::linearizability::{check_kv, Event, Op};
use lsm::replicated::Client;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Parser)]
#[command(about = "Fault-injection harness for the replicated KV store")]
struct Args {
    #[arg(long, default_value_t = 3)]
    nodes: u64,
    /// Seconds of client load with the nemesis active.
    #[arg(long, default_value_t = 30)]
    duration: u64,
    #[arg(long, default_value_t = 4)]
    clients: usize,
    #[arg(long, default_value_t = 5)]
    keys: u64,
    #[arg(long, default_value_t = 7100)]
    base_port: u16,
    /// Comma-separated subset of kill,pause,partition,stall; "none" for a
    /// control run.
    #[arg(long, default_value = "kill,pause,partition,stall")]
    nemesis: String,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Working directory for node data and logs (temp dir if omitted).
    #[arg(long)]
    dir: Option<PathBuf>,
    #[arg(long, default_value = "results/jepsen")]
    out: PathBuf,
    /// Per-request client timeout in milliseconds (a timed-out op is
    /// recorded as unresponded).
    #[arg(long, default_value_t = 3000)]
    op_timeout_ms: u64,
    #[arg(long, default_value_t = 10)]
    tick_ms: u64,
    /// Fail (exit 3) unless at least this many operations completed:
    /// a cluster that never serves anything must not pass as "linearizable".
    /// Default: 10 per second of duration.
    #[arg(long)]
    min_ops: Option<u64>,
}

struct Node {
    id: u64,
    addr: String,
    dir: PathBuf,
    child: Option<Child>,
    paused: bool,
}

struct Cluster {
    nodes: Vec<Node>,
    rkv: PathBuf,
    peers: Vec<String>,
    tick_ms: u64,
}

impl Cluster {
    fn spawn(&mut self, idx: usize) {
        let n = &mut self.nodes[idx];
        let log = fs::File::create(n.dir.join(format!("node{}.log", n.id))).expect("log file");
        let mut cmd = Command::new(&self.rkv);
        cmd.arg("server")
            .arg("--id")
            .arg(n.id.to_string())
            .arg("--dir")
            .arg(n.dir.join("data"))
            .arg("--chaos")
            .arg("--tick-ms")
            .arg(self.tick_ms.to_string())
            .arg("--election-tick")
            .arg("15")
            .arg("--snapshot-threshold")
            .arg("500")
            .stdout(Stdio::null())
            .stderr(log);
        for p in &self.peers {
            cmd.arg("--peer").arg(p);
        }
        n.child = Some(cmd.spawn().expect("spawn rkv"));
        n.paused = false;
    }

    fn signal(&self, idx: usize, sig: &str) -> bool {
        match &self.nodes[idx].child {
            Some(c) => Command::new("kill")
                .arg(sig)
                .arg(c.id().to_string())
                .status()
                .map(|s| s.success())
                .unwrap_or(false),
            None => false,
        }
    }

    fn kill(&mut self, idx: usize) {
        if self.signal(idx, "-9") {
            if let Some(mut c) = self.nodes[idx].child.take() {
                let _ = c.wait();
            }
        }
        self.nodes[idx].paused = false;
    }

    fn alive(&self, idx: usize) -> bool {
        self.nodes[idx].child.is_some()
    }

    fn addrs(&self) -> Vec<String> {
        self.nodes.iter().map(|n| n.addr.clone()).collect()
    }
}

#[derive(Default, serde::Serialize)]
struct Stats {
    writes_ok: u64,
    writes_unresponded: u64,
    reads_ok: u64,
    reads_unresponded: u64,
    rejected: u64,
}

#[derive(serde::Serialize)]
struct NemesisEvent {
    at_ms: u64,
    action: String,
}

/// Clear fault injection on every node, retrying: a node that is paused or
/// restarting when the heal is sent would otherwise keep its partition and
/// stay isolated after SIGCONT, which looks like a liveness bug but is the
/// harness's own doing.
fn clear_chaos_all(addrs: &[String], attempts: u32) -> Vec<String> {
    let mut failed = Vec::new();
    for addr in addrs {
        let mut ok = false;
        for _ in 0..attempts {
            let mut cl = Client::new(vec![addr.clone()]);
            cl.rpc_timeout = Duration::from_millis(500);
            if cl.chaos(vec![], 0).is_ok() {
                ok = true;
                break;
            }
            thread::sleep(Duration::from_millis(200));
        }
        if !ok {
            failed.push(addr.clone());
        }
    }
    failed
}

fn loadavg() -> String {
    if let Ok(o) = Command::new("sysctl").args(["-n", "vm.loadavg"]).output() {
        if o.status.success() {
            return String::from_utf8_lossy(&o.stdout).trim().to_string();
        }
    }
    fs::read_to_string("/proc/loadavg")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "unknown".into())
}

fn main() {
    let args = Args::parse();
    let rkv = std::env::current_exe()
        .expect("exe")
        .parent()
        .unwrap()
        .join("rkv");
    assert!(rkv.exists(), "rkv binary not found at {}", rkv.display());
    let tmp;
    let dir = match &args.dir {
        Some(d) => d.clone(),
        None => {
            tmp = tempfile::tempdir().expect("tempdir");
            tmp.path().to_path_buf()
        }
    };
    fs::create_dir_all(&dir).unwrap();
    let load_before = loadavg();
    let nemeses: Vec<String> = args
        .nemesis
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s != "none")
        .collect();

    let mut nodes = Vec::new();
    let mut peers = Vec::new();
    for i in 1..=args.nodes {
        let addr = format!("127.0.0.1:{}", args.base_port + i as u16 - 1);
        peers.push(format!("{i}={addr}"));
        let ndir = dir.join(format!("n{i}"));
        fs::create_dir_all(&ndir).unwrap();
        nodes.push(Node {
            id: i,
            addr,
            dir: ndir,
            child: None,
            paused: false,
        });
    }
    let mut cluster = Cluster {
        nodes,
        rkv,
        peers,
        tick_ms: args.tick_ms,
    };
    for i in 0..args.nodes as usize {
        cluster.spawn(i);
    }
    let addrs = cluster.addrs();
    let cluster = Arc::new(Mutex::new(cluster));

    // Wait for a leader.
    {
        let mut c = Client::new(addrs.clone());
        c.timeout = Duration::from_secs(15);
        c.put(b"warmup", b"1").expect("cluster did not come up");
    }

    let start = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let history: Arc<Mutex<Vec<(u64, Event)>>> = Arc::new(Mutex::new(Vec::new()));
    let next_value = Arc::new(AtomicU64::new(1));
    let stats = Arc::new(Mutex::new(Stats::default()));

    let mut workers = Vec::new();
    for w in 0..args.clients {
        let addrs = addrs.clone();
        let stop = stop.clone();
        let history = history.clone();
        let next_value = next_value.clone();
        let stats = stats.clone();
        let keys = args.keys;
        let op_timeout = Duration::from_millis(args.op_timeout_ms);
        workers.push(thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(args.seed * 1000 + w as u64);
            let mut client = Client::new(addrs);
            client.timeout = op_timeout;
            client.rpc_timeout = Duration::from_millis(1000);
            while !stop.load(Ordering::Relaxed) {
                let key = rng.gen_range(0..keys);
                let kb = format!("reg{key}").into_bytes();
                let invoke = start.elapsed().as_micros() as u64;
                if rng.gen_bool(0.5) {
                    let v = next_value.fetch_add(1, Ordering::Relaxed);
                    let r = client.put(&kb, v.to_string().as_bytes());
                    let respond = start.elapsed().as_micros() as u64;
                    let mut st = stats.lock().unwrap();
                    match r {
                        Ok(()) => {
                            st.writes_ok += 1;
                            history.lock().unwrap().push((
                                key,
                                Event {
                                    op: Op::Write(v),
                                    invoke,
                                    respond: Some(respond),
                                    result: None,
                                },
                            ));
                        }
                        Err(lsm::replicated::ClientError::Unavailable(_)) => {
                            st.writes_unresponded += 1;
                            history.lock().unwrap().push((
                                key,
                                Event {
                                    op: Op::Write(v),
                                    invoke,
                                    respond: None,
                                    result: None,
                                },
                            ));
                        }
                        Err(_) => st.rejected += 1,
                    }
                } else {
                    let r = client.get(&kb);
                    let respond = start.elapsed().as_micros() as u64;
                    let mut st = stats.lock().unwrap();
                    match r {
                        Ok(v) => {
                            let val = v
                                .map(|b| String::from_utf8_lossy(&b).parse::<u64>().unwrap_or(0))
                                .unwrap_or(0);
                            st.reads_ok += 1;
                            history.lock().unwrap().push((
                                key,
                                Event {
                                    op: Op::Read,
                                    invoke,
                                    respond: Some(respond),
                                    result: Some(val),
                                },
                            ));
                        }
                        Err(lsm::replicated::ClientError::Unavailable(_)) => {
                            st.reads_unresponded += 1;
                        }
                        Err(_) => st.rejected += 1,
                    }
                }
            }
        }));
    }

    // Nemesis.
    let schedule: Arc<Mutex<Vec<NemesisEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let nemesis_thread = {
        let cluster = cluster.clone();
        let stop = stop.clone();
        let schedule = schedule.clone();
        let nemeses = nemeses.clone();
        let addrs = addrs.clone();
        let n = args.nodes as usize;
        thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(args.seed);
            let note = |schedule: &Mutex<Vec<NemesisEvent>>, s: String| {
                eprintln!("[{:>7.2}s] nemesis: {s}", start.elapsed().as_secs_f64());
                schedule.lock().unwrap().push(NemesisEvent {
                    at_ms: start.elapsed().as_millis() as u64,
                    action: s,
                });
            };
            while !stop.load(Ordering::Relaxed) && !nemeses.is_empty() {
                thread::sleep(Duration::from_millis(rng.gen_range(500..2000)));
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let action = &nemeses[rng.gen_range(0..nemeses.len())];
                let idx = rng.gen_range(0..n);
                match action.as_str() {
                    "kill" => {
                        let mut c = cluster.lock().unwrap();
                        if c.alive(idx) {
                            c.kill(idx);
                            note(&schedule, format!("kill -9 node {}", idx + 1));
                        }
                        drop(c);
                        thread::sleep(Duration::from_millis(rng.gen_range(500..3000)));
                        let mut c = cluster.lock().unwrap();
                        if !c.alive(idx) {
                            c.spawn(idx);
                            note(&schedule, format!("restart node {}", idx + 1));
                        }
                    }
                    "pause" => {
                        let mut c = cluster.lock().unwrap();
                        if c.alive(idx) && c.signal(idx, "-STOP") {
                            c.nodes[idx].paused = true;
                            note(&schedule, format!("SIGSTOP node {}", idx + 1));
                        }
                        drop(c);
                        thread::sleep(Duration::from_millis(rng.gen_range(300..2500)));
                        let mut c = cluster.lock().unwrap();
                        if c.nodes[idx].paused && c.signal(idx, "-CONT") {
                            c.nodes[idx].paused = false;
                            note(&schedule, format!("SIGCONT node {}", idx + 1));
                        }
                    }
                    "partition" => {
                        let isolated = (idx + 1) as u64;
                        let others: Vec<u64> = (1..=n as u64).filter(|i| *i != isolated).collect();
                        for (i, addr) in addrs.iter().enumerate() {
                            let mut cl = Client::new(vec![addr.clone()]);
                            cl.rpc_timeout = Duration::from_millis(300);
                            let from = if i == idx {
                                others.clone()
                            } else {
                                vec![isolated]
                            };
                            let _ = cl.chaos(from, 0);
                        }
                        note(&schedule, format!("isolate node {isolated}"));
                        thread::sleep(Duration::from_millis(rng.gen_range(1000..4000)));
                        let failed = clear_chaos_all(&addrs, 3);
                        note(
                            &schedule,
                            if failed.is_empty() {
                                "heal partition".into()
                            } else {
                                format!(
                                    "heal partition (not acked by {failed:?}; final heal retries)"
                                )
                            },
                        );
                    }
                    "stall" => {
                        let mut cl = Client::new(vec![addrs[idx].clone()]);
                        cl.rpc_timeout = Duration::from_millis(300);
                        if cl.chaos(vec![], 200).is_ok() {
                            note(&schedule, format!("disk stall 200 ms on node {}", idx + 1));
                            thread::sleep(Duration::from_millis(rng.gen_range(1000..3000)));
                            let _ = cl.chaos(vec![], 0);
                            note(&schedule, format!("stall off on node {}", idx + 1));
                        }
                    }
                    other => eprintln!("unknown nemesis {other}"),
                }
            }
        })
    };

    thread::sleep(Duration::from_secs(args.duration));
    stop.store(true, Ordering::Relaxed);
    nemesis_thread.join().unwrap();
    // Heal everything so the final reads can complete: resume and restart
    // first, then clear faults with retries until every node acknowledges.
    {
        let mut c = cluster.lock().unwrap();
        for i in 0..args.nodes as usize {
            if c.nodes[i].paused {
                c.signal(i, "-CONT");
                c.nodes[i].paused = false;
            }
            if !c.alive(i) {
                c.spawn(i);
            }
        }
    }
    thread::sleep(Duration::from_millis(500));
    let not_cleared = clear_chaos_all(&addrs, 25);
    if !not_cleared.is_empty() {
        eprintln!("warning: chaos not cleared on {not_cleared:?}");
    }
    for w in workers {
        w.join().unwrap();
    }

    // Final state must agree across nodes.
    let mut final_mismatch = Vec::new();
    thread::sleep(Duration::from_millis(1500));
    for key in 0..args.keys {
        let kb = format!("reg{key}").into_bytes();
        let mut seen: BTreeMap<String, Option<String>> = BTreeMap::new();
        for addr in &addrs {
            let mut cl = Client::new(vec![addr.clone()]);
            cl.timeout = Duration::from_secs(20);
            match cl.get(&kb) {
                Ok(v) => {
                    seen.insert(
                        addr.clone(),
                        v.map(|b| String::from_utf8_lossy(&b).into_owned()),
                    );
                }
                Err(e) => {
                    seen.insert(addr.clone(), Some(format!("ERR {e}")));
                }
            }
        }
        let distinct: std::collections::BTreeSet<_> = seen.values().cloned().collect();
        if distinct.len() > 1 {
            final_mismatch.push(format!("reg{key}: {seen:?}"));
        }
    }

    {
        let mut c = cluster.lock().unwrap();
        for i in 0..args.nodes as usize {
            c.kill(i);
        }
    }

    let history = std::mem::take(&mut *history.lock().unwrap());
    let verdict = check_kv(&history);
    let load_after = loadavg();
    let stats = stats.lock().unwrap();
    let schedule = schedule.lock().unwrap();
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Checks that keep an empty or nemesis-free run from passing.
    let ok_ops = stats.writes_ok + stats.reads_ok;
    let min_ops = args.min_ops.unwrap_or(args.duration * 10);
    let mut sanity: Vec<String> = Vec::new();
    if history.is_empty() || ok_ops < min_ops {
        sanity.push(format!(
            "only {ok_ops} operations completed (minimum {min_ops})"
        ));
    }
    if !nemeses.is_empty() && schedule.is_empty() {
        sanity.push("the nemesis never fired".into());
    }
    fs::create_dir_all(&args.out).unwrap();
    let out_path = args.out.join(format!("{ts}.json"));
    let report = serde_json::json!({
        "timestamp": ts,
        "machine": { "load_before": load_before, "load_after": load_after,
                     "os": std::env::consts::OS, "arch": std::env::consts::ARCH },
        "params": { "nodes": args.nodes, "duration_s": args.duration, "clients": args.clients,
                    "keys": args.keys, "nemesis": nemeses, "seed": args.seed,
                    "op_timeout_ms": args.op_timeout_ms, "tick_ms": args.tick_ms },
        "stats": *stats,
        "history_len": history.len(),
        "nemesis_schedule": *schedule,
        "final_state_mismatch": final_mismatch,
        "linearizable": verdict.is_ok(),
        "violation": verdict.as_ref().err(),
        "min_ops": min_ops,
        "ok_ops": ok_ops,
        "sanity_failures": sanity,
    });
    fs::write(&out_path, serde_json::to_string_pretty(&report).unwrap()).unwrap();
    eprintln!(
        "ops: {} writes ok, {} writes unresponded, {} reads ok, {} reads unresponded, {} rejected; {} nemesis events; load {} -> {}",
        stats.writes_ok, stats.writes_unresponded, stats.reads_ok, stats.reads_unresponded,
        stats.rejected, schedule.len(), load_before, load_after
    );
    eprintln!("report: {}", out_path.display());
    match (&verdict, final_mismatch.is_empty()) {
        (Ok(()), true) if !sanity.is_empty() => {
            eprintln!("INCONCLUSIVE: {}", sanity.join("; "));
            std::process::exit(3);
        }
        (Ok(()), true) => eprintln!("LINEARIZABLE, final state agrees on all nodes"),
        (Ok(()), false) => {
            eprintln!("LINEARIZABLE but final state differs: {final_mismatch:?}");
            std::process::exit(2);
        }
        (Err(e), _) => {
            eprintln!("VIOLATION: {e}");
            std::process::exit(1);
        }
    }
}
