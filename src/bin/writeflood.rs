//! A burst of pipelined puts against a 3-node shard.
//!
//! Starts 3 `rkv server` processes from `--rkv` (production settings: 10 ms
//! tick, check-quorum on, fsync on) and waits for a leader. Then, once:
//! pipelines `--puts` puts of `--value`-byte values to distinct keys on one
//! connection to the leader and times them, counting the answers by kind,
//! while a probe asks the leader and a follower for their status every
//! `--probe-ms` and samples the leader's resident memory; records how long
//! the leader takes to answer status again, whether leadership moved, and
//! the leader's peak resident memory; scans the keys back and checks that
//! every put answered `Ok` is there with its value and no put answered
//! `Overloaded` is; then times `--singles` sequential puts. One JSON line on
//! stdout (and appended to `--out`).
//!
//! The harness speaks only the wire protocol, so the same build measures
//! an `rkv` from another commit (`--rkv`).
//!
//! `cargo build --release --bins && target/release/writeflood --label x`

use clap::Parser;
use lsm::replicated::transport::{read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
use lsm::replicated::{
    Admin, Request, RequestKind, Response, ResponseBody, ShardMap, ShardedClient,
};
use std::collections::BTreeMap;
use std::fs;
use std::io::{BufWriter, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Parser)]
#[command(about = "Pipelined puts against a 3-node shard")]
struct Args {
    #[arg(long, default_value_t = 200_000)]
    puts: u64,
    #[arg(long, default_value_t = 256)]
    value: usize,
    /// Sequential puts timed after the flood.
    #[arg(long, default_value_t = 2_000)]
    singles: u32,
    #[arg(long, default_value_t = 50)]
    probe_ms: u64,
    #[arg(long, default_value_t = 24_000)]
    base_port: u16,
    /// The `rkv` binary to run (default: the one beside this binary).
    #[arg(long)]
    rkv: Option<PathBuf>,
    /// Label written into the JSON line (for example the commit).
    #[arg(long, default_value = "")]
    label: String,
    #[arg(long)]
    out: Option<PathBuf>,
    #[arg(long)]
    dir: Option<PathBuf>,
}

struct Proc(Child);

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn addr(base: u16, i: u64) -> String {
    format!("127.0.0.1:{}", base + 100 * (i as u16 - 1))
}

fn spawn(rkv: &Path, dir: &Path, id: u64, peers: &[String]) -> Proc {
    let ndir = dir.join(format!("n{id}"));
    fs::create_dir_all(&ndir).unwrap();
    let log = fs::File::create(dir.join(format!("n{id}.log"))).unwrap();
    let mut cmd = Command::new(rkv);
    cmd.arg("server")
        .arg("--id")
        .arg(id.to_string())
        .arg("--dir")
        .arg(&ndir)
        .stdout(Stdio::null())
        .stderr(log);
    for p in peers {
        cmd.arg("--peer").arg(p);
    }
    Proc(cmd.spawn().expect("spawn rkv"))
}

/// A `/proc/<pid>/status` field in KiB (Linux only).
fn proc_kib(pid: u32, field: &str) -> Option<u64> {
    let s = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = s.lines().find(|l| l.starts_with(field))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

/// Latencies of answered probes (ms) and how many got no answer.
#[derive(Default)]
struct Probe {
    ms: Vec<f64>,
    failed: u64,
}

impl Probe {
    fn summary(&mut self) -> serde_json::Value {
        self.ms.sort_by(f64::total_cmp);
        let q = |p: f64| -> f64 {
            if self.ms.is_empty() {
                return f64::NAN;
            }
            self.ms[((self.ms.len() - 1) as f64 * p).round() as usize]
        };
        serde_json::json!({
            "answered": self.ms.len(),
            "failed": self.failed,
            "p50_ms": q(0.5),
            "p99_ms": q(0.99),
            "max_ms": self.ms.last().copied().unwrap_or(f64::NAN),
        })
    }
}

fn key(i: u64) -> Vec<u8> {
    format!("w{i:09}").into_bytes()
}

fn value(i: u64, len: usize) -> Vec<u8> {
    (0..len).map(|j| ((i as usize + j) % 251) as u8).collect()
}

/// The kind of an answer, by its variant name.
fn kind(body: Option<&ResponseBody>) -> String {
    body.map_or("undecodable".into(), |b| {
        let s = format!("{b:?}");
        s.split(['(', ' ', '{']).next().unwrap_or("").to_string()
    })
}

fn main() {
    let args = Args::parse();
    let rkv = args.rkv.clone().unwrap_or_else(|| {
        std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .join("rkv")
    });
    assert!(rkv.exists(), "no rkv at {}", rkv.display());
    let tmp;
    let dir = match &args.dir {
        Some(d) => d.clone(),
        None => {
            tmp = tempfile::tempdir().unwrap();
            tmp.path().to_path_buf()
        }
    };
    let ids = [1u64, 2, 3];
    let peers: Vec<String> = ids
        .iter()
        .map(|i| format!("{i}={}", addr(args.base_port, *i)))
        .collect();
    let procs: Vec<Proc> = ids.iter().map(|i| spawn(&rkv, &dir, *i, &peers)).collect();
    let pids: BTreeMap<u64, u32> = ids
        .iter()
        .zip(&procs)
        .map(|(i, p)| (*i, p.0.id()))
        .collect();
    let nodes: BTreeMap<u64, String> = ids.iter().map(|i| (*i, addr(args.base_port, *i))).collect();
    let admin = Admin::new(ShardMap::single(nodes));
    let deadline = Instant::now() + Duration::from_secs(30);
    while admin.leader(0).is_err() {
        assert!(Instant::now() < deadline, "no leader for shard 0");
        thread::sleep(Duration::from_millis(100));
    }
    let mut c = ShardedClient::new(admin.map.clone());
    c.timeout = Duration::from_secs(30);
    c.put(b"k0", b"v").unwrap();

    let (leader, st) = admin.leader(0).unwrap();
    let follower = *ids.iter().find(|i| **i != leader).unwrap();
    let laddr = admin.map.shard_addr(leader, 0).unwrap();
    let lpid = pids[&leader];
    let rss_before = proc_kib(lpid, "VmRSS:");

    // The probe: leader and one follower, every probe_ms, plus the
    // leader's resident memory.
    let stop = Arc::new(AtomicBool::new(false));
    let probe = {
        let (stop, map) = (stop.clone(), admin.map.clone());
        let every = Duration::from_millis(args.probe_ms);
        thread::spawn(move || {
            let admin = Admin::new(map);
            let (mut lp, mut fp) = (Probe::default(), Probe::default());
            let mut rss_max: Option<u64> = None;
            while !stop.load(Ordering::Relaxed) {
                for (id, p) in [(leader, &mut lp), (follower, &mut fp)] {
                    let t = Instant::now();
                    match admin.status(id, 0) {
                        Ok(_) => p.ms.push(t.elapsed().as_secs_f64() * 1e3),
                        Err(_) => p.failed += 1,
                    }
                }
                if let Some(r) = proc_kib(lpid, "VmRSS:") {
                    rss_max = Some(rss_max.map_or(r, |m| m.max(r)));
                }
                thread::sleep(every);
            }
            (lp, fp, rss_max)
        })
    };

    // The flood: one connection, pipelined.
    let n = args.puts;
    let len = args.value;
    let started = Instant::now();
    let s = TcpStream::connect(&laddr).unwrap();
    s.set_nodelay(true).unwrap();
    let mut r = s.try_clone().unwrap();
    let reader = thread::spawn(move || {
        // Per put (id - 1): its answer kind.
        let mut answers: Vec<String> = vec![String::new(); n as usize];
        for _ in 0..n {
            let (tag, payload) = read_frame(&mut r).unwrap();
            let resp = (tag == TAG_RESPONSE)
                .then(|| Response::decode(&payload))
                .flatten();
            if let Some(resp) = &resp {
                if (1..=n).contains(&resp.id) {
                    answers[(resp.id - 1) as usize] = kind(Some(&resp.body));
                }
            }
        }
        (answers, Instant::now())
    });
    let mut w = BufWriter::new(s);
    for i in 1..=n {
        let req = Request {
            id: i,
            kind: RequestKind::Put {
                key: key(i),
                value: value(i, len),
            },
            session: None,
        };
        write_frame(&mut w, TAG_REQUEST, &req.encode()).unwrap();
    }
    w.flush().unwrap();
    let (answers, last) = reader.join().unwrap();
    let flood_s = (last - started).as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    let (mut lp, mut fp, rss_max) = probe.join().unwrap();
    let mut kinds: BTreeMap<String, u64> = BTreeMap::new();
    for k in &answers {
        *kinds.entry(k.clone()).or_default() += 1;
    }
    let ok = kinds.get("Ok").copied().unwrap_or(0);

    // How long after the flood the leader answers a status request again
    // (each try waits up to 2 s).
    let flood_end = Instant::now();
    let recover_s = loop {
        if admin.status(leader, 0).is_ok() {
            break Some(flood_end.elapsed().as_secs_f64());
        }
        if flood_end.elapsed() > Duration::from_secs(300) {
            break None;
        }
    };
    let after = admin.leader(0).ok().map(|(l, s)| (l, s.term));
    let hwm = proc_kib(lpid, "VmHWM:");

    // Every put answered Ok is there with its value; none answered
    // Overloaded is.
    let mut present: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut cursor = key(0);
    let end = key(n + 1);
    loop {
        let kvs = c.scan(&cursor, Some(&end), 10_000).unwrap();
        let Some((last_key, _)) = kvs.last() else {
            break;
        };
        let mut next = last_key.clone();
        next.push(0);
        present.extend(kvs);
        cursor = next;
    }
    let (mut ok_missing, mut ok_wrong, mut refused_present) = (0u64, 0u64, 0u64);
    for i in 1..=n {
        let got = present.get(&key(i));
        match answers[(i - 1) as usize].as_str() {
            "Ok" => match got {
                None => ok_missing += 1,
                Some(v) if *v != value(i, len) => ok_wrong += 1,
                Some(_) => {}
            },
            "Overloaded" if got.is_some() => refused_present += 1,
            _ => {}
        }
    }

    // One put in flight at a time; a put that fails is retried and
    // counted, not timed.
    let mut lat: Vec<f64> = Vec::with_capacity(args.singles as usize);
    let mut single_errors = 0u64;
    let mut i = 0u64;
    while lat.len() < args.singles as usize {
        i += 1;
        let t = Instant::now();
        match c.put(format!("s{i:09}").as_bytes(), b"v") {
            Ok(()) => lat.push(t.elapsed().as_secs_f64() * 1e6),
            Err(_) => {
                single_errors += 1;
                assert!(single_errors < 1_000, "single puts keep failing");
            }
        }
    }
    lat.sort_by(f64::total_cmp);
    let q = |p: f64| lat[((lat.len() - 1) as f64 * p).round() as usize];

    let row = serde_json::json!({
        "label": args.label,
        "puts": n,
        "value_bytes": len,
        "leader": leader,
        "term": st.term,
        "after": after,
        "leader_kept": after == Some((leader, st.term)),
        "flood_s": flood_s,
        "answers": kinds,
        "ok_per_s": ok as f64 / flood_s,
        "ok_missing": ok_missing,
        "ok_wrong": ok_wrong,
        "refused_present": refused_present,
        "leader_status": lp.summary(),
        "follower_status": fp.summary(),
        "recover_s": recover_s,
        "leader_rss_kib": {"before": rss_before, "max_sampled": rss_max, "hwm": hwm},
        "single_put_us": {"p50": q(0.5), "p99": q(0.99)},
        "single_errors": single_errors,
    });
    println!("{row}");
    if let Some(p) = &args.out {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .unwrap();
        writeln!(f, "{row}").unwrap();
    }
}
