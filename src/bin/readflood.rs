//! A burst of pipelined linearizable gets against a 3-node shard.
//!
//! Starts 3 `rkv server` processes (production settings: 10 ms tick,
//! check-quorum on, fsync on), writes one key, then for each round:
//! pipelines `--gets` gets of that key on `--conns` connections to the
//! leader and times them, while a probe asks the leader and a follower for
//! their status every `--probe-ms`; records the Raft messages each replica
//! sent during the flood; then times `--singles` sequential gets. One JSON
//! line per round on stdout (and appended to `--out`).
//!
//! `cargo build --release --bins && target/release/readflood --rounds 1`

use clap::Parser;
use lsm::replicated::transport::{read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
use lsm::replicated::{
    Admin, ReadStats, Request, RequestKind, Response, ResponseBody, ShardMap, ShardedClient,
};
use std::collections::BTreeMap;
use std::fs;
use std::io::{BufWriter, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Parser)]
#[command(about = "Pipelined linearizable gets against a 3-node shard")]
struct Args {
    #[arg(long, default_value_t = 100_000)]
    gets: u64,
    #[arg(long, default_value_t = 1)]
    conns: u64,
    #[arg(long, default_value_t = 1)]
    rounds: u32,
    /// Sequential gets timed after each flood.
    #[arg(long, default_value_t = 2_000)]
    singles: u32,
    #[arg(long, default_value_t = 50)]
    probe_ms: u64,
    #[arg(long, default_value_t = 23_000)]
    base_port: u16,
    /// Label written into each JSON line (for example the commit).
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

fn spawn(rkv: &PathBuf, dir: &std::path::Path, id: u64, peers: &[String]) -> Proc {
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

fn stats(admin: &Admin, ids: &[u64]) -> BTreeMap<u64, ReadStats> {
    ids.iter()
        .filter_map(|id| admin.status(*id, 0).ok().map(|s| (*id, s.reads)))
        .collect()
}

fn main() {
    let args = Args::parse();
    let rkv = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .join("rkv");
    assert!(rkv.exists(), "build rkv first: {}", rkv.display());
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
    let _procs: Vec<Proc> = ids.iter().map(|i| spawn(&rkv, &dir, *i, &peers)).collect();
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

    for round in 0..args.rounds {
        let (leader, st) = admin.leader(0).unwrap();
        let follower = *ids.iter().find(|i| **i != leader).unwrap();
        let laddr = admin.map.shard_addr(leader, 0).unwrap();
        let before = stats(&admin, &ids);

        // The probe: leader and one follower, every probe_ms.
        let stop = Arc::new(AtomicBool::new(false));
        let probe = {
            let (stop, map) = (stop.clone(), admin.map.clone());
            let every = Duration::from_millis(args.probe_ms);
            thread::spawn(move || {
                let admin = Admin::new(map);
                let (mut lp, mut fp) = (Probe::default(), Probe::default());
                while !stop.load(Ordering::Relaxed) {
                    for (id, p) in [(leader, &mut lp), (follower, &mut fp)] {
                        let t = Instant::now();
                        match admin.status(id, 0) {
                            Ok(_) => p.ms.push(t.elapsed().as_secs_f64() * 1e3),
                            Err(_) => p.failed += 1,
                        }
                    }
                    thread::sleep(every);
                }
                (lp, fp)
            })
        };

        // The flood: gets split over conns connections, each pipelined.
        let per = args.gets / args.conns;
        let started = Instant::now();
        let flooders: Vec<_> = (0..args.conns)
            .map(|k| {
                let laddr = laddr.clone();
                thread::spawn(move || {
                    let s = TcpStream::connect(&laddr).unwrap();
                    s.set_nodelay(true).unwrap();
                    let mut r = s.try_clone().unwrap();
                    // A get answered `Overloaded` (admission control: the
                    // replica refused it before any work) is resent, as
                    // the library client does, until it has another answer.
                    let (resend, again) = std::sync::mpsc::channel::<u64>();
                    let reader = thread::spawn(move || {
                        // Answers other than the value, by kind.
                        let mut wrong: BTreeMap<String, u64> = BTreeMap::new();
                        let mut answered = 0;
                        while answered < per {
                            let (tag, payload) = read_frame(&mut r).unwrap();
                            let resp = (tag == TAG_RESPONSE)
                                .then(|| Response::decode(&payload))
                                .flatten();
                            if let Some(Response {
                                id,
                                body: ResponseBody::Overloaded,
                            }) = resp
                            {
                                resend.send(id).unwrap();
                                continue;
                            }
                            answered += 1;
                            let body = resp.map(|resp| resp.body);
                            if body != Some(ResponseBody::Value(Some(b"v".to_vec()))) {
                                let kind = body.map_or("undecodable".into(), |b| format!("{b:?}"));
                                let kind = kind.split(['(', ' ']).next().unwrap_or("").to_string();
                                *wrong.entry(kind).or_default() += 1;
                            }
                        }
                        (wrong, Instant::now())
                    });
                    let mut w = BufWriter::new(s);
                    let get = |id| Request {
                        id,
                        kind: RequestKind::Get {
                            key: b"k0".to_vec(),
                        },
                        session: None,
                    };
                    for i in 0..per {
                        write_frame(&mut w, TAG_REQUEST, &get(k * per + i + 1).encode()).unwrap();
                    }
                    w.flush().unwrap();
                    let mut resent = 0u64;
                    // Ends when the reader has every answer and drops its sender.
                    while let Ok(first) = again.recv() {
                        thread::sleep(Duration::from_millis(1));
                        for id in std::iter::once(first).chain(again.try_iter()) {
                            write_frame(&mut w, TAG_REQUEST, &get(id).encode()).unwrap();
                            resent += 1;
                        }
                        w.flush().unwrap();
                    }
                    let (wrong, t) = reader.join().unwrap();
                    (wrong, t, resent)
                })
            })
            .collect();
        let mut wrong: BTreeMap<String, u64> = BTreeMap::new();
        let mut last = started;
        let mut resent = 0;
        for f in flooders {
            let (w, t, n) = f.join().unwrap();
            resent += n;
            for (k, n) in w {
                *wrong.entry(k).or_default() += n;
            }
            last = last.max(t);
        }
        let flood_s = (last - started).as_secs_f64();
        stop.store(true, Ordering::Relaxed);
        let (mut lp, mut fp) = probe.join().unwrap();

        // How long after the flood the leader answers a status request
        // again (each try waits up to 2 s).
        let flood_end = Instant::now();
        let recover_s = loop {
            if admin.status(leader, 0).is_ok() {
                break Some(flood_end.elapsed().as_secs_f64());
            }
            if flood_end.elapsed() > Duration::from_secs(300) {
                break None;
            }
        };
        // Raft messages each replica sent from the flood's start until its
        // leader answers again: read only once it does, so a replica still
        // buried under the flood is not missed.
        let after = stats(&admin, &ids);
        let sent: BTreeMap<String, Option<u64>> = ids
            .iter()
            .map(|id| {
                let n = match (after.get(id), before.get(id)) {
                    (Some(a), Some(b)) => Some(a.since(b).msgs_out),
                    _ => None,
                };
                (id.to_string(), n)
            })
            .collect();
        let leader_msgs = sent.get(&leader.to_string()).copied().flatten();

        // One get in flight at a time; a get that fails is retried and
        // counted, not timed.
        let mut lat: Vec<f64> = Vec::with_capacity(args.singles as usize);
        let mut single_errors = 0u64;
        while lat.len() < args.singles as usize {
            let t = Instant::now();
            match c.get(b"k0") {
                Ok(v) => {
                    lat.push(t.elapsed().as_secs_f64() * 1e6);
                    assert_eq!(v.as_deref(), Some(&b"v"[..]));
                }
                Err(_) => {
                    single_errors += 1;
                    assert!(single_errors < 1_000, "single gets keep failing");
                }
            }
        }
        lat.sort_by(f64::total_cmp);
        let q = |p: f64| lat[((lat.len() - 1) as f64 * p).round() as usize];

        let row = serde_json::json!({
            "label": args.label,
            "round": round,
            "gets": per * args.conns,
            "conns": args.conns,
            "leader": leader,
            "term": st.term,
            "flood_s": flood_s,
            "gets_per_s": (per * args.conns) as f64 / flood_s,
            "wrong": wrong,
            "resent": resent,
            "leader_msgs_per_get": leader_msgs.map(|m| m as f64 / (per * args.conns) as f64),
            "msgs_out": sent,
            "leader_status": lp.summary(),
            "follower_status": fp.summary(),
            "recover_s": recover_s,
            "single_get_us": {"p50": q(0.5), "p99": q(0.99)},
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
}
