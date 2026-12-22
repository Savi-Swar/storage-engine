//! Replicated write throughput on one machine, for exploration.
//!
//! Starts 3 `rkv server` processes from `--rkv`, with the Raft log not
//! fsynced unless `--sync` (the engine's WAL is written and, as always under
//! `rkv`, not fsynced). Splits the key space into `--shards` shards, every one
//! replicated on all 3 nodes. Then opens `--conns` connections to each shard's
//! leader and pipelines puts of `--value`-byte values on each, keeping at
//! most `--depth` unanswered. Keys are random within the shard's range.
//! A connection that gets `NotLeader`, stalls or breaks goes to the shard's
//! leader again; the JSON counts those reroutes, the puts left unanswered
//! and each shard's Raft term before and after (a rise is an election).
//!
//! The run lasts `--warmup` plus `--secs` seconds. Only answers that arrive
//! in the last `--secs` are counted, by kind. It also records each node's and
//! this process's CPU ticks over that window (Linux `/proc`, 100 per second
//! on the runners) and which node led each shard. One JSON line goes to
//! stdout and is appended to `--out`.
//!
//! The harness speaks only the wire protocol, so it can drive an `rkv` built
//! from another commit (`--rkv`).
//!
//! `cargo build --release --bins && target/release/clusterload --shards 3`

use clap::Parser;
use lsm::replicated::transport::{read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
use lsm::replicated::{
    Admin, Request, RequestKind, Response, ResponseBody, ShardMap, ShardedClient,
};
use std::collections::BTreeMap;
use std::fs;
use std::io::{BufWriter, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Parser)]
#[command(about = "Pipelined puts against 3 nodes split into --shards shards")]
struct Args {
    #[arg(long, default_value_t = 1)]
    shards: u64,
    /// Connections per shard leader.
    #[arg(long, default_value_t = 1)]
    conns: usize,
    /// Most unanswered puts per connection.
    #[arg(long, default_value_t = 64)]
    depth: u64,
    #[arg(long, default_value_t = 100)]
    value: usize,
    /// Seconds counted, after the warmup.
    #[arg(long, default_value_t = 10.0)]
    secs: f64,
    #[arg(long, default_value_t = 2.0)]
    warmup: f64,
    /// Fsync the Raft log (production). Off by default: no fsync anywhere,
    /// as in the single-node fill rows.
    #[arg(long)]
    sync: bool,
    /// Passed to every `rkv server` (its default when absent).
    #[arg(long)]
    election_tick: Option<u64>,
    /// Node i listens on base + 100 * (i - 1), shard s on that + s.
    #[arg(long, default_value_t = 24_000)]
    base_port: u16,
    #[arg(long)]
    rkv: Option<PathBuf>,
    #[arg(long)]
    dir: Option<PathBuf>,
    #[arg(long, default_value = "")]
    label: String,
    #[arg(long)]
    out: Option<PathBuf>,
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

fn spawn(rkv: &Path, dir: &Path, id: u64, peers: &[String], args: &Args) -> Proc {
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
    if !args.sync {
        cmd.arg("--no-sync");
    }
    if let Some(e) = args.election_tick {
        cmd.arg("--election-tick").arg(e.to_string());
    }
    for p in peers {
        cmd.arg("--peer").arg(p);
    }
    Proc(cmd.spawn().expect("spawn rkv"))
}

/// Key for position `x` of the u64 key space: "c" then 16 lowercase hex
/// digits, so keys sort as `x` does. Hex, not raw bytes: the server refuses
/// any key containing two zero bytes in a row (transaction rows use them).
fn key(x: u64) -> Vec<u8> {
    format!("c{x:016x}").into_bytes()
}

/// The position a shard boundary stands for: "" is the start (or the end,
/// for an upper bound).
fn pos(bound: &[u8], upper: bool) -> u64 {
    if bound.is_empty() {
        return if upper { u64::MAX } else { 0 };
    }
    let s = std::str::from_utf8(bound).expect("utf-8 bound");
    assert!(
        s.len() == 17 && s.starts_with('c'),
        "unexpected bound {s:?}"
    );
    u64::from_str_radix(&s[1..], 16).expect("hex bound")
}

fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// utime + stime of a process, in clock ticks (Linux only).
fn cpu_ticks(pid: &str) -> Option<u64> {
    let s = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // Fields after the parenthesised command name; utime and stime are
    // the 14th and 15th fields overall.
    let rest = &s[s.rfind(')')? + 2..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    Some(f.get(11)?.parse::<u64>().ok()? + f.get(12)?.parse::<u64>().ok()?)
}

/// The kind of an answer, by its variant name.
fn kind(body: &ResponseBody) -> String {
    let s = format!("{body:?}");
    s.split(['(', ' ', '{']).next().unwrap_or("").to_string()
}

#[derive(Default)]
struct ConnResult {
    sent: u64,
    answered: u64,
    /// Puts sent on a connection that was given up before answering them.
    unanswered: u64,
    /// Times this worker went to the shard's leader again: after a
    /// `NotLeader`, a stall (`STALL` with the window full and no answer)
    /// or a broken connection.
    reroutes: u64,
    stalls: u64,
    /// Answers in the counted window, by kind.
    window: BTreeMap<String, u64>,
    /// The first answer of each kind other than `Ok`, in full.
    samples: BTreeMap<String, String>,
    errors: Vec<String>,
}

/// What one worker drives: a shard (found through `map`), its key range
/// [lo, hi), and the seed for its keys.
struct Target {
    shard: u64,
    map: ShardMap,
    lo: u64,
    hi: u64,
    seed: u64,
}

/// No answer for this long with the window full: ask for the leader again.
const STALL: Duration = Duration::from_secs(1);
/// How long a leg waits for its unanswered puts once it stops sending.
const DRAIN: Duration = Duration::from_secs(2);

/// One worker: pipelined puts to random keys in the target's range until
/// `stop`. Each leg connects to the shard's current leader; a `NotLeader`
/// answer, a stall or a broken connection ends the leg, and the next one
/// asks for the leader again. Request ids keep counting across legs.
fn drive(
    t: Target,
    depth: u64,
    value: usize,
    window: (Instant, Instant),
    stop: Arc<AtomicBool>,
) -> ConnResult {
    let mut admin = Admin::new(t.map.clone());
    admin.timeout = Duration::from_secs(5);
    let width = t.hi - t.lo;
    let val: Vec<u8> = (0..value).map(|j| (j % 251) as u8).collect();
    let mut res = ConnResult::default();
    let mut id = 0u64;
    let mut first = true;
    while !stop.load(Ordering::Relaxed) {
        if !first {
            res.reroutes += 1;
        }
        first = false;
        let laddr = match admin.leader(t.shard) {
            Ok((n, _)) => t.map.shard_addr(n, t.shard).unwrap(),
            Err(e) => {
                res.errors.push(format!("leader of {}: {e:?}", t.shard));
                thread::sleep(Duration::from_millis(50));
                continue;
            }
        };
        let s = match TcpStream::connect(&laddr) {
            Ok(s) => s,
            Err(e) => {
                res.errors.push(format!("connect {laddr}: {e}"));
                thread::sleep(Duration::from_millis(50));
                continue;
            }
        };
        s.set_nodelay(true).unwrap();
        let mut r = s.try_clone().unwrap();
        let sent = Arc::new(AtomicU64::new(0));
        let answered = Arc::new(AtomicU64::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let moved = Arc::new(AtomicBool::new(false));
        let reader = {
            let (sent, answered, done, moved) =
                (sent.clone(), answered.clone(), done.clone(), moved.clone());
            thread::spawn(move || {
                let mut counted: BTreeMap<String, u64> = BTreeMap::new();
                let mut samples: BTreeMap<String, String> = BTreeMap::new();
                let mut broken = false;
                loop {
                    if done.load(Ordering::Acquire)
                        && answered.load(Ordering::Acquire) == sent.load(Ordering::Acquire)
                    {
                        break;
                    }
                    let Ok(frame) = read_frame(&mut r) else {
                        broken = true;
                        break;
                    };
                    let now = Instant::now();
                    let k = match (frame.0 == TAG_RESPONSE)
                        .then(|| Response::decode(&frame.1))
                        .flatten()
                    {
                        Some(resp) => {
                            let k = kind(&resp.body);
                            if k != "Ok" && !samples.contains_key(&k) {
                                let mut s = format!("{:?}", resp.body);
                                s.truncate(300);
                                samples.insert(k.clone(), s);
                            }
                            k
                        }
                        None => "undecodable".into(),
                    };
                    if k == "NotLeader" {
                        moved.store(true, Ordering::Release);
                    }
                    if now >= window.0 && now < window.1 {
                        *counted.entry(k).or_default() += 1;
                    }
                    answered.fetch_add(1, Ordering::AcqRel);
                }
                (counted, samples, broken)
            })
        };
        let mut w = BufWriter::new(s.try_clone().unwrap());
        let mut leg_sent = 0u64;
        let mut last_progress = (0u64, Instant::now());
        let mut write_failed = false;
        let mut stalled = false;
        while !stop.load(Ordering::Relaxed) && !moved.load(Ordering::Acquire) {
            let a = answered.load(Ordering::Acquire);
            if a != last_progress.0 {
                last_progress = (a, Instant::now());
            }
            if leg_sent - a >= depth {
                if w.flush().is_err() {
                    write_failed = true;
                    break;
                }
                if last_progress.1.elapsed() > STALL {
                    res.stalls += 1;
                    stalled = true;
                    break;
                }
                thread::yield_now();
                continue;
            }
            id += 1;
            leg_sent += 1;
            let req = Request {
                id,
                kind: RequestKind::Put {
                    key: key(t.lo + splitmix(t.seed ^ id) % width),
                    value: val.clone(),
                },
                session: None,
            };
            if write_frame(&mut w, TAG_REQUEST, &req.encode()).is_err() {
                write_failed = true;
                break;
            }
            sent.store(leg_sent, Ordering::Release);
            if leg_sent.is_multiple_of(16) && w.flush().is_err() {
                write_failed = true;
                break;
            }
        }
        let _ = w.flush();
        drop(w);
        done.store(true, Ordering::Release);
        let deadline = Instant::now() + DRAIN;
        while answered.load(Ordering::Acquire) < leg_sent && Instant::now() < deadline {
            if reader.is_finished() {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        // Unblocks the reader if answers are still missing.
        let _ = s.shutdown(Shutdown::Both);
        let (counted, samples, broken) = reader.join().unwrap();
        let a = answered.load(Ordering::Acquire);
        res.sent += leg_sent;
        res.answered += a;
        res.unanswered += leg_sent - a;
        for (k, n) in counted {
            *res.window.entry(k).or_default() += n;
        }
        for (k, s) in samples {
            res.samples.entry(k).or_insert(s);
        }
        // A stalled leg is shut down on purpose; it is counted in `stalls`.
        if (broken || write_failed) && !stalled && !stop.load(Ordering::Relaxed) && a < leg_sent {
            res.errors
                .push(format!("leg to {laddr} broke after {a} of {leg_sent}"));
        }
    }
    res
}

fn main() {
    let args = Args::parse();
    assert!(args.shards >= 1 && args.conns >= 1 && args.depth >= 1);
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
    let procs: Vec<Proc> = ids
        .iter()
        .map(|i| spawn(&rkv, &dir, *i, &peers, &args))
        .collect();
    let pids: BTreeMap<u64, String> = ids
        .iter()
        .zip(&procs)
        .map(|(i, p)| (*i, p.0.id().to_string()))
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
    let step = u64::MAX / args.shards;
    for j in 1..args.shards {
        c.split(&key(j * step)).unwrap();
    }
    let map = c.map().clone();
    assert_eq!(map.shards.len() as u64, args.shards, "split count");
    let admin = Admin::new(map.clone());
    let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
    let mut terms_before: BTreeMap<u64, u64> = BTreeMap::new();
    for d in &map.shards {
        let (leader, st) = admin.leader(d.id).unwrap();
        leaders.insert(d.id, leader);
        terms_before.insert(d.id, st.term);
    }

    let stop = Arc::new(AtomicBool::new(false));
    let t0 = Instant::now();
    let w0 = t0 + Duration::from_secs_f64(args.warmup);
    let w1 = w0 + Duration::from_secs_f64(args.secs);
    let mut handles = Vec::new();
    for d in &map.shards {
        for k in 0..args.conns {
            let target = Target {
                shard: d.id,
                map: map.clone(),
                lo: pos(&d.start, false),
                hi: pos(&d.end, true),
                seed: splitmix((d.id << 20) ^ k as u64),
            };
            let (depth, value, stop) = (args.depth, args.value, stop.clone());
            handles.push(thread::spawn(move || {
                drive(target, depth, value, (w0, w1), stop)
            }));
        }
    }
    thread::sleep(w0.saturating_duration_since(Instant::now()));
    let me = std::process::id().to_string();
    let before: BTreeMap<String, Option<u64>> = pids
        .iter()
        .map(|(i, p)| (format!("n{i}"), cpu_ticks(p)))
        .chain([("client".to_string(), cpu_ticks(&me))])
        .collect();
    thread::sleep(w1.saturating_duration_since(Instant::now()));
    let after: BTreeMap<String, Option<u64>> = pids
        .iter()
        .map(|(i, p)| (format!("n{i}"), cpu_ticks(p)))
        .chain([("client".to_string(), cpu_ticks(&me))])
        .collect();
    stop.store(true, Ordering::Relaxed);
    let results: Vec<ConnResult> = handles.into_iter().map(|h| h.join().unwrap()).collect();

    let mut kinds: BTreeMap<String, u64> = BTreeMap::new();
    let (mut sent, mut answered, mut unanswered, mut reroutes, mut stalls) = (0, 0, 0, 0, 0);
    let mut errors = Vec::new();
    let mut samples: BTreeMap<String, String> = BTreeMap::new();
    for r in &results {
        for (k, s) in &r.samples {
            samples.entry(k.clone()).or_insert_with(|| s.clone());
        }
        sent += r.sent;
        answered += r.answered;
        unanswered += r.unanswered;
        reroutes += r.reroutes;
        stalls += r.stalls;
        for (k, n) in &r.window {
            *kinds.entry(k.clone()).or_default() += n;
        }
        errors.extend(r.errors.iter().cloned());
    }
    let ok = kinds.get("Ok").copied().unwrap_or(0);
    // A term past the first one is at least one election during the run.
    let mut terms_after: BTreeMap<u64, Option<u64>> = BTreeMap::new();
    for d in &map.shards {
        terms_after.insert(d.id, admin.leader(d.id).ok().map(|(_, st)| st.term));
    }
    errors.truncate(20);
    let cpu: BTreeMap<String, Option<u64>> = before
        .iter()
        .map(|(k, b)| (k.clone(), b.zip(after[k]).map(|(b, a)| a - b)))
        .collect();
    let line = serde_json::json!({
        "label": args.label,
        "shards": args.shards,
        "conns": args.conns,
        "depth": args.depth,
        "value": args.value,
        "secs": args.secs,
        "warmup": args.warmup,
        "sync": args.sync,
        "election_tick": args.election_tick,
        "leaders": leaders,
        "terms_before": terms_before,
        "terms_after": terms_after,
        "ok": ok,
        "ok_per_sec": ok as f64 / args.secs,
        "window_kinds": kinds,
        "sent": sent,
        "answered": answered,
        "unanswered": unanswered,
        "reroutes": reroutes,
        "stalls": stalls,
        "errors": errors,
        "samples": samples,
        "cpu_ticks": cpu,
    });
    println!("{line}");
    if let Some(p) = &args.out {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .unwrap();
        writeln!(f, "{line}").unwrap();
    }
    drop(procs);
}
