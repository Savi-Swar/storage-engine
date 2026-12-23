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

/// `rkv server` flags for the fsync setting: `--no-sync` unless the run
/// fsyncs its Raft log.
fn sync_flags(sync: bool) -> &'static [&'static str] {
    if sync {
        &[]
    } else {
        &["--no-sync"]
    }
}

/// Positions in a leg of the puts that got no answer.
fn missing_positions(got: &[bool]) -> Vec<usize> {
    got.iter()
        .enumerate()
        .filter(|(_, g)| !**g)
        .map(|(j, _)| j)
        .collect()
}

/// Whether a leg's end is an error. A stalled leg is shut down on purpose;
/// it is counted in `stalls`. A leg that broke on its own while running,
/// with puts still unanswered (`short`), is an error. A reader that took
/// the last answer just before the leg ended is blocked on the socket when
/// the shutdown wakes it; that is not a break.
fn leg_error(
    broken: bool,
    write_failed: bool,
    short: bool,
    stalled: bool,
    interrupted: bool,
) -> bool {
    (broken || write_failed) && short && !stalled && interrupted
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
    cmd.args(sync_flags(args.sync));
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
    /// Puts with no answer `DRAIN` after their leg stopped sending: the
    /// key and the value each would have written.
    unanswered: Vec<(Vec<u8>, Vec<u8>)>,
    /// Times this worker went to the shard's leader again: after a
    /// `NotLeader`, a stall (`STALL` with the window full and no answer)
    /// or a broken connection.
    reroutes: u64,
    stalls: u64,
    /// Answers in the counted window, by kind.
    window: BTreeMap<String, u64>,
    /// Answers that came after their leg was cut short (`NotLeader`, a
    /// stall, a break), by kind, and the latest of them (ms after the leg
    /// stopped sending).
    late: BTreeMap<String, u64>,
    late_max_ms: u64,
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

/// Most unanswered puts read back after a run.
const READBACK: usize = 5_000;

/// No answer for this long with the window full: ask for the leader again.
const STALL: Duration = Duration::from_secs(1);
/// How long a finished leg waits for its last answers: twice a server's
/// request timeout (500 ticks of 10 ms), after which a pending write is
/// answered `Timeout`.
const DRAIN: Duration = Duration::from_secs(10);

/// The value put `id` of worker `seed` writes: both in hex, then filler,
/// so a read-back can tell whether this exact put was applied.
fn value_of(seed: u64, id: u64, len: usize) -> Vec<u8> {
    let mut v = format!("{seed:016x}{id:016x}").into_bytes();
    v.extend((v.len()..len).map(|j| b'a' + (j % 26) as u8));
    v
}

/// What one leg's reader saw.
struct LegRead {
    /// Request ids answered.
    ids: Vec<u64>,
    counted: BTreeMap<String, u64>,
    late: BTreeMap<String, u64>,
    late_max_ms: u64,
    samples: BTreeMap<String, String>,
    broken: bool,
}

/// One worker: pipelined puts to random keys in the target's range until
/// `stop`. Each leg connects to the shard's current leader; a `NotLeader`
/// answer, a stall or a broken connection ends the leg, and the next one
/// asks for the leader again at once. A finished leg is drained in the
/// background for up to `DRAIN`, so its late answers are counted without
/// holding up the next leg. Request ids keep counting across legs.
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
    let mut res = ConnResult::default();
    let mut id = 0u64;
    let mut first = true;
    let mut closers = Vec::new();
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
        let ended = Arc::new(std::sync::OnceLock::<Instant>::new());
        let moved = Arc::new(AtomicBool::new(false));
        let reader = {
            let (sent, answered, ended, moved) =
                (sent.clone(), answered.clone(), ended.clone(), moved.clone());
            thread::spawn(move || {
                let mut out = LegRead {
                    ids: Vec::new(),
                    counted: BTreeMap::new(),
                    late: BTreeMap::new(),
                    late_max_ms: 0,
                    samples: BTreeMap::new(),
                    broken: false,
                };
                loop {
                    if ended.get().is_some()
                        && answered.load(Ordering::Acquire) == sent.load(Ordering::Acquire)
                    {
                        break;
                    }
                    let Ok(frame) = read_frame(&mut r) else {
                        out.broken = true;
                        break;
                    };
                    let now = Instant::now();
                    let k = match (frame.0 == TAG_RESPONSE)
                        .then(|| Response::decode(&frame.1))
                        .flatten()
                    {
                        Some(resp) => {
                            out.ids.push(resp.id);
                            let k = kind(&resp.body);
                            if k != "Ok" && !out.samples.contains_key(&k) {
                                let mut s = format!("{:?}", resp.body);
                                s.truncate(300);
                                out.samples.insert(k.clone(), s);
                            }
                            k
                        }
                        None => "undecodable".into(),
                    };
                    if k == "NotLeader" {
                        moved.store(true, Ordering::Release);
                    }
                    if let Some(e) = ended.get() {
                        let ms = now.saturating_duration_since(*e).as_millis() as u64;
                        out.late_max_ms = out.late_max_ms.max(ms);
                        *out.late.entry(k.clone()).or_default() += 1;
                    }
                    if now >= window.0 && now < window.1 {
                        *out.counted.entry(k).or_default() += 1;
                    }
                    answered.fetch_add(1, Ordering::AcqRel);
                }
                out
            })
        };
        let mut w = BufWriter::new(s.try_clone().unwrap());
        let first_id = id + 1;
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
                    value: value_of(t.seed, id, value),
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
        let _ = ended.set(Instant::now());
        let interrupted = !stop.load(Ordering::Relaxed);
        let (seed, lo) = (t.seed, t.lo);
        closers.push(thread::spawn(move || {
            let deadline = Instant::now() + DRAIN;
            while answered.load(Ordering::Acquire) < leg_sent
                && Instant::now() < deadline
                && !reader.is_finished()
            {
                thread::sleep(Duration::from_millis(5));
            }
            // Unblocks the reader if answers are still missing.
            let _ = s.shutdown(Shutdown::Both);
            let read = reader.join().unwrap();
            let mut got = vec![false; leg_sent as usize];
            for i in &read.ids {
                if (first_id..first_id + leg_sent).contains(i) {
                    got[(i - first_id) as usize] = true;
                }
            }
            let missing: Vec<(Vec<u8>, Vec<u8>)> = missing_positions(&got)
                .into_iter()
                .map(|j| {
                    let i = first_id + j as u64;
                    (
                        key(lo + splitmix(seed ^ i) % width),
                        value_of(seed, i, value),
                    )
                })
                .collect();
            let short = (read.ids.len() as u64) < leg_sent;
            let error =
                leg_error(read.broken, write_failed, short, stalled, interrupted).then(|| {
                    format!(
                        "leg to {laddr} broke with {} of {leg_sent} answered",
                        read.ids.len()
                    )
                });
            (leg_sent, read, missing, error, interrupted)
        }));
    }
    for c in closers {
        let (leg_sent, read, missing, error, interrupted) = c.join().unwrap();
        res.sent += leg_sent;
        res.answered += read.ids.len() as u64;
        res.unanswered.extend(missing);
        for (k, n) in read.counted {
            *res.window.entry(k).or_default() += n;
        }
        // Only a leg cut short (NotLeader, stall, break) has late answers
        // worth counting; the last leg's are the run's ordinary drain.
        if interrupted {
            for (k, n) in read.late {
                *res.late.entry(k).or_default() += n;
            }
            res.late_max_ms = res.late_max_ms.max(read.late_max_ms);
        }
        for (k, s) in read.samples {
            res.samples.entry(k).or_insert(s);
        }
        res.errors.extend(error);
    }
    res
}

fn main() {
    let args = Args::parse();
    assert!(args.shards >= 1 && args.conns >= 1 && args.depth >= 1);
    assert!(args.value >= 32, "--value must hold the 32-byte put tag");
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
    let (mut sent, mut answered, mut reroutes, mut stalls) = (0, 0, 0, 0);
    let mut unanswered: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut late: BTreeMap<String, u64> = BTreeMap::new();
    let mut late_max_ms = 0;
    let mut errors = Vec::new();
    let mut samples: BTreeMap<String, String> = BTreeMap::new();
    for r in &results {
        for (k, s) in &r.samples {
            samples.entry(k.clone()).or_insert_with(|| s.clone());
        }
        sent += r.sent;
        answered += r.answered;
        unanswered.extend(r.unanswered.iter().cloned());
        for (k, n) in &r.late {
            *late.entry(k.clone()).or_default() += n;
        }
        late_max_ms = late_max_ms.max(r.late_max_ms);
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
    // Read back puts that were never answered (up to READBACK of them):
    // was each one applied anyway?
    let mut readback: BTreeMap<&str, u64> = BTreeMap::new();
    let mut c = ShardedClient::new(map.clone());
    c.timeout = Duration::from_secs(30);
    for (k, v) in unanswered.iter().take(READBACK) {
        let class = match c.get(k) {
            Ok(Some(got)) if &got == v => "applied",
            Ok(Some(_)) => "other_value",
            Ok(None) => "absent",
            Err(_) => "read_failed",
        };
        *readback.entry(class).or_default() += 1;
    }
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
        "unanswered": unanswered.len(),
        "unanswered_readback": readback,
        "late_kinds": late,
        "late_max_ms": late_max_ms,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nodes_skip_fsync_unless_asked() {
        assert_eq!(sync_flags(false), ["--no-sync"]);
        assert!(sync_flags(true).is_empty());
    }

    #[test]
    fn every_unanswered_put_is_listed() {
        assert_eq!(missing_positions(&[true, false, true, false]), [1, 3]);
        assert!(missing_positions(&[true, true]).is_empty());
        assert_eq!(missing_positions(&[false; 3]), [0, 1, 2]);
    }

    #[test]
    fn a_leg_errs_only_when_it_broke_with_puts_missing() {
        // Broke (read or write) while running, puts missing: an error.
        assert!(leg_error(true, false, true, false, true));
        assert!(leg_error(false, true, true, false, true));
        // Every put answered: the reader was woken by the shutdown after
        // the last answer, not a break (the race the v1 and v3 jobs logged).
        assert!(!leg_error(true, false, false, false, true));
        assert!(!leg_error(false, true, false, false, true));
        // Stalled legs are shut down on purpose and counted as stalls.
        assert!(!leg_error(true, false, true, true, true));
        // The run's last leg, ended by the stop flag.
        assert!(!leg_error(true, false, true, false, false));
        // Not broken at all.
        assert!(!leg_error(false, false, true, false, true));
    }
}
