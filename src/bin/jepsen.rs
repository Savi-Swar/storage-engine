//! Layer-2 fault-injection harness: real `rkv` processes on localhost,
//! real clients, real faults (SIGKILL + restart, SIGSTOP/SIGCONT, symmetric
//! partitions and disk stalls through each node's chaos endpoint), and a
//! linearizability check of the whole client history at the end.
//!
//! ```text
//! jepsen --nodes 3 --duration 30 --clients 4 --keys 5 --nemesis kill,pause,partition,stall
//! ```
//!
//! The `learner` nemesis (not in the default set) starts one spare node
//! that holds nothing. Each time it fires, it adds the spare to shard 0 as
//! a Raft learner, cuts the shard's leader and the learner off from the
//! other voters for 1 to 4 s, heals, and removes the learner again. A
//! leader that counts the learner's heartbeat replies toward a read quorum
//! confirms reads with only itself and the learner while the majority
//! elects a new leader and takes writes: stale reads. `--no-check-quorum`
//! keeps the cut-off leader leading for the whole cut instead of about
//! 150 ms, so such a bug cannot hide in the step-down race; reads must be
//! linearizable either way.
//!
//! The `skew` nemesis (not in the default set) steps one node's wall clock
//! to a new offset from the host's, anywhere in ±10 minutes, through its
//! chaos endpoint; the monotonic clock is untouched. The offset is the
//! node's until the next step, as a host's stepped clock would be: a
//! restart after a kill starts with it (`rkv --clock-skew-ms`). The final
//! heal sets every offset back to zero. Shard 0's leader puts its clock
//! into each timestamp it hands out, so a step forward on that leader
//! makes every open transaction's lock look expired at once.
//!
//! The `split` nemesis (register mode, not in the default set) splits
//! shard 0 at a register key and, on its next turn, merges the right half
//! back, while every register client routes through its own
//! `ShardedClient` that learns the splits only from `WrongShard` replies
//! (its map goes stale on every split), and a reader pinned to each node's
//! shard 0 reads through followers. A key read across a split must still
//! be linearizable: a read admitted before a split and served after it,
//! or a client whose map has holes, must never return a wrong value. The
//! run merges back to one shard before the final-state check. Each split
//! takes a new shard id (and port), so nodes sit `SPLIT_PORTS` apart and a
//! run splits at most `SPLIT_PORTS - 1` times. Partitions and stalls reach
//! shard 0's servers only; kills and pauses hit every shard of a node.
//!
//! `--txn` switches to cross-shard transactions: the cluster is split into
//! two shards at "m", clients run bank transfers between accounts on both
//! shards and read-only audits of every balance, and the history is checked
//! for snapshot isolation (`lsm::si_check`) and a constant total.
//!
//! Writes `results/jepsen/<timestamp>.json` (machine, load average before
//! and after, parameters, nemesis schedule, per-op statistics, verdict).
//! Exits 1 on a violation, 2 on a final-state disagreement, 3 when
//! inconclusive (including a checker that ran out of search budget, which is
//! never reported as a violation), 4 when the run is invalid: a node did not
//! answer at the start or after the final heal, or exited without the
//! nemesis killing it (`node_problems`). Needs the `rkv` binary next to
//! itself.

use clap::Parser;
use lsm::linearizability::{
    check_kv, check_kv_by_key, combined_verdict, compare_searches, definite_violations,
    format_event, parse_event, refused_segments, CheckError, Definite, Event, FailedSegment, Op,
    BUDGET,
};
use lsm::replicated::shard::shard_addr;
use lsm::replicated::{
    Admin, Client, ClientError, RequestKind, ResponseBody, ShardMap, ShardedClient, TxnError,
};
use lsm::si_check::{check_si, TxnRecord};
use lsm::zone_check::zone_check;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Ports per node with the split nemesis (one per shard id it can create).
const SPLIT_PORTS: u16 = 64;

/// A register client: the plain one for shard 0, or one routing over a
/// shard map (the split nemesis).
trait Register: Send {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError>;
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError>;
}

impl Register for Client {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        Client::get(self, key)
    }
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        Client::put(self, key, value)
    }
}

impl Register for ShardedClient {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        ShardedClient::get(self, key)
    }
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        ShardedClient::put(self, key, value)
    }
}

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
    /// Comma-separated subset of kill,pause,partition,stall,learner,skew;
    /// "none" for a control run.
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
    /// Cross-shard transaction mode (see the module docs).
    #[arg(long)]
    txn: bool,
    /// Accounts in `--txn` mode, alternating between the two shards.
    #[arg(long, default_value_t = 8)]
    accounts: usize,
    /// Each node keeps its most recent this-many MiB of request handling
    /// in `trace.*` files beside its data (`rkv server --trace-mb`); 0
    /// keeps none. The campaign uploads them with a failed chunk.
    #[arg(long, default_value_t = 0)]
    trace_mb: u64,
    /// Start every node with Raft check-quorum off (see the module docs).
    #[arg(long)]
    no_check_quorum: bool,
    /// `--txn`: how long a transaction's locks live before a reader may roll
    /// it back. Short TTLs make readers roll back live transactions, so
    /// their commits must see the rollback and abort.
    #[arg(long, default_value_t = lsm::replicated::client::TXN_LOCK_TTL_MS)]
    lock_ttl_ms: u64,
    /// Register mode: add one reader per voter that never leaves its node
    /// (always on with the learner nemesis), so followers and deposed
    /// leaders serve reads too, not only the current leader.
    #[arg(long)]
    pinned_readers: bool,
    /// Register mode: save the client history beside the report as
    /// `<timestamp>.history`, written before the check starts, one event
    /// per line (`key op value invoke respond result`, `-` for none).
    #[arg(long)]
    save_history: bool,
    /// Check a saved history instead of running a cluster, to validate
    /// the checker: each key's verdict, and what the history shows on its
    /// face without any search (absent reads, stale reads, lost writes).
    /// Prints one JSON object. Exits 1 if a key with such a violation
    /// passes, or if `--reference` disagrees on any segment; else 0,
    /// whatever the history's own verdict.
    #[arg(long)]
    recheck: Option<PathBuf>,
    /// With `--recheck`: also run the search the checker replaced on every
    /// segment of at most `--reference-max` events, and compare. (It is
    /// cubic in a segment's length; whole histories are out of its reach.)
    #[arg(long)]
    reference: bool,
    #[arg(long, default_value_t = 1000)]
    reference_max: usize,
    /// With `--recheck`, on a history that checks: plant this many
    /// violations in it, one at a time (a read answered absent, a read
    /// answered with an overwritten value, an acknowledged write no read
    /// sees again), and count how many the checker refuses. Exit 1 if it
    /// passes one. `--seed` picks where.
    #[arg(long, default_value_t = 0)]
    plant: usize,
    /// With `--recheck`: the search's state budget per segment. A chunk the
    /// checker left undecided ("unknown") is not a pass; its saved history
    /// is checked again here with a larger budget until it has a verdict.
    /// Memory grows with it: about 128 bytes per state of budget.
    #[arg(long, default_value_t = BUDGET)]
    budget: usize,
    /// With `--recheck`: write each key's first failing segment of at
    /// most 400 events here, as `<history name>-key<k>.segment`.
    #[arg(long)]
    segments_out: Option<PathBuf>,
}

struct Node {
    id: u64,
    addr: String,
    dir: PathBuf,
    child: Option<Child>,
    paused: bool,
    /// The learner nemesis's spare: starts empty and waits to be added.
    join: bool,
    /// This node's wall clock, in milliseconds from the host's (the skew
    /// nemesis); a restart keeps it.
    skew_ms: i64,
}

struct Cluster {
    nodes: Vec<Node>,
    /// Nodes that exited without being killed by the nemesis (a failed
    /// start, a crash): such a run had fewer nodes than it claims.
    exits: Vec<String>,
    rkv: PathBuf,
    peers: Vec<String>,
    tick_ms: u64,
    trace_mb: u64,
    check_quorum: bool,
}

impl Cluster {
    fn spawn(&mut self, idx: usize) {
        let n = &mut self.nodes[idx];
        // Appended, not truncated: a restart must keep what the killed
        // process logged.
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(n.dir.join(format!("node{}.log", n.id)))
            .expect("log file");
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
            .arg("--trace-mb")
            .arg(self.trace_mb.to_string())
            .stdout(Stdio::null())
            .stderr(log);
        if !self.check_quorum {
            cmd.arg("--no-check-quorum");
        }
        if n.skew_ms != 0 {
            cmd.arg(format!("--clock-skew-ms={}", n.skew_ms));
        }
        for p in &self.peers {
            cmd.arg("--peer").arg(p);
        }
        if n.join {
            cmd.arg("--join")
                .arg("--peer")
                .arg(format!("{}={}", n.id, n.addr));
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

    /// Notice nodes that exited on their own since the last call, and
    /// forget their process so the nemesis and the final heal restart them.
    fn reap(&mut self, at: Duration) {
        for n in &mut self.nodes {
            let Some(c) = n.child.as_mut() else { continue };
            if let Ok(Some(st)) = c.try_wait() {
                let log =
                    fs::read_to_string(n.dir.join(format!("node{}.log", n.id))).unwrap_or_default();
                let tail: Vec<&str> = log.lines().rev().take(3).collect();
                let tail: Vec<&str> = tail.into_iter().rev().collect();
                let msg = format!(
                    "node {} exited on its own ({st}) by {:.1} s: {}",
                    n.id,
                    at.as_secs_f64(),
                    tail.join(" | ")
                );
                eprintln!("{msg}");
                self.exits.push(msg);
                n.child = None;
                n.paused = false;
            }
        }
    }

    fn alive(&self, idx: usize) -> bool {
        self.nodes[idx].child.is_some()
    }

    fn addrs(&self) -> Vec<String> {
        self.nodes.iter().map(|n| n.addr.clone()).collect()
    }
}

impl Stats {
    fn reject(&mut self, op: &str, e: &ClientError) {
        self.rejected += 1;
        let text = e.to_string();
        let kind = text
            .split(|c: char| c.is_ascii_digit() || c == '[')
            .next()
            .unwrap_or_default()
            .trim();
        *self
            .rejected_kinds
            .entry(format!("{op}: {kind}"))
            .or_default() += 1;
    }
}

#[derive(Default, serde::Serialize)]
struct Stats {
    writes_ok: u64,
    writes_unresponded: u64,
    reads_ok: u64,
    reads_unresponded: u64,
    rejected: u64,
    /// The rejections by kind: `write` or `read`, then the error's text up
    /// to its first digit (so one line per reply kind, not per key).
    rejected_kinds: BTreeMap<String, u64>,
    txn_committed: u64,
    txn_conflicts: u64,
    txn_unknown: u64,
    txn_audits: u64,
    txn_read_failed: u64,
    txn_begin_failed: u64,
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

/// Firings of the negative control's bug, per kind, added up over the
/// nodes: each node logs `RKV_BREAK <what> fired <n> times` at powers of
/// two (`lsm::broken_fired`), and this takes the largest per node and
/// kind. A lower bound: within a factor of two for one process, looser
/// for a node restarted mid-run, whose earlier processes' counts are
/// dropped. A kind absent from every log never fired.
fn break_fired(dirs: &[(u64, PathBuf)]) -> BTreeMap<String, u64> {
    let mut total = BTreeMap::new();
    for (id, dir) in dirs {
        let log = fs::read_to_string(dir.join(format!("node{id}.log"))).unwrap_or_default();
        let mut node: BTreeMap<String, u64> = BTreeMap::new();
        for line in log.lines() {
            let Some(rest) = line.strip_prefix("RKV_BREAK ") else {
                continue;
            };
            let Some((what, n)) = rest.rsplit_once(" fired ") else {
                continue;
            };
            let Some(n) = n.strip_suffix(" times").and_then(|n| n.parse::<u64>().ok()) else {
                continue;
            };
            let e = node.entry(what.to_string()).or_insert(0);
            *e = (*e).max(n);
        }
        for (what, n) in node {
            *total.entry(what).or_insert(0) += n;
        }
    }
    total
}

/// Apply errors the nodes answered, counted from their logs (one
/// `APPLY-ERROR` line per replica that applied the entry). Admission is
/// meant to refuse such a request before it reaches the log, so any at
/// all fails the run.
fn apply_errors(dirs: &[(u64, PathBuf)]) -> u64 {
    dirs.iter()
        .map(|(id, dir)| {
            fs::read_to_string(dir.join(format!("node{id}.log")))
                .unwrap_or_default()
                .lines()
                .filter(|l| l.contains(lsm::replicated::APPLY_ERROR_MARK))
                .count() as u64
        })
        .sum()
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

/// This process's peak resident set so far, in MiB (Linux only: VmHWM).
fn peak_rss_mb() -> Option<u64> {
    let s = fs::read_to_string("/proc/self/status").ok()?;
    let kb: u64 = s
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    Some(kb / 1024)
}

/// One search's verdict on one key, for `--recheck`.
fn recheck_verdict(r: &Result<usize, FailedSegment>, seconds: f64) -> serde_json::Value {
    let definite = |d: &Definite| {
        serde_json::json!({ "absent_reads": d.absent_reads, "stale_reads": d.stale_reads,
                            "lost_writes": d.lost_writes })
    };
    match r {
        Ok(segments) => serde_json::json!({ "verdict": "linearizable", "segments": segments,
                                            "seconds": seconds }),
        Err(f) => serde_json::json!({
            "verdict": if f.error.is_violation() { "not linearizable" } else { "unknown" },
            "seconds": seconds,
            "failed_segment": {
                "events": f.events.len(),
                // Events of this key after the segment: the walk stops at
                // a refusal, so this search did not look at them.
                "events_after": f.after,
                "starts": f.starts,
                // What this segment shows on its face, given the values
                // the register could hold when it began.
                "definite": definite(&definite_violations(
                    &f.events,
                    Some(&f.starts.iter().copied().collect()),
                )),
            },
        }),
    }
}

/// One planted violation: `events` with a read or a write's reads changed
/// so that the history is no longer linearizable. None if this pick left
/// it linearizable; the zone test decides, which needs no search.
fn plant_one(events: &[Event], kind: usize, rng: &mut StdRng) -> Option<Vec<Event>> {
    let mut h = events.to_vec();
    let acked: Vec<usize> = (0..h.len())
        .filter(|&i| matches!(h[i].op, Op::Write(_)) && h[i].respond.is_some())
        .collect();
    let reads: Vec<usize> = (0..h.len())
        .filter(|&i| matches!(h[i].op, Op::Read) && h[i].result.is_some_and(|v| v != 0))
        .collect();
    if acked.len() < 8 || reads.is_empty() {
        return None;
    }
    let value = |h: &[Event], i: usize| match h[i].op {
        Op::Write(v) => v,
        Op::Read => unreachable!(),
    };
    match kind {
        // A read answered absent.
        0 => h[reads[rng.gen_range(0..reads.len())]].result = Some(0),
        // A read answered with a value a few acknowledged writes old.
        1 => {
            let r = reads[rng.gen_range(0..reads.len())];
            let before: Vec<usize> = acked
                .iter()
                .copied()
                .filter(|&w| h[w].respond.unwrap() < h[r].invoke)
                .collect();
            let back = rng.gen_range(3..8);
            let w = *before.get(before.len().checked_sub(back)?)?;
            h[r].result = Some(value(&h, w));
        }
        // An acknowledged write no read sees: every read of its value
        // answers with the value of a write acknowledged before it began.
        2 => {
            let at = rng.gen_range(4..acked.len());
            let (w, old) = (acked[at], acked[at - 3]);
            if h[old].respond.unwrap() >= h[w].invoke {
                return None;
            }
            let (lost, prev) = (value(&h, w), value(&h, old));
            for e in h.iter_mut() {
                if matches!(e.op, Op::Read) && e.result == Some(lost) {
                    e.result = Some(prev);
                }
            }
        }
        // A read answered with the value of a write invoked near it, before
        // or after. Often still linearizable (then not planted); when not,
        // it is usually nothing the oracle's three shapes cover.
        _ => {
            let r = reads[rng.gen_range(0..reads.len())];
            let mut writes: Vec<(u64, u64)> = (0..h.len())
                .filter(|&i| matches!(h[i].op, Op::Write(_)))
                .map(|i| (h[i].invoke, value(&h, i)))
                .collect();
            writes.sort_unstable();
            let near = writes.partition_point(|(at, _)| *at <= h[r].invoke);
            let pick = (near + rng.gen_range(0..9)).saturating_sub(5);
            let v = writes[pick.min(writes.len() - 1)].1;
            if h[r].result == Some(v) {
                return None;
            }
            h[r].result = Some(v);
        }
    }
    (!zone_check(&h, 0)).then_some(h)
}

/// `--recheck --plant N`: the checker must refuse every planted violation.
fn plant(
    by_key: &BTreeMap<u64, Vec<Event>>,
    n: usize,
    seed: u64,
    reference_max: usize,
) -> (serde_json::Value, bool) {
    const KINDS: [&str; 4] = ["absent read", "stale read", "lost write", "nearby value"];
    let mut rng = StdRng::seed_from_u64(seed);
    let keys: Vec<u64> = by_key.keys().copied().collect();
    let (mut planted, mut refused) = ([0usize; 4], [0usize; 4]);
    // Planted violations the oracle's three shapes do not cover, and how
    // many of those sat in segments too long for the replaced search.
    let (mut unshaped, mut unshaped_long) = (0usize, 0usize);
    let (mut passed, mut long, mut longest, mut tries) = (Vec::new(), 0usize, 0usize, 0usize);
    while planted.iter().sum::<usize>() < n && tries < n * 50 {
        tries += 1;
        let kind = tries % 4;
        if planted[kind] > n / 4 {
            continue;
        }
        let key = keys[rng.gen_range(0..keys.len())];
        let Some(h) = plant_one(&by_key[&key], kind, &mut rng) else {
            continue;
        };
        planted[kind] += 1;
        let shaped = definite_violations(&h, None).any();
        unshaped += usize::from(!shaped);
        let keyed: Vec<(u64, Event)> = h.into_iter().map(|e| (key, e)).collect();
        match check_kv_by_key(&keyed, BUDGET).remove(&key).unwrap() {
            Err(f) if f.error.is_violation() => {
                refused[kind] += 1;
                long += usize::from(f.events.len() > reference_max);
                unshaped_long += usize::from(!shaped && f.events.len() > reference_max);
                longest = longest.max(f.events.len());
            }
            other => passed.push(format!(
                "{} on key {key} (try {tries}): {}",
                KINDS[kind],
                other.map_or_else(|f| f.error.to_string(), |s| format!("{s} segments check")),
            )),
        }
    }
    let by_kind: serde_json::Map<String, serde_json::Value> = (0..4)
        .map(|k| {
            (
                KINDS[k].to_string(),
                serde_json::json!({ "planted": planted[k], "refused": refused[k] }),
            )
        })
        .collect();
    let ok = passed.is_empty() && planted.iter().sum::<usize>() == n;
    (
        serde_json::json!({
            "seed": seed,
            "requested": n,
            "planted": planted.iter().sum::<usize>(),
            "refused": refused.iter().sum::<usize>(),
            "by_kind": by_kind,
            // Planted violations the checker did not refuse.
            "passed": passed,
            // Refusals whose failing segment the replaced search could
            // not have checked.
            "refused_in_segments_longer_than_reference_max": long,
            // Planted violations that are not one of the oracle's shapes
            // (the zone test is what says they are violations).
            "not_oracle_shaped": unshaped,
            "not_oracle_shaped_in_long_segments": unshaped_long,
            "longest_failing_segment": longest,
        }),
        ok,
    )
}

/// `--recheck`: validate the checker against a saved history.
#[allow(clippy::too_many_lines)]
fn recheck(
    path: &Path,
    reference: bool,
    reference_max: usize,
    segments_out: Option<&Path>,
    plant_n: usize,
    seed: u64,
    budget: usize,
) -> i32 {
    let text = fs::read_to_string(path).expect("history file");
    let mut by_key: BTreeMap<u64, Vec<(u64, Event)>> = BTreeMap::new();
    let mut events = 0u64;
    for (k, e) in text.lines().filter_map(parse_event) {
        by_key.entry(k).or_default().push((k, e));
        events += 1;
    }
    let stem = path
        .file_stem()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let search = |h: &[(u64, Event)]| {
        let t = Instant::now();
        let r = check_kv_by_key(h, budget).into_values().next().unwrap();
        (r, t.elapsed().as_secs_f64())
    };
    let (mut keys, mut missed, mut disagree) = (serde_json::Map::new(), Vec::new(), Vec::new());
    let mut zone_differs: Vec<u64> = Vec::new();
    for (k, h) in &by_key {
        let plain: Vec<Event> = h.iter().map(|(_, e)| e.clone()).collect();
        let face = definite_violations(&plain, None);
        let (new, new_s) = search(h);
        if face.any() && new.is_ok() {
            missed.push(*k);
        }
        // The second checker. It always answers, so it also says what an
        // undecided search could not.
        let zone = zone_check(&plain, 0);
        match &new {
            Ok(_) if !zone => zone_differs.push(*k),
            Err(f) if f.error.is_violation() && zone => zone_differs.push(*k),
            _ => {}
        }
        let mut row = serde_json::json!({
            "events": h.len(),
            "definite": { "absent_reads": face.absent_reads, "stale_reads": face.stale_reads,
                          "lost_writes": face.lost_writes },
            "frontier": recheck_verdict(&new, new_s),
            "zone_test": if zone { "linearizable" } else { "not linearizable" },
        });
        // The three checks as one verdict, as a live run reports it: a key
        // the search could not decide is still a violation if the oracle
        // flags it or the zone test refuses it.
        let (combined, _) = combined_verdict(
            match &new {
                Ok(_) => Ok(()),
                Err(f) => Err(f.error.clone()),
            },
            &face,
            if face.any() {
                std::slice::from_ref(k)
            } else {
                &[]
            },
            if zone { &[] } else { std::slice::from_ref(k) },
        );
        row["verdict"] = serde_json::json!(match combined {
            Ok(()) => "linearizable",
            Err(e) if e.is_violation() => "not linearizable",
            Err(_) => "unknown",
        });
        // Past the first refusal: every segment the search refuses, and
        // whether the reads the oracle flags all lie in them.
        if new.as_ref().is_err_and(|f| f.error.is_violation()) {
            match refused_segments(&plain, 0, budget) {
                Ok(refused) => {
                    let mut inside: HashMap<(u64, Option<u64>, Option<u64>), usize> =
                        HashMap::new();
                    for e in refused.iter().flat_map(|f| f.events.iter()) {
                        *inside.entry((e.invoke, e.respond, e.result)).or_default() += 1;
                    }
                    let found = face
                        .flagged_reads
                        .iter()
                        .filter(|&&i| {
                            let e = &plain[i];
                            inside.contains_key(&(e.invoke, e.respond, e.result))
                        })
                        .count();
                    row["refused_segments"] = serde_json::json!({
                        "segments": refused.len(),
                        "oracle_reads": face.flagged_reads.len(),
                        "oracle_reads_in_them": found,
                    });
                }
                Err(f) => {
                    row["refused_segments"] =
                        serde_json::json!({ "undecided": f.error.to_string() });
                }
            }
        }
        if reference {
            // The replaced search recurses once per event of a segment.
            let (plain, started) = (plain.clone(), Instant::now());
            let c = thread::Builder::new()
                .stack_size(1 << 28)
                .spawn(move || compare_searches(&plain, 0, reference_max))
                .unwrap()
                .join()
                .unwrap();
            if !c.disagreements.is_empty() || c.failed.is_some() != new.is_err() {
                disagree.push(*k);
            }
            row["reference"] = serde_json::json!({
                "segments": c.segments,
                "compared": c.compared,
                "compared_events": c.compared_events,
                "skipped_longer_than_max": c.skipped,
                "skipped_events": c.skipped_events,
                "longest_segment": c.longest,
                "disagreements": c.disagreements,
                "seconds": started.elapsed().as_secs_f64(),
            });
        }
        if let (Some(dir), Err(f)) = (segments_out, &new) {
            if f.events.len() <= 400 {
                fs::create_dir_all(dir).unwrap();
                let starts: Vec<String> = f.starts.iter().map(|s| s.to_string()).collect();
                let mut out = format!("# starts: {}\n", starts.join(" "));
                for e in &f.events {
                    out.push_str(&format_event(*k, e));
                    out.push('\n');
                }
                fs::write(dir.join(format!("{stem}-key{k}.segment")), out).unwrap();
            }
        }
        keys.insert(k.to_string(), row);
    }
    let with = |field: &str| -> Vec<&String> {
        keys.iter()
            .filter(|(_, r)| r[field]["verdict"] == "unknown" || r[field] == "unknown")
            .map(|(k, _)| k)
            .collect()
    };
    // Undecided by the search; and of those, the ones no other check
    // decided against either.
    let (search_undecided, unknown) = (with("frontier"), with("verdict"));
    let mut planted = (serde_json::Value::Null, true);
    if plant_n > 0 {
        let clean = keys
            .values()
            .all(|r| r["frontier"]["verdict"] == "linearizable");
        if clean {
            let plain: BTreeMap<u64, Vec<Event>> = by_key
                .iter()
                .map(|(k, h)| (*k, h.iter().map(|(_, e)| e.clone()).collect()))
                .collect();
            planted = plant(&plain, plant_n, seed, reference_max);
        } else {
            planted = (
                serde_json::json!("skipped: the history does not check"),
                false,
            );
        }
    }
    let report = serde_json::json!({
        "history": path.file_name().unwrap_or_default().to_string_lossy(),
        "events": events,
        "keys": keys,
        // Keys the history shows broken on its face that the checker passed.
        "definite_violations_passed": missed,
        "reference_max_events": if reference { serde_json::json!(reference_max) } else { serde_json::Value::Null },
        // Keys with a compared segment on which the two searches differ.
        "searches_disagree": if reference { serde_json::json!(disagree) } else { serde_json::Value::Null },
        "planted": planted.0,
        // Keys where the search gave a verdict and the zone test the other.
        "zone_test_differs": zone_differs,
        "budget_states": budget,
        // Keys the search could not decide at this budget.
        "search_undecided_keys": search_undecided,
        // Of those, the keys nothing else refuses either: undecided. Not a
        // pass. (The others are violations: see each key's `verdict`.)
        "unknown_keys": unknown,
    });
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    if !missed.is_empty() || !disagree.is_empty() || !zone_differs.is_empty() || !planted.1 {
        return 1;
    }
    // A key is undecided: the search ran out of budget and neither the
    // oracle nor the zone test refuses it.
    if !unknown.is_empty() {
        return 3;
    }
    0
}

fn main() {
    let args = Args::parse();
    if let Some(path) = &args.recheck {
        std::process::exit(recheck(
            path,
            args.reference,
            args.reference_max,
            args.segments_out.as_deref(),
            args.plant,
            args.seed,
            args.budget,
        ));
    }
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
    let split_nemesis = nemeses.iter().any(|x| x == "split");
    assert!(
        !(split_nemesis && args.txn),
        "the split nemesis runs in register mode only"
    );
    // Ports between nodes: shard s of a node listens on its base + s.
    let gap: u16 = if split_nemesis { SPLIT_PORTS } else { 10 };

    let mut nodes = Vec::new();
    let mut peers = Vec::new();
    for i in 1..=args.nodes {
        // Node i listens on base + gap (i - 1); its shard s on that + s.
        let addr = format!("127.0.0.1:{}", args.base_port + gap * (i as u16 - 1));
        peers.push(format!("{i}={addr}"));
        let ndir = dir.join(format!("n{i}"));
        fs::create_dir_all(&ndir).unwrap();
        nodes.push(Node {
            id: i,
            addr,
            dir: ndir,
            child: None,
            paused: false,
            join: false,
            skew_ms: 0,
        });
    }
    let learner_nemesis = nemeses.iter().any(|x| x == "learner");
    if learner_nemesis {
        // The spare: in no group until the learner nemesis adds it.
        let i = args.nodes + 1;
        let ndir = dir.join(format!("n{i}"));
        fs::create_dir_all(&ndir).unwrap();
        nodes.push(Node {
            id: i,
            addr: format!("127.0.0.1:{}", args.base_port + gap * (i as u16 - 1)),
            dir: ndir,
            child: None,
            paused: false,
            join: true,
            skew_ms: 0,
        });
    }
    let mut cluster = Cluster {
        nodes,
        exits: Vec::new(),
        rkv,
        peers,
        tick_ms: args.tick_ms,
        trace_mb: args.trace_mb,
        check_quorum: !args.no_check_quorum,
    };
    for i in 0..cluster.nodes.len() {
        cluster.spawn(i);
    }
    // Clients and the final-state check use the voters only.
    let every_addr = cluster.addrs();
    let addrs: Vec<String> = every_addr[..args.nodes as usize].to_vec();
    let spare = learner_nemesis.then(|| (args.nodes + 1, every_addr[args.nodes as usize].clone()));
    let shards: u64 = if args.txn { 2 } else { 1 };
    // Every server of each node, for partitions and stalls.
    let chaos_addrs: Vec<Vec<String>> = addrs
        .iter()
        .map(|a| (0..shards).filter_map(|s| shard_addr(a, s)).collect())
        .collect();
    let mut all_chaos: Vec<String> = chaos_addrs.concat();
    // The spare's chaos endpoint is its shard-0 server (its base address).
    all_chaos.extend(spare.iter().map(|(_, a)| a.clone()));
    let cluster = Arc::new(Mutex::new(cluster));

    // Every node must be up (a node that failed to start, say on a port
    // already in use, would leave a weaker cluster than the report claims).
    let mut node_problems: Vec<String> = not_answering(&every_addr, Duration::from_secs(30))
        .into_iter()
        .map(|a| format!("{a} did not answer Status at the start"))
        .collect();
    // Wait for a leader.
    {
        let mut c = Client::new(addrs.clone());
        c.timeout = Duration::from_secs(15);
        c.put(b"warmup", b"1").expect("cluster did not come up");
    }
    let txn_setup = args.txn.then(|| setup_txn(&addrs, args.accounts));
    let txn_hist: Arc<Mutex<Vec<TxnDone>>> = Arc::new(Mutex::new(Vec::new()));

    let start = Instant::now();
    // The wall-clock time of `start`, which every `at_ms` of the nemesis
    // schedule counts from. scripts/campaign_node_check.py lines the
    // schedule up with the resource monitor's samples by it.
    let started_epoch_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let stop = Arc::new(AtomicBool::new(false));
    let history: Arc<Mutex<Vec<(u64, Event)>>> = Arc::new(Mutex::new(Vec::new()));
    let next_value = Arc::new(AtomicU64::new(1));
    let stats = Arc::new(Mutex::new(Stats::default()));

    let mut workers = Vec::new();
    if let Some((map, _)) = &txn_setup {
        for w in 0..args.clients {
            let mut client = ShardedClient::new(map.clone());
            client.timeout = Duration::from_millis(args.op_timeout_ms);
            client.lock_ttl_ms = args.lock_ttl_ms;
            workers.push(spawn_txn_worker(
                client,
                args.seed * 1000 + w as u64,
                args.accounts,
                stop.clone(),
                txn_hist.clone(),
                stats.clone(),
            ));
        }
    }
    let register_clients = if args.txn { 0 } else { args.clients };
    for w in 0..register_clients {
        let addrs = addrs.clone();
        let stop = stop.clone();
        let history = history.clone();
        let next_value = next_value.clone();
        let stats = stats.clone();
        let keys = args.keys;
        let op_timeout = Duration::from_millis(args.op_timeout_ms);
        workers.push(thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(args.seed * 1000 + w as u64);
            let mut client: Box<dyn Register> = if split_nemesis {
                // Its own map, stale from the first split on.
                let nodes = (1..=addrs.len() as u64).zip(addrs).collect();
                let mut c = ShardedClient::new(ShardMap::single(nodes));
                c.timeout = op_timeout;
                Box::new(c)
            } else {
                let mut c = Client::new(addrs);
                c.timeout = op_timeout;
                c.rpc_timeout = Duration::from_millis(1000);
                Box::new(c)
            };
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
                        Err(e) => st.reject("write", &e),
                    }
                } else {
                    read_register(client.as_mut(), key, invoke, start, &history, &stats);
                }
            }
        }));
    }
    // With the learner nemesis, one more client per voter that only reads
    // and never leaves its node: the cut-off leader keeps serving it, as a
    // client in another datacenter would keep reaching it. (A client that
    // follows the leader hangs on its next write there and moves on, so it
    // stops reading from the old leader before the new one takes writes.)
    let pinned: Vec<String> =
        if (learner_nemesis || split_nemesis || args.pinned_readers) && !args.txn {
            addrs.clone()
        } else {
            Vec::new()
        };
    for (r, addr) in pinned.into_iter().enumerate() {
        let stop = stop.clone();
        let history = history.clone();
        let stats = stats.clone();
        let keys = args.keys;
        let op_timeout = Duration::from_millis(args.op_timeout_ms);
        workers.push(thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(args.seed * 1000 + 500 + r as u64);
            let mut client = Client::new(vec![addr]);
            client.timeout = op_timeout;
            client.rpc_timeout = Duration::from_millis(1000);
            while !stop.load(Ordering::Relaxed) {
                let key = rng.gen_range(0..keys);
                let invoke = start.elapsed().as_micros() as u64;
                read_register(&mut client, key, invoke, start, &history, &stats);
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
        let chaos_addrs = chaos_addrs.clone();
        let all_chaos = all_chaos.clone();
        let n = args.nodes as usize;
        let spare = spare.clone();
        let voters: BTreeMap<u64, String> = (1..=args.nodes).zip(addrs.iter().cloned()).collect();
        let keys = args.keys;
        thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(args.seed);
            // The split nemesis's admin: the map authority for the run.
            let mut split_admin = Admin::new(ShardMap::single(voters.clone()));
            split_admin.timeout = Duration::from_secs(5);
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
                cluster.lock().unwrap().reap(start.elapsed());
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
                        for (i, node_addrs) in chaos_addrs.iter().enumerate() {
                            for addr in node_addrs {
                                let mut cl = Client::new(vec![addr.clone()]);
                                cl.rpc_timeout = Duration::from_millis(300);
                                let from = if i == idx {
                                    others.clone()
                                } else {
                                    vec![isolated]
                                };
                                let _ = cl.chaos(from, 0);
                            }
                        }
                        note(&schedule, format!("isolate node {isolated}"));
                        thread::sleep(Duration::from_millis(rng.gen_range(1000..4000)));
                        let failed = clear_chaos_all(&all_chaos, 3);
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
                        let mut stalled = Vec::new();
                        for a in &chaos_addrs[idx] {
                            let mut cl = Client::new(vec![a.clone()]);
                            cl.rpc_timeout = Duration::from_millis(300);
                            if cl.chaos(vec![], 200).is_ok() {
                                stalled.push(cl);
                            }
                        }
                        if !stalled.is_empty() {
                            note(&schedule, format!("disk stall 200 ms on node {}", idx + 1));
                            thread::sleep(Duration::from_millis(rng.gen_range(1000..3000)));
                            for cl in &mut stalled {
                                let _ = cl.chaos(vec![], 0);
                            }
                            note(&schedule, format!("stall off on node {}", idx + 1));
                        }
                    }
                    "skew" => {
                        // Back, forward, or straight again, as NTP or an
                        // operator stepping a host's clock would.
                        let ms: i64 = match rng.gen_range(0..4) {
                            0 => 0,
                            1 => rng.gen_range(1_000..=600_000),
                            _ => -rng.gen_range(1_000..=600_000),
                        };
                        let mut c = cluster.lock().unwrap();
                        if c.nodes[idx].paused {
                            // A resumed process keeps its clock: the step
                            // would reach it only at a restart, so the
                            // record would disagree with its clock.
                            drop(c);
                            note(
                                &schedule,
                                format!("clock of node {} not stepped: paused", idx + 1),
                            );
                            continue;
                        }
                        c.nodes[idx].skew_ms = ms;
                        let alive = c.alive(idx);
                        drop(c);
                        // The offset is per process: one server takes it.
                        let applied = alive
                            && chaos_addrs[idx].iter().any(|a| {
                                let mut cl = Client::new(vec![a.clone()]);
                                cl.rpc_timeout = Duration::from_millis(300);
                                cl.clock_skew(ms * 1_000_000).is_ok()
                            });
                        note(
                            &schedule,
                            format!(
                                "clock of node {} at {:+.3} s{}",
                                idx + 1,
                                ms as f64 / 1000.0,
                                if applied { "" } else { " (from its restart)" }
                            ),
                        );
                        thread::sleep(Duration::from_millis(rng.gen_range(1000..4000)));
                    }
                    "learner" => {
                        let Some((sid, saddr)) = &spare else { continue };
                        let mut admin = Admin::new(ShardMap::single(voters.clone()));
                        admin.add_node(*sid, saddr);
                        admin.timeout = Duration::from_secs(5);
                        if let Err(e) = admin.add_learner(0, *sid) {
                            note(&schedule, format!("add learner {sid} failed: {e}"));
                            continue;
                        }
                        note(&schedule, format!("add node {sid} as a learner of shard 0"));
                        if let Ok((l, _)) = admin.leader(0) {
                            // The leader and the learner on one side, the
                            // other voters on the other.
                            let rest: Vec<u64> = (1..=n as u64).filter(|i| *i != l).collect();
                            let mut cut: Vec<(String, Vec<u64>)> = Vec::new();
                            for (i, node_addrs) in chaos_addrs.iter().enumerate() {
                                let from = if i as u64 + 1 == l {
                                    rest.clone()
                                } else {
                                    vec![l, *sid]
                                };
                                cut.extend(node_addrs.iter().map(|a| (a.clone(), from.clone())));
                            }
                            cut.push((saddr.clone(), rest.clone()));
                            for (a, from) in cut {
                                let mut cl = Client::new(vec![a]);
                                cl.rpc_timeout = Duration::from_millis(300);
                                let _ = cl.chaos(from, 0);
                            }
                            note(&schedule, format!("isolate leader {l} with learner {sid}"));
                            thread::sleep(Duration::from_millis(rng.gen_range(1000..4000)));
                            let failed = clear_chaos_all(&all_chaos, 3);
                            note(
                                &schedule,
                                if failed.is_empty() {
                                    "heal partition".into()
                                } else {
                                    format!("heal partition (not acked by {failed:?}; final heal retries)")
                                },
                            );
                        }
                        match admin.remove_learner(0, *sid) {
                            Ok(()) => note(&schedule, format!("remove learner {sid}")),
                            Err(e) => note(&schedule, format!("remove learner {sid} failed: {e}")),
                        }
                    }
                    "split" => {
                        let admin = &mut split_admin;
                        if admin.map.shards.len() > 1 {
                            let right = admin.map.shards[1].id;
                            match admin.merge(0) {
                                Ok(_) => {
                                    note(&schedule, format!("merge shard {right} into shard 0"))
                                }
                                Err(e) => {
                                    note(&schedule, format!("merge into shard 0 failed: {e}"))
                                }
                            }
                        } else if admin.map.next_shard_id() >= u64::from(gap) {
                            note(
                                &schedule,
                                "split skipped: the run's shard ports are used up".into(),
                            );
                        } else {
                            let at = format!("reg{}", rng.gen_range(1..keys.max(2)));
                            match admin.split(at.as_bytes()) {
                                Ok(id) => note(
                                    &schedule,
                                    format!("split shard 0 at {at}: shard {id} takes [{at}, end)"),
                                ),
                                Err(e) => note(&schedule, format!("split at {at} failed: {e}")),
                            }
                        }
                    }
                    other => eprintln!("unknown nemesis {other}"),
                }
            }
            split_admin
        })
    };

    thread::sleep(Duration::from_secs(args.duration));
    stop.store(true, Ordering::Relaxed);
    let split_admin = nemesis_thread.join().unwrap();
    // Heal everything so the final reads can complete: resume and restart
    // first, then clear faults with retries until every node acknowledges.
    {
        let mut c = cluster.lock().unwrap();
        c.reap(start.elapsed());
        for i in 0..c.nodes.len() {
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
    // Straighten every clock the skew nemesis moved (the oracle keeps any
    // timestamps it already handed out ahead of real time).
    let skewed: Vec<usize> = {
        let mut c = cluster.lock().unwrap();
        let v: Vec<usize> = (0..c.nodes.len())
            .filter(|&i| c.nodes[i].skew_ms != 0)
            .collect();
        for &i in &v {
            c.nodes[i].skew_ms = 0;
        }
        v
    };
    for i in skewed {
        let ok = (0..25).any(|attempt| {
            if attempt > 0 {
                thread::sleep(Duration::from_millis(200));
            }
            chaos_addrs[i].iter().any(|a| {
                let mut cl = Client::new(vec![a.clone()]);
                cl.rpc_timeout = Duration::from_millis(300);
                cl.clock_skew(0).is_ok()
            })
        });
        if !ok {
            eprintln!("warning: clock of node {} not set back", i + 1);
        }
    }
    let not_cleared = clear_chaos_all(&all_chaos, 25);
    if !not_cleared.is_empty() {
        eprintln!("warning: chaos not cleared on {not_cleared:?}");
    }
    for w in workers {
        w.join().unwrap();
    }
    // The split nemesis merges back to one shard, so the final-state check
    // below reads every register from shard 0 on every node.
    if split_nemesis {
        let mut admin = split_admin;
        admin.timeout = Duration::from_secs(30);
        while admin.map.shards.len() > 1 {
            if let Err(e) = admin.merge(0) {
                node_problems.push(format!("could not merge the split shards back: {e}"));
                break;
            }
        }
        match admin.leader(0) {
            Ok((_, st)) if st.end.is_empty() => {}
            Ok((_, st)) => node_problems.push(format!(
                "shard 0 still ends at {:?} after the merge back",
                String::from_utf8_lossy(&st.end)
            )),
            Err(e) => {
                node_problems.push(format!("shard 0 has no leader after the merge back: {e}"))
            }
        }
    }
    node_problems.extend(
        not_answering(&every_addr, Duration::from_secs(20))
            .into_iter()
            .map(|a| format!("{a} did not answer Status after the final heal")),
    );
    // Settle every transaction whose commit got no answer, audit the final
    // balances, and check the whole history (before the nodes are killed).
    let txn_result = txn_setup.map(|(map, init)| {
        let hist = std::mem::take(&mut *txn_hist.lock().unwrap());
        finish_txn(&map, init, hist, args.accounts)
    });

    // Final state must agree across nodes (register mode).
    let mut final_mismatch = Vec::new();
    thread::sleep(Duration::from_millis(1500));
    let register_keys = if args.txn { 0 } else { args.keys };
    for key in 0..register_keys {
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
        c.reap(start.elapsed());
        node_problems.append(&mut c.exits);
        for i in 0..c.nodes.len() {
            c.kill(i);
        }
    }

    let history = std::mem::take(&mut *history.lock().unwrap());
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Saved before the check, so a check that is killed leaves it behind.
    if args.save_history && !args.txn {
        fs::create_dir_all(&args.out).unwrap();
        let mut text = String::with_capacity(history.len() * 40);
        for (k, e) in &history {
            text.push_str(&format_event(*k, e));
            text.push('\n');
        }
        fs::write(args.out.join(format!("{ts}.history")), text).unwrap();
    }
    // The checker's own cost: its wall time, and this process's peak RSS
    // just before and just after (the after figure includes the checker).
    let (rss_before_check, check_started) = (peak_rss_mb(), Instant::now());
    let verdict = check_kv(&history);
    let check_s = check_started.elapsed().as_secs_f64();
    // A second check that shares no code with the search: what the history
    // shows wrong on its face, key by key. The search must have refused
    // any history this flags; one it passed is reported as a violation.
    let mut by_key: BTreeMap<u64, Vec<Event>> = BTreeMap::new();
    for (k, e) in &history {
        by_key.entry(*k).or_default().push(e.clone());
    }
    let mut oracle = Definite::default();
    let mut oracle_keys = Vec::new();
    for (k, h) in &by_key {
        let d = definite_violations(h, None);
        if d.any() {
            oracle_keys.push(*k);
        }
        oracle.absent_reads += d.absent_reads;
        oracle.stale_reads += d.stale_reads;
        oracle.lost_writes.extend(d.lost_writes);
    }
    // And a second checker that also shares no code with the search and
    // always answers (`zone_check`).
    let zone_refused: Vec<u64> = by_key
        .iter()
        .filter(|(_, h)| !zone_check(h, 0))
        .map(|(k, _)| *k)
        .collect();
    let search_verdict = match &verdict {
        Ok(()) => "linearizable",
        Err(CheckError::NotLinearizable(_)) => "not linearizable",
        Err(CheckError::Unknown(_)) => "unknown",
    };
    let (verdict, checkers_agree) = combined_verdict(verdict, &oracle, &oracle_keys, &zone_refused);
    let rss_after_check = peak_rss_mb();
    let load_after = loadavg();
    let stats = stats.lock().unwrap();
    let schedule = schedule.lock().unwrap();
    // Checks that keep an empty or nemesis-free run from passing.
    let ok_ops = stats.writes_ok + stats.reads_ok + stats.txn_committed + stats.txn_audits;
    let min_ops = args
        .min_ops
        .unwrap_or(args.duration * if args.txn { 2 } else { 10 });
    let mut sanity: Vec<String> = Vec::new();
    if (!args.txn && history.is_empty()) || ok_ops < min_ops {
        sanity.push(format!(
            "only {ok_ops} operations completed (minimum {min_ops})"
        ));
    }
    if !nemeses.is_empty() && schedule.is_empty() {
        sanity.push("the nemesis never fired".into());
    }
    fs::create_dir_all(&args.out).unwrap();
    let out_path = args.out.join(format!("{ts}.json"));
    let dirs: Vec<(u64, PathBuf)> = cluster
        .lock()
        .unwrap()
        .nodes
        .iter()
        .map(|n| (n.id, n.dir.clone()))
        .collect();
    let apply_errors = apply_errors(&dirs);
    if apply_errors > 0 {
        sanity.push(format!(
            "{apply_errors} apply errors in the node logs ({})",
            lsm::replicated::APPLY_ERROR_MARK
        ));
    }
    let report = serde_json::json!({
        "timestamp": ts,
        "started_epoch_ms": started_epoch_ms,
        "machine": { "load_before": load_before, "load_after": load_after,
                     "os": std::env::consts::OS, "arch": std::env::consts::ARCH },
        "mode": if args.txn { "txn" } else { "register" },
        "txn": txn_result.as_ref().map(|r| &r.report),
        "params": { "nodes": args.nodes, "duration_s": args.duration, "clients": args.clients,
                    "accounts": args.txn.then_some(args.accounts),
                    "keys": args.keys, "nemesis": nemeses, "seed": args.seed,
                    "op_timeout_ms": args.op_timeout_ms, "tick_ms": args.tick_ms,
                    // Which servers ran: check-quorum, and the negative
                    // control (if any) the nodes inherited.
                    "check_quorum": !args.no_check_quorum,
                    "pinned_readers": (learner_nemesis || split_nemesis || args.pinned_readers) && !args.txn,
                    "lock_ttl_ms": args.txn.then_some(args.lock_ttl_ms),
                    "negative_controls_build": cfg!(feature = "negative-controls"),
                    "rkv_break": std::env::var("RKV_BREAK").ok() },
        // How often the negative control's bug fired, from the node logs
        // (empty for a correct build).
        "rkv_break_fired": break_fired(&dirs),
        "apply_errors": apply_errors,
        "stats": *stats,
        "history_len": history.len(),
        "checker": { "seconds": check_s, "peak_rss_mb_before": rss_before_check,
                     "peak_rss_mb_after": rss_after_check },
        // Register mode: violations found without a search (see
        // `definite_violations`). All zero whenever the search passes.
        "oracle": { "absent_reads": oracle.absent_reads, "stale_reads": oracle.stale_reads,
                    "lost_writes": oracle.lost_writes.len(), "keys": oracle_keys },
        // Register mode: the search's own verdict, the keys the zone test
        // refuses, and whether search, oracle and zone test agree. With an
        // undecided search and nothing refused, `zone_test.decided` is the
        // zone test's verdict alone; the run still exits 3.
        "search": search_verdict,
        "zone_test": { "refused_keys": zone_refused,
                       "decided": if zone_refused.is_empty() { "linearizable" } else { "not linearizable" } },
        "checkers_agree": checkers_agree,
        "nemesis_schedule": *schedule,
        "final_state_mismatch": final_mismatch,
        // null when the checker ran out of budget: unknown, not a violation.
        "linearizable": match &verdict {
            Ok(()) => Some(true),
            Err(CheckError::NotLinearizable(_)) => Some(false),
            Err(CheckError::Unknown(_)) => None,
        },
        "violation": match &verdict {
            Err(CheckError::NotLinearizable(m)) => Some(m),
            _ => None,
        },
        "checker_unknown": match &verdict {
            Err(CheckError::Unknown(m)) => Some(m),
            _ => None,
        },
        "min_ops": min_ops,
        "ok_ops": ok_ops,
        "sanity_failures": sanity,
        // A node down when it should not have been: the run is invalid
        // (exit 4) and must not count, whatever the checkers said.
        "node_problems": node_problems,
    });
    fs::write(&out_path, serde_json::to_string_pretty(&report).unwrap()).unwrap();
    eprintln!(
        "ops: {} writes ok, {} writes unresponded, {} reads ok, {} reads unresponded, {} rejected; {} nemesis events; load {} -> {}",
        stats.writes_ok, stats.writes_unresponded, stats.reads_ok, stats.reads_unresponded,
        stats.rejected, schedule.len(), load_before, load_after
    );
    eprintln!("report: {}", out_path.display());
    let violated = matches!(&verdict, Err(CheckError::NotLinearizable(_)))
        || txn_result.as_ref().is_some_and(|r| r.verdict.is_err());
    if !node_problems.is_empty() && !violated {
        eprintln!("INVALID: {}", node_problems.join("; "));
        std::process::exit(4);
    }
    if let Some(r) = &txn_result {
        eprintln!(
            "txn: {} committed, {} conflicts, {} unknown (settled), {} audits",
            stats.txn_committed, stats.txn_conflicts, stats.txn_unknown, stats.txn_audits
        );
        match &r.verdict {
            Err(e) => {
                eprintln!("VIOLATION: {e}");
                std::process::exit(1);
            }
            Ok(()) if !sanity.is_empty() => {
                eprintln!("INCONCLUSIVE: {}", sanity.join("; "));
                std::process::exit(3);
            }
            Ok(()) => {
                eprintln!("SNAPSHOT ISOLATION holds and every audit saw the starting total");
                return;
            }
        }
    }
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
        (Err(e @ CheckError::NotLinearizable(_)), _) => {
            eprintln!("VIOLATION: {e}");
            std::process::exit(1);
        }
        (Err(CheckError::Unknown(_)), false) => {
            eprintln!("final state differs: {final_mismatch:?}");
            std::process::exit(2);
        }
        (Err(e @ CheckError::Unknown(_)), true) => {
            eprintln!("INCONCLUSIVE: {e}");
            std::process::exit(3);
        }
    }
}

/// The addresses of `addrs` that have not answered `Status` by `within`.
fn not_answering(addrs: &[String], within: Duration) -> Vec<String> {
    let deadline = Instant::now() + within;
    let mut left: Vec<String> = addrs.to_vec();
    while !left.is_empty() && Instant::now() < deadline {
        left.retain(|a| {
            let mut c = Client::new(vec![a.clone()]);
            c.timeout = Duration::from_millis(500);
            !matches!(c.call(RequestKind::Status), Ok(ResponseBody::Status(_)))
        });
        if !left.is_empty() {
            thread::sleep(Duration::from_millis(100));
        }
    }
    left
}

// ---- cross-shard transaction mode ------------------------------------------

const START_BALANCE: i64 = 100;

fn account(i: usize) -> Vec<u8> {
    // Alternate sides of the split key "m".
    let side = if i.is_multiple_of(2) { "a" } else { "z" };
    format!("{side}/acct{i}").into_bytes()
}

/// A stored balance is `<balance>:<writer start_ts>`, so every read names
/// the transaction it observed.
fn cell(balance: i64, writer: u64) -> Vec<u8> {
    format!("{balance}:{writer}").into_bytes()
}

fn parse_cell(v: &[u8]) -> (i64, u64) {
    let s = std::str::from_utf8(v).expect("utf-8 cell");
    let (b, w) = s.split_once(':').expect("balance:writer");
    (b.parse().expect("balance"), w.parse().expect("writer"))
}

struct TxnDone {
    rec: TxnRecord,
    /// Primary key of a transaction whose commit got no answer.
    unknown_primary: Option<Vec<u8>>,
    /// Sum of all balances, for read-only audits.
    audit_sum: Option<i64>,
}

struct TxnResult {
    report: serde_json::Value,
    verdict: Result<(), String>,
}

/// Split at "m" and write the starting balances. Returns the shard map and
/// the initial transaction's record.
fn setup_txn(addrs: &[String], accounts: usize) -> (ShardMap, TxnRecord) {
    let nodes: BTreeMap<u64, String> = addrs
        .iter()
        .enumerate()
        .map(|(i, a)| (i as u64 + 1, a.clone()))
        .collect();
    let mut admin = Admin::new(ShardMap::single(nodes));
    let child = admin.split(b"m").expect("split at m");
    eprintln!("split at \"m\": accounts on shards 0 and {child}");
    let mut c = ShardedClient::new(admin.map.clone());
    c.timeout = Duration::from_secs(30);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut t = c.begin().expect("timestamp oracle");
        let start_ts = t.start_ts;
        for i in 0..accounts {
            t.put(&account(i), &cell(START_BALANCE, start_ts));
        }
        let primary = t.primary().unwrap().to_vec();
        let commit_ts = match c.commit(t) {
            Ok(ts) => Some(ts),
            Err(e) => {
                eprintln!("initial balances: {e}; settling and retrying");
                c.txn_outcome(&primary, start_ts).ok().flatten()
            }
        };
        if let Some(commit_ts) = commit_ts {
            let rec = TxnRecord {
                start_ts,
                commit_ts: Some(commit_ts),
                reads: vec![],
                writes: (0..accounts).map(account).collect(),
            };
            return (admin.map.clone(), rec);
        }
        assert!(
            Instant::now() < deadline,
            "could not write the initial balances"
        );
        thread::sleep(Duration::from_millis(200));
    }
}

/// One register read; an answered one goes into the history (an
/// unanswered read constrains nothing, so it is only counted).
fn read_register(
    client: &mut dyn Register,
    key: u64,
    invoke: u64,
    start: Instant,
    history: &Mutex<Vec<(u64, Event)>>,
    stats: &Mutex<Stats>,
) {
    let kb = format!("reg{key}").into_bytes();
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
        Err(e) => st.reject("read", &e),
    }
}

fn spawn_txn_worker(
    mut c: ShardedClient,
    seed: u64,
    accounts: usize,
    stop: Arc<AtomicBool>,
    hist: Arc<Mutex<Vec<TxnDone>>>,
    stats: Arc<Mutex<Stats>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut rng = StdRng::seed_from_u64(seed);
        while !stop.load(Ordering::Relaxed) {
            let audit = rng.gen_bool(0.25);
            let keys: Vec<usize> = if audit {
                (0..accounts).collect()
            } else {
                let from = rng.gen_range(0..accounts);
                let to = (from + rng.gen_range(1..accounts)) % accounts;
                vec![from, to]
            };
            let mut t = match c.begin() {
                Ok(t) => t,
                Err(_) => {
                    stats.lock().unwrap().txn_begin_failed += 1;
                    continue;
                }
            };
            let mut rec = TxnRecord {
                start_ts: t.start_ts,
                ..Default::default()
            };
            let mut balances = Vec::new();
            let mut failed = false;
            for &i in &keys {
                match c.txn_get(&t, &account(i)) {
                    Ok(Some(v)) => {
                        let (b, writer) = parse_cell(&v);
                        rec.reads.push((account(i), Some(writer)));
                        balances.push(b);
                    }
                    Ok(None) => {
                        rec.reads.push((account(i), None));
                        balances.push(0);
                    }
                    Err(_) => {
                        failed = true;
                        break;
                    }
                }
            }
            let done = |rec, unknown_primary, audit_sum| {
                hist.lock().unwrap().push(TxnDone {
                    rec,
                    unknown_primary,
                    audit_sum,
                })
            };
            if failed {
                // Abandoned before writing: its reads still count.
                stats.lock().unwrap().txn_read_failed += 1;
                done(rec, None, None);
                continue;
            }
            if audit {
                stats.lock().unwrap().txn_audits += 1;
                done(rec, None, Some(balances.iter().sum()));
                continue;
            }
            let amount = rng.gen_range(1..=10);
            t.put(&account(keys[0]), &cell(balances[0] - amount, rec.start_ts));
            t.put(&account(keys[1]), &cell(balances[1] + amount, rec.start_ts));
            rec.writes = vec![account(keys[0]), account(keys[1])];
            let primary = t.primary().unwrap().to_vec();
            match c.commit(t) {
                Ok(commit_ts) => {
                    rec.commit_ts = Some(commit_ts);
                    stats.lock().unwrap().txn_committed += 1;
                    done(rec, None, None);
                }
                Err(TxnError::Conflict(_)) => {
                    stats.lock().unwrap().txn_conflicts += 1;
                    done(rec, None, None);
                }
                Err(TxnError::Client(_)) => {
                    stats.lock().unwrap().txn_unknown += 1;
                    done(rec, Some(primary), None);
                }
            }
        }
    })
}

fn finish_txn(map: &ShardMap, init: TxnRecord, hist: Vec<TxnDone>, accounts: usize) -> TxnResult {
    let want = START_BALANCE * accounts as i64;
    let mut c = ShardedClient::new(map.clone());
    c.timeout = Duration::from_secs(60);
    let mut recs = vec![init];
    let (mut settled_committed, mut settled_aborted) = (0u64, 0u64);
    let mut problems: Vec<String> = Vec::new();
    let mut audits = 0u64;
    for d in hist {
        let mut rec = d.rec;
        if let Some(primary) = d.unknown_primary {
            match c.txn_outcome(&primary, rec.start_ts) {
                Ok(Some(ts)) => {
                    rec.commit_ts = Some(ts);
                    settled_committed += 1;
                }
                Ok(None) => settled_aborted += 1,
                Err(e) => problems.push(format!(
                    "could not settle transaction {}: {e}",
                    rec.start_ts
                )),
            }
        }
        if let Some(sum) = d.audit_sum {
            audits += 1;
            if sum != want {
                problems.push(format!(
                    "audit at {} saw a total of {sum}, not {want}",
                    rec.start_ts
                ));
            }
        }
        recs.push(rec);
    }
    // One more audit after the heal, through every shard's current leader.
    let mut final_total = None;
    match c.begin() {
        Ok(t) => {
            let mut rec = TxnRecord {
                start_ts: t.start_ts,
                ..Default::default()
            };
            let mut sum = 0;
            for i in 0..accounts {
                match c.txn_get(&t, &account(i)) {
                    Ok(Some(v)) => {
                        let (b, w) = parse_cell(&v);
                        rec.reads.push((account(i), Some(w)));
                        sum += b;
                    }
                    Ok(None) => rec.reads.push((account(i), None)),
                    Err(e) => problems.push(format!("final audit read: {e}")),
                }
            }
            if sum != want {
                problems.push(format!("final total {sum}, not {want}"));
            }
            final_total = Some(sum);
            recs.push(rec);
        }
        Err(e) => problems.push(format!("final audit: {e}")),
    }
    let si = check_si(&recs);
    let verdict = match (&si, problems.first()) {
        (Err(e), _) => Err(e.clone()),
        (Ok(_), Some(p)) => Err(p.clone()),
        (Ok(_), None) => Ok(()),
    };
    let report = serde_json::json!({
        "accounts": accounts,
        "start_balance": START_BALANCE,
        "expected_total": want,
        "final_total": final_total,
        "audits": audits,
        "unknown_settled_committed": settled_committed,
        "unknown_settled_aborted": settled_aborted,
        "si_summary": si.as_ref().ok(),
        "si_violation": si.as_ref().err(),
        "problems": problems,
    });
    TxnResult { report, verdict }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn break_fired_adds_each_nodes_last_count_per_kind() {
        let d = tempfile::tempdir().unwrap();
        let n1 = d.path().join("n1");
        let n2 = d.path().join("n2");
        let n3 = d.path().join("n3");
        for n in [&n1, &n2, &n3] {
            fs::create_dir_all(n).unwrap();
        }
        fs::write(
            n1.join("node1.log"),
            "rkv node 1 hosting shards [0]\n\
             RKV_BREAK local-reads (follower) fired 1 times\n\
             RKV_BREAK local-reads (follower) fired 2 times\n\
             RKV_BREAK local-reads (leader) fired 1 times\n\
             RKV_BREAK local-reads (follower) fired 4 times\n",
        )
        .unwrap();
        // A restart starts counting again; the larger count stands.
        fs::write(
            n2.join("node2.log"),
            "RKV_BREAK local-reads (follower) fired 8 times\n\
             RKV_BREAK local-reads (follower) fired 1 times\n\
             RKV_BREAK not a count\n",
        )
        .unwrap();
        // n3 has no log at all.
        let got = break_fired(&[(1, n1), (2, n2), (3, n3)]);
        let want: BTreeMap<String, u64> = [
            ("local-reads (follower)".to_string(), 12),
            ("local-reads (leader)".to_string(), 1),
        ]
        .into();
        assert_eq!(got, want);
    }
}
