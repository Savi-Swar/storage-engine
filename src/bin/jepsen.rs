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
//! `--meta` (register mode) keeps the shard map in a meta group: three
//! `rkv meta-server` processes beside the data nodes, the first map
//! installed with `rkv init-map --meta`. The nemeses then come in two
//! kinds, each in its own thread so that a fault can land in the middle of
//! a split or merge. The faults (`kill`, `pause`, `partition`, `stall`) pick
//! a data node or a meta replica; a partition or stall on a data node
//! reaches every shard in the newest map a reader has seen. The admin
//! nemeses run `rkv split|merge|resume --meta` as child processes: `split`
//! (a split or a merge, left to finish), `admin-kill` (the same, killed
//! with `kill -9` at a random moment; a later turn finds the step pending
//! and runs `rkv resume --meta`), `admin-race` (two admins at once on one
//! key or on two), `resume-race` (an admin with a `resume` beside it, and
//! two resumes at once for a pending step). The clients take their map
//! from the meta group (`ShardedClient::connect`) and fetch it again when
//! a shard's reply says it is stale, and the reader pinned to each node asks that node's replica of whichever shard
//! the newest map gives the key. After the final heal `rkv resume --meta`
//! runs until nothing is pending. Beside the linearizability check, the
//! map is checked (`lsm::map_check`, the report's `meta.map_checks`): no
//! reader and no client sees an epoch go back, one epoch names one map, every map's
//! shards cover the key space without overlap, every change an admin
//! reported done is in the map, nothing is pending at the end, every
//! shard's leader serves the range and replicas the final map gives it,
//! and every register read through the final map loses no acknowledged
//! write. A failed map check exits 1, an undecided one 3. Nodes sit
//! `META_SHARD_PORTS` apart from port 12000 and the meta replicas listen
//! from 11900, clear of the other modes' ports.
//!
//! `--txn` switches to cross-shard transactions: the cluster is split into
//! two shards at "m", clients run bank transfers between accounts on both
//! shards and read-only audits of every balance, and the history is checked
//! for snapshot isolation (`lsm::si_check`) and a constant total.
//!
//! Writes `results/jepsen/<timestamp>.json` (machine, load average before
//! and after, parameters, nemesis schedule, per-op statistics, verdict).
//! Exits 1 on a violation (of linearizability, of snapshot isolation, or
//! a failed map check), 2 on a final-state disagreement, 3 when
//! inconclusive (including a checker that ran out of search budget, which is
//! never reported as a violation, and a map check that could not be
//! decided), 4 when the run is invalid and nothing is violated: a node did not
//! answer at the start or after the final heal, or exited without the
//! nemesis killing it (`node_problems`). Needs the `rkv` binary next to
//! itself.

use clap::Parser;
use lsm::linearizability::{
    check_kv, check_kv_by_key, combined_verdict, compare_searches, definite_violations,
    format_event, parse_event, refused_segments, CheckError, Definite, Event, FailedSegment, Op,
    BUDGET,
};
use lsm::map_check::{
    client_epoch_step, epoch_regressions, final_read_problem, layout_problems, op_recorded,
    served_mismatch, EpochLog, MapRead,
};
use lsm::replicated::shard::shard_addr;
use lsm::replicated::{
    Admin, Client, ClientError, MapOp, MapStats, MetaClient, RequestKind, ResponseBody, ShardMap,
    ShardedClient, TxnError,
};
use lsm::si_check::{check_si, TxnRecord};
use lsm::zone_check::zone_check;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Ports per node with the split nemesis (one per shard id it can create).
const SPLIT_PORTS: u16 = 64;
/// Ports per node in meta mode. Shard ids are never reused, a race takes
/// two at once and a long chunk splits hundreds of times.
const META_SHARD_PORTS: u16 = 1000;
/// Replicas of the meta group in meta mode.
const META_REPLICAS: usize = 3;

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
    /// Node i listens on this + gap (i - 1). Default 7100, or 12000 with
    /// `--meta` (so both kinds of run fit on one machine at once).
    #[arg(long)]
    base_port: Option<u16>,
    /// Comma-separated subset of kill,pause,partition,stall,learner,skew,
    /// split (with `--meta`: kill,pause,partition,stall,split,admin-kill,
    /// admin-race,resume-race); "none" for a control run.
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
    /// Meta mode (register mode only; see the module docs): the shard map
    /// lives in a three-replica meta group, splits and merges are `rkv
    /// ... --meta` processes, the faults reach the meta replicas too, and
    /// the map is checked beside the history.
    #[arg(long)]
    meta: bool,
    /// `--meta`: meta replica j listens on this + j - 1.
    #[arg(long, default_value_t = 11_900)]
    meta_port: u16,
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
    /// A replica of the meta group (`rkv meta-server`), not a data node.
    meta: bool,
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
    /// The meta group's `--peer` list (meta mode).
    meta_peers: Vec<String>,
}

impl Cluster {
    fn spawn(&mut self, idx: usize) {
        if self.nodes[idx].meta {
            return self.spawn_meta(idx);
        }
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

    /// One replica of the meta group. Its log is `node<id>.log` in its own
    /// directory, like a data node's, so the log readers below take both.
    fn spawn_meta(&mut self, idx: usize) {
        let n = &mut self.nodes[idx];
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(n.dir.join(format!("node{}.log", n.id)))
            .expect("log file");
        let mut cmd = Command::new(&self.rkv);
        cmd.arg("meta-server")
            .arg("--id")
            .arg(n.id.to_string())
            .arg("--dir")
            .arg(n.dir.join("data"))
            .arg("--chaos")
            .arg("--tick-ms")
            .arg(self.tick_ms.to_string())
            .arg("--election-tick")
            .arg("15")
            // Low, so a replica that was down or cut off for a few dozen
            // map changes catches up by snapshot.
            .arg("--snapshot-threshold")
            .arg("40")
            .stdout(Stdio::null())
            .stderr(log);
        for p in &self.meta_peers {
            cmd.arg("--peer").arg(p);
        }
        n.child = Some(cmd.spawn().expect("spawn rkv meta-server"));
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
    let meta_mode = args.meta;
    assert!(
        !(meta_mode && args.txn),
        "--meta runs in register mode only"
    );
    // Meta mode: the admin nemeses run in a thread of their own, beside
    // the faults, so a fault can land in the middle of a split or merge.
    let (admin_actions, fault_nemeses): (Vec<String>, Vec<String>) = if meta_mode {
        for x in &nemeses {
            assert!(
                META_ADMIN_NEMESES.contains(&x.as_str())
                    || META_FAULT_NEMESES.contains(&x.as_str()),
                "--meta takes the nemeses {META_FAULT_NEMESES:?} and {META_ADMIN_NEMESES:?}, not {x}"
            );
        }
        nemeses
            .iter()
            .cloned()
            .partition(|x| META_ADMIN_NEMESES.contains(&x.as_str()))
    } else {
        (Vec::new(), nemeses.clone())
    };
    // The split nemesis's own admin, with its map in this process. In meta
    // mode the map is the meta group's and the admins are `rkv` processes.
    let file_split = split_nemesis && !meta_mode;
    // Register clients route over a shard map, and one reader stays on
    // each node.
    let sharded = split_nemesis || meta_mode;
    // Ports between nodes: shard s of a node listens on its base + s.
    let gap: u16 = if meta_mode {
        META_SHARD_PORTS
    } else if split_nemesis {
        SPLIT_PORTS
    } else {
        10
    };
    let base_port = args
        .base_port
        .unwrap_or(if meta_mode { 12_000 } else { 7100 });

    let mut nodes = Vec::new();
    let mut peers = Vec::new();
    for i in 1..=args.nodes {
        // Node i listens on base + gap (i - 1); its shard s on that + s.
        let addr = format!("127.0.0.1:{}", base_port + gap * (i as u16 - 1));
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
            meta: false,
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
            addr: format!("127.0.0.1:{}", base_port + gap * (i as u16 - 1)),
            dir: ndir,
            child: None,
            paused: false,
            join: true,
            skew_ms: 0,
            meta: false,
        });
    }
    // The meta group's replicas come after the data nodes in the cluster,
    // so kills, pauses, the liveness checks and the final restart take
    // them like any node.
    let mut meta_peers = Vec::new();
    if meta_mode {
        for j in 1..=META_REPLICAS as u64 {
            let addr = format!("127.0.0.1:{}", args.meta_port + j as u16 - 1);
            meta_peers.push(format!("{j}={addr}"));
            let ndir = dir.join(format!("m{j}"));
            fs::create_dir_all(&ndir).unwrap();
            nodes.push(Node {
                id: j,
                addr,
                dir: ndir,
                child: None,
                paused: false,
                join: false,
                skew_ms: 0,
                meta: true,
            });
        }
    }
    let mut cluster = Cluster {
        nodes,
        exits: Vec::new(),
        rkv,
        peers,
        tick_ms: args.tick_ms,
        trace_mb: args.trace_mb,
        check_quorum: !args.no_check_quorum,
        meta_peers,
    };
    let rkv = cluster.rkv.clone();
    for i in 0..cluster.nodes.len() {
        cluster.spawn(i);
    }
    // Clients and the final-state check use the voters only.
    let every_addr = cluster.addrs();
    let addrs: Vec<String> = every_addr[..args.nodes as usize].to_vec();
    let spare = learner_nemesis.then(|| (args.nodes + 1, every_addr[args.nodes as usize].clone()));
    let meta_addrs: Vec<String> = if meta_mode {
        every_addr[args.nodes as usize..].to_vec()
    } else {
        Vec::new()
    };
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
    // Meta mode: the first map, installed by the CLI as an operator would.
    if meta_mode {
        init_meta_map(&rkv, &meta_addrs, &addrs);
    }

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
    // Meta mode: what the map readers and the admin nemesis record, and
    // one reader that starts at each meta replica.
    let meta_run: Option<Arc<MetaRun>> = meta_mode.then(|| {
        Arc::new(MetaRun::new(
            rkv.clone(),
            meta_addrs.clone(),
            dir.join("admin"),
            start,
        ))
    });
    let readers_stop = Arc::new(AtomicBool::new(false));
    let map_readers: Vec<thread::JoinHandle<()>> = meta_run
        .iter()
        .flat_map(|run| {
            (0..META_REPLICAS).map(|i| spawn_map_reader(run.clone(), i, readers_stop.clone()))
        })
        .collect();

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
        let meta_run = meta_run.clone();
        workers.push(thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(args.seed * 1000 + w as u64);
            let mut client: Box<dyn Register> = if let Some(run) = meta_run {
                Box::new(MetaRouted::connect(run, w, op_timeout))
            } else if sharded {
                Box::new(routed_client(addrs, op_timeout))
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
    let pinned: Vec<String> = if (learner_nemesis || sharded || args.pinned_readers) && !args.txn {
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
        let meta_run = meta_run.clone();
        workers.push(thread::spawn(move || {
            let mut rng = StdRng::seed_from_u64(args.seed * 1000 + 500 + r as u64);
            let pin = |addr: String| {
                let mut client = Client::new(vec![addr]);
                client.timeout = op_timeout;
                client.rpc_timeout = Duration::from_millis(1000);
                client
            };
            let mut client = pin(addr.clone());
            // Meta mode: this node's replica of each shard, as needed.
            let mut by_shard: BTreeMap<u64, Client> = BTreeMap::new();
            while !stop.load(Ordering::Relaxed) {
                let key = rng.gen_range(0..keys);
                let invoke = start.elapsed().as_micros() as u64;
                // Meta mode: shards stay split, so the reader asks this
                // node's replica of the shard that the newest map a reader
                // has seen gives the key (a stale pick is refused with
                // `WrongShard` and counted, like any read of a moved key).
                let client = match &meta_run {
                    Some(run) => {
                        let (shard, live) = run.shard_of(format!("reg{key}").as_bytes());
                        if !by_shard.contains_key(&shard) {
                            by_shard.retain(|id, _| live.contains(id));
                            let at = shard_addr(&addr, shard).expect("shard address");
                            by_shard.insert(shard, pin(at));
                        }
                        by_shard.get_mut(&shard).unwrap()
                    }
                    None => &mut client,
                };
                read_register(client, key, invoke, start, &history, &stats);
            }
        }));
    }

    // Nemesis.
    let schedule: Arc<Mutex<Vec<NemesisEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let nemesis_thread = {
        let cluster = cluster.clone();
        let stop = stop.clone();
        let schedule = schedule.clone();
        let nemeses = fault_nemeses.clone();
        let chaos_addrs = chaos_addrs.clone();
        let all_chaos = all_chaos.clone();
        let n = args.nodes as usize;
        let meta_run = meta_run.clone();
        let meta_addrs = meta_addrs.clone();
        let bases = addrs.clone();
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
                // In meta mode a fault lands on a data node or on a meta
                // replica (cluster indexes n and up), one draw either way.
                let idx = rng.gen_range(0..n + meta_addrs.len());
                let who = |idx: usize| {
                    if idx < n {
                        format!("node {}", idx + 1)
                    } else {
                        format!("meta replica {}", idx - n + 1)
                    }
                };
                // Meta mode: the faults that reached a meta replica.
                let on_meta = |what: &str| {
                    if let (Some(run), true) = (&meta_run, idx >= n) {
                        let mut c = run.counts.lock().unwrap();
                        *c.meta_replica_faults.entry(what.to_string()).or_default() += 1;
                    }
                };
                // The data nodes' servers a partition or stall reaches:
                // shard 0's, or in meta mode those of every shard in the
                // newest map a reader has seen.
                let chaos_now = || match &meta_run {
                    Some(run) => run.shard_servers(&bases),
                    None => chaos_addrs.clone(),
                };
                match action.as_str() {
                    "kill" => {
                        let mut c = cluster.lock().unwrap();
                        if c.alive(idx) {
                            c.kill(idx);
                            note(&schedule, format!("kill -9 {}", who(idx)));
                            on_meta("kill");
                        }
                        drop(c);
                        thread::sleep(Duration::from_millis(rng.gen_range(500..3000)));
                        let mut c = cluster.lock().unwrap();
                        if !c.alive(idx) {
                            c.spawn(idx);
                            note(&schedule, format!("restart {}", who(idx)));
                        }
                    }
                    "pause" => {
                        let mut c = cluster.lock().unwrap();
                        if c.alive(idx) && c.signal(idx, "-STOP") {
                            c.nodes[idx].paused = true;
                            note(&schedule, format!("SIGSTOP {}", who(idx)));
                            on_meta("pause");
                        }
                        drop(c);
                        thread::sleep(Duration::from_millis(rng.gen_range(300..2500)));
                        let mut c = cluster.lock().unwrap();
                        if c.nodes[idx].paused && c.signal(idx, "-CONT") {
                            c.nodes[idx].paused = false;
                            note(&schedule, format!("SIGCONT {}", who(idx)));
                        }
                    }
                    "partition" if idx >= n => {
                        // One meta replica cut off from the other two.
                        let isolated = (idx - n + 1) as u64;
                        let others: Vec<u64> = (1..=meta_addrs.len() as u64)
                            .filter(|i| *i != isolated)
                            .collect();
                        for (i, addr) in meta_addrs.iter().enumerate() {
                            let mut cl = Client::new(vec![addr.clone()]);
                            cl.rpc_timeout = Duration::from_millis(300);
                            let from = if i as u64 + 1 == isolated {
                                others.clone()
                            } else {
                                vec![isolated]
                            };
                            let _ = cl.chaos(from, 0);
                        }
                        note(&schedule, format!("isolate {}", who(idx)));
                        on_meta("partition");
                        thread::sleep(Duration::from_millis(rng.gen_range(1000..4000)));
                        let failed = clear_chaos_all(&meta_addrs, 3);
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
                    "partition" => {
                        let isolated = (idx + 1) as u64;
                        let others: Vec<u64> = (1..=n as u64).filter(|i| *i != isolated).collect();
                        for (i, node_addrs) in chaos_now().iter().enumerate() {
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
                        // Meta mode: the shards in the map now. One merged
                        // away during the cut no longer answers, and one
                        // split off during it never had the cut.
                        let failed = match &meta_run {
                            Some(_) => clear_chaos_all(&chaos_now().concat(), 3),
                            None => clear_chaos_all(&all_chaos, 3),
                        };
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
                        let targets = if idx >= n {
                            vec![meta_addrs[idx - n].clone()]
                        } else {
                            chaos_now()[idx].clone()
                        };
                        for a in &targets {
                            let mut cl = Client::new(vec![a.clone()]);
                            cl.rpc_timeout = Duration::from_millis(300);
                            if cl.chaos(vec![], 200).is_ok() {
                                stalled.push(cl);
                            }
                        }
                        if !stalled.is_empty() {
                            note(&schedule, format!("disk stall 200 ms on {}", who(idx)));
                            on_meta("stall");
                            thread::sleep(Duration::from_millis(rng.gen_range(1000..3000)));
                            for cl in &mut stalled {
                                let _ = cl.chaos(vec![], 0);
                            }
                            note(&schedule, format!("stall off on {}", who(idx)));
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

    // Meta mode: the admin nemesis, beside the faults.
    let admin_thread = meta_run
        .clone()
        .filter(|_| !admin_actions.is_empty())
        .map(|run| {
            let (stop, schedule) = (stop.clone(), schedule.clone());
            let (actions, seed, keys) = (admin_actions.clone(), args.seed, args.keys);
            thread::spawn(move || admin_nemesis(&run, &actions, seed, keys, &stop, &schedule))
        });

    thread::sleep(Duration::from_secs(args.duration));
    stop.store(true, Ordering::Relaxed);
    let split_admin = nemesis_thread.join().unwrap();
    // It kills the admins it has running: their steps stay pending for
    // the final resume.
    if let Some(t) = admin_thread {
        t.join().unwrap();
    }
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
    // Meta mode: every meta replica, and every server of a shard in the
    // newest map that answers at all (a shard whose merge was cut short
    // after its replicas were retired is still in the map, and gone).
    let all_chaos = match &meta_run {
        Some(run) => {
            let mut live = run.shard_servers(&addrs).concat();
            live.extend(meta_addrs.iter().cloned());
            let silent = not_answering(&live, Duration::from_secs(10));
            live.retain(|a| !silent.contains(a));
            live
        }
        None => all_chaos,
    };
    let not_cleared = clear_chaos_all(&all_chaos, 25);
    if !not_cleared.is_empty() {
        eprintln!("warning: chaos not cleared on {not_cleared:?}");
    }
    for w in workers {
        w.join().unwrap();
    }
    // Meta mode: finish whatever an admin left pending, then check the
    // final map against the cluster and read every register through it.
    let meta_final = meta_run
        .as_ref()
        .map(|run| run.final_checks(args.keys, &history, &schedule));
    // The split nemesis merges back to one shard, so the final-state check
    // below reads every register from shard 0 on every node.
    if file_split {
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
        // Meta mode: the replicas of the shard the final map gives the
        // key. Not compared when a check of the final map failed or was
        // undecided: the map then does not say where the key lives, the
        // run is no pass already, and each read of a replica that is not
        // there would wait out its timeout (`meta.final_state_compared`).
        let replicas: Vec<String> = match &meta_final {
            Some(f) if f.sound() => f
                .map
                .as_ref()
                .and_then(|m| m.locate(&kb).map(|d| m.shard_addrs(d)))
                .unwrap_or_default(),
            Some(_) => Vec::new(),
            None => addrs.clone(),
        };
        for addr in &replicas {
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

    // The map readers stop before the nodes do, so a read that fails is
    // one the faults caused.
    readers_stop.store(true, Ordering::Relaxed);
    for r in map_readers {
        r.join().unwrap();
    }
    {
        let mut c = cluster.lock().unwrap();
        c.reap(start.elapsed());
        node_problems.append(&mut c.exits);
        for i in 0..c.nodes.len() {
            c.kill(i);
        }
    }
    // Meta mode: the map checks, and the counts for the report.
    let meta_report = meta_run
        .as_ref()
        .zip(meta_final)
        .map(|(run, f)| run.report(f, !admin_actions.is_empty()));
    if let Some(m) = &meta_report {
        node_problems.extend(m.invalid.iter().cloned());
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
    // A map check that failed is a violation; one that could not be
    // decided is no pass, and neither is a run whose admins changed nothing.
    let mut map_failed: Vec<String> = Vec::new();
    if let Some(m) = &meta_report {
        map_failed = m.failed.clone();
        sanity.extend(m.undecided.iter().cloned());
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
                    "pinned_readers": (learner_nemesis || sharded || args.pinned_readers) && !args.txn,
                    // The shard map in a meta group, and where both listen.
                    "meta": meta_mode, "base_port": base_port,
                    "meta_port": meta_mode.then_some(args.meta_port),
                    "lock_ttl_ms": args.txn.then_some(args.lock_ttl_ms),
                    "negative_controls_build": cfg!(feature = "negative-controls"),
                    "rkv_break": std::env::var("RKV_BREAK").ok() },
        // How often the negative control's bug fired, from the node logs
        // (empty for a correct build).
        "rkv_break_fired": break_fired(&dirs),
        "apply_errors": apply_errors,
        // Meta mode: what the admins and the faults on the meta replicas
        // did, and each map check's result (null in the other modes).
        "meta": meta_report.as_ref().map(|m| &m.json),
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
        || txn_result.as_ref().is_some_and(|r| r.verdict.is_err())
        || !map_failed.is_empty();
    if ends_invalid(&node_problems, violated) {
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
    if !map_failed.is_empty() {
        eprintln!("MAP VIOLATION: {}", map_failed.join("; "));
        if let Err(e @ CheckError::NotLinearizable(_)) = &verdict {
            eprintln!("VIOLATION: {e}");
        }
        std::process::exit(1);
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

/// Whether the run ends as invalid (exit 4). A violation outranks it: a
/// run with a node problem (a node that exited on its own, an admin ended
/// by a foreign signal) and a violation (not linearizable, not snapshot
/// isolated, a failed map check) exits 1.
fn ends_invalid(node_problems: &[String], violated: bool) -> bool {
    !node_problems.is_empty() && !violated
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

// ---- meta mode: the shard map in the meta group -----------------------------

/// The nemeses of meta mode that run `rkv` admin processes.
const META_ADMIN_NEMESES: [&str; 4] = ["split", "admin-kill", "admin-race", "resume-race"];
/// The faults of meta mode; each lands on a data node or a meta replica.
const META_FAULT_NEMESES: [&str; 4] = ["kill", "pause", "partition", "stall"];
/// An admin still running after this long is killed, as one that hung
/// would be; its step stays pending for a resume.
const ADMIN_DEADLINE: Duration = Duration::from_secs(8);
/// The admin-kill nemesis kills its admin at a moment drawn from this many
/// milliseconds after starting it: about as long as a split or merge takes
/// on a quiet cluster, so most kills land partway through one.
const ADMIN_KILL_WITHIN_MS: u64 = 400;
/// The error of the known issue PR 148 is fixing: of two runners carrying
/// out one pending merge, the slower is refused after the faster finished.
const MERGE_ALREADY_DONE: &str = "no merge in progress";

/// The split nemesis's register client (not meta mode's): it routes over
/// its own copy of the one-shard map, stale from the first split on and
/// corrected only by `WrongShard` replies.
fn routed_client(addrs: Vec<String>, op_timeout: Duration) -> ShardedClient {
    let nodes = (1..=addrs.len() as u64).zip(addrs).collect();
    let mut c = ShardedClient::new(ShardMap::single(nodes));
    c.timeout = op_timeout;
    c
}

/// Meta mode's register client: a `ShardedClient` of the meta group
/// (`ShardedClient::connect`). It fetches the map when it starts, and again
/// when a shard answers `WrongShard` or `Frozen` or does not answer, so the
/// run exercises that refresh under the faults. After every request the
/// epoch of its map is held against the highest it has had
/// (`client_epoch_never_goes_back`), and when it is dropped its fetch
/// counts join the report (`meta.client_map`).
struct MetaRouted {
    c: ShardedClient,
    run: Arc<MetaRun>,
    who: usize,
    epoch: u64,
}

impl MetaRouted {
    fn connect(run: Arc<MetaRun>, who: usize, op_timeout: Duration) -> MetaRouted {
        let mut c = ShardedClient::connect(run.addrs.clone(), 0)
            .unwrap_or_else(|e| panic!("client {who}: no map from the meta group: {e:?}"));
        c.timeout = op_timeout;
        let epoch = c.map().epoch;
        MetaRouted { c, run, who, epoch }
    }

    fn seen(&mut self) {
        let now = self.c.map().epoch;
        self.run.client_steps.fetch_add(1, Ordering::Relaxed);
        if let Some(problem) = client_epoch_step(self.who, &mut self.epoch, now) {
            self.run.client_problems.lock().unwrap().push(problem);
        }
    }
}

impl Register for MetaRouted {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        let r = self.c.get(key);
        self.seen();
        r
    }
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        let r = self.c.put(key, value);
        self.seen();
        r
    }
}

impl Drop for MetaRouted {
    fn drop(&mut self) {
        let mut t = self.run.client_map.lock().unwrap();
        t.add(&self.c.map_stats, self.epoch);
    }
}

/// What the register clients' map fetches came to (the report's
/// `meta.client_map`), summed over the clients.
#[derive(Default, serde::Serialize)]
struct ClientMapCounts {
    clients: u64,
    /// Requests for the map sent to the meta group, those that gave the
    /// client a map it took (a newer one, or its first), and those not
    /// answered. Each client's first fetch, the one `connect` makes, is in
    /// `fetches` and in `adopted`.
    fetches: u64,
    adopted: u64,
    /// `adopted` without each client's first: the times a client replaced
    /// its map with a newer one while it ran.
    refreshed: u64,
    unanswered: u64,
    /// The highest epoch any client's map reached.
    highest_epoch: u64,
}

impl ClientMapCounts {
    /// Add one client's counts, and the highest epoch its map had.
    fn add(&mut self, s: &MapStats, epoch: u64) {
        self.clients += 1;
        self.fetches += s.fetches;
        self.adopted += s.adopted;
        // `connect` counts the map it starts with as adopted.
        self.refreshed += s.adopted.saturating_sub(1);
        self.unanswered += s.failed;
        self.highest_epoch = self.highest_epoch.max(epoch);
    }
}

/// `rkv init-map --meta`: the first map, one shard on every data node.
fn init_meta_map(rkv: &Path, meta_addrs: &[String], bases: &[String]) {
    let mut cmd = Command::new(rkv);
    cmd.arg("init-map").arg("--meta").arg(meta_addrs.join(","));
    for (i, b) in bases.iter().enumerate() {
        cmd.arg("--node").arg(format!("{}={b}", i + 1));
    }
    let out = cmd.output().expect("run rkv init-map");
    assert!(
        out.status.success(),
        "rkv init-map --meta failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// One `rkv` admin command of meta mode.
#[derive(Clone, Debug, PartialEq, Eq)]
enum AdminCmd {
    /// `rkv split --meta M <key>`.
    Split(String),
    /// `rkv merge --meta M <left>`.
    Merge(u64),
    /// `rkv resume --meta M`.
    Resume,
}

impl std::fmt::Display for AdminCmd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AdminCmd::Split(at) => write!(f, "split at {at}"),
            AdminCmd::Merge(left) => write!(f, "merge into shard {left}"),
            AdminCmd::Resume => write!(f, "resume"),
        }
    }
}

/// What the admin nemesis does on one turn.
#[derive(Clone, Debug, PartialEq, Eq)]
enum AdminPlan {
    /// One admin, left to finish.
    One(AdminCmd),
    /// One admin, killed after this long if it is still running.
    Killed(AdminCmd, Duration),
    /// Two admins started together.
    Pair(AdminCmd, AdminCmd),
    /// An admin, and a `resume` started this long after it: two runners
    /// for one pending step.
    WithResume(AdminCmd, Duration),
}

struct AdminChild {
    n: u64,
    cmd: AdminCmd,
    started: Instant,
    child: Child,
    out: PathBuf,
    err: PathBuf,
}

/// How one admin process ended.
struct AdminExit {
    n: u64,
    cmd: AdminCmd,
    /// Its exit code; `None` if a signal ended it.
    code: Option<i32>,
    /// The signal that ended it, the harness's own kill included.
    signal: Option<i32>,
    /// Killed by the harness: `nemesis` (the admin-kill nemesis's random
    /// moment), `deadline` ([`ADMIN_DEADLINE`]) or `stop` (the run ended).
    killed: Option<&'static str>,
    /// How long it ran.
    ms: u64,
    stdout: String,
    stderr: String,
}

/// What the admins and the faults on the meta replicas did (the report's
/// `meta.admin`).
#[derive(Default, serde::Serialize)]
struct AdminCounts {
    /// Admin processes started, of every kind, and the longest any ran.
    started: u64,
    slowest_admin_ms: u64,
    /// `rkv split --meta` and `rkv merge --meta` runs that exited 0.
    splits: u64,
    merges: u64,
    /// `rkv resume --meta` runs that exited 0 having finished a pending
    /// step, and ones that found nothing pending.
    resumes: u64,
    resumes_nothing_pending: u64,
    /// Admins the admin-kill nemesis killed while they ran, and kills that
    /// came after the admin had exited.
    admin_kills: u64,
    admin_kills_too_late: u64,
    /// Admins killed at their deadline, and at the end of the run.
    deadline_kills: u64,
    stop_kills: u64,
    /// Two admins started at once (admin-race): on one key (or one left
    /// shard), on two.
    races_same_key: u64,
    races_different_keys: u64,
    /// An admin with a `resume` started beside it, and two resumes at once
    /// (resume-race).
    races_with_resume: u64,
    races_two_resumes: u64,
    /// Admins that exited non-zero, by kind ([`admin_failure_kind`]).
    failures: BTreeMap<String, u64>,
    /// The first few of those that fit no kind.
    failure_samples: Vec<String>,
    /// Admins ended by a signal this harness did not send: the `rkv`
    /// command crashed, or something outside the run killed it. Either
    /// way the run is not valid evidence (exit 4, as for a node that
    /// exits on its own).
    died_of_signal: Vec<String>,
    /// The known issue ([`MERGE_ALREADY_DONE`]): how often the map, read
    /// again, showed the merge recorded and nothing pending (tolerated),
    /// how often it was still pending (a later resume's job), and how
    /// often the map could not be read to tell.
    merge_double_run_tolerated: u64,
    merge_double_run_still_pending: u64,
    merge_double_run_unread: u64,
    /// Turns on which the admin nemesis could not read the map to plan.
    map_unreadable: u64,
    /// Faults that reached a meta replica, by nemesis.
    meta_replica_faults: BTreeMap<String, u64>,
}

/// One map check's result for the report.
#[derive(serde::Serialize)]
struct MapCheck {
    #[serde(skip)]
    name: &'static str,
    /// `pass`, `fail`, or `undecided` (it could not be checked).
    result: &'static str,
    /// How many things it looked at (map reads, epochs, changes, shards,
    /// registers).
    checked: u64,
    /// What is wrong, or why it could not be checked (the first few).
    problems: Vec<String>,
}

impl MapCheck {
    /// `fail` on any problem, else `undecided` on any open question or
    /// when nothing was looked at, else `pass`.
    fn new(name: &'static str, checked: u64, problems: Vec<String>, open: Vec<String>) -> MapCheck {
        let (result, mut why) = if !problems.is_empty() {
            ("fail", problems)
        } else if !open.is_empty() {
            ("undecided", open)
        } else if checked == 0 {
            ("undecided", vec!["nothing to check".to_string()])
        } else {
            ("pass", Vec::new())
        };
        let more = why.len().saturating_sub(8);
        why.truncate(8);
        if more > 0 {
            why.push(format!("and {more} more"));
        }
        MapCheck {
            name,
            result,
            checked,
            problems: why,
        }
    }
}

/// What [`MetaRun::final_checks`] found: the final map, if it could be
/// read, and the checks made against the live cluster.
struct MetaFinal {
    map: Option<ShardMap>,
    checks: Vec<MapCheck>,
}

impl MetaFinal {
    /// Every check of the final map passed.
    fn sound(&self) -> bool {
        self.checks.iter().all(|c| c.result == "pass")
    }
}

/// The report's `meta` object, and what decides the exit code.
struct MetaReport {
    json: serde_json::Value,
    /// One line per failed check: a violation (exit 1).
    failed: Vec<String>,
    /// One line per undecided check: not a pass (exit 3).
    undecided: Vec<String>,
    /// What makes the run invalid (exit 4): an admin that died of a signal
    /// the harness did not send.
    invalid: Vec<String>,
}

/// The number that follows the first `name` in `s`.
fn number_after(s: &str, name: &str) -> Option<u64> {
    let rest = &s[s.find(name)? + name.len()..];
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

/// The first `MapOp` in `text`, as `{:?}` prints one: `rkv resume` names
/// the step it finished that way, and an admin the step it left pending.
fn parse_map_op(text: &str) -> Option<MapOp> {
    let (split, merge) = (text.find("Split {"), text.find("Merge {"));
    let body = |from: usize| -> Option<&str> {
        let rest = &text[from..];
        Some(&rest[..=rest.find('}')?])
    };
    match (split, merge) {
        (Some(s), m) if m.is_none_or(|m| s < m) => {
            let body = body(s)?;
            let list = &body[body.find(" at: [")? + 6..];
            let at = list[..list.find(']')?]
                .split(',')
                .map(str::trim)
                .filter(|x| !x.is_empty())
                .map(|x| x.parse::<u8>().ok())
                .collect::<Option<Vec<u8>>>()?;
            Some(MapOp::Split {
                shard: number_after(body, "{ shard: ")?,
                at,
                new_shard: number_after(body, "new_shard: ")?,
            })
        }
        (_, Some(m)) => {
            let body = body(m)?;
            Some(MapOp::Merge {
                left: number_after(body, "left: ")?,
                right: number_after(body, "right: ")?,
            })
        }
        _ => None,
    }
}

/// The step an admin that exited 0 reported done, from what it printed:
/// `shard 3 now serves [reg2, ...); map epoch 9` (a split names its key
/// and new id, not its parent; `op_recorded` does not need it), `shard 3
/// merged into shard 0`, `finished Merge { left: 0, right: 3 }`. `None`
/// for a resume that found nothing pending.
fn acked_op(cmd: &AdminCmd, stdout: &str) -> Option<MapOp> {
    match cmd {
        AdminCmd::Split(at) => Some(MapOp::Split {
            shard: 0,
            at: at.clone().into_bytes(),
            new_shard: number_after(stdout, "shard ")?,
        }),
        AdminCmd::Merge(left) => Some(MapOp::Merge {
            left: *left,
            right: number_after(stdout, "shard ")?,
        }),
        AdminCmd::Resume => parse_map_op(stdout),
    }
}

/// Why an admin exited non-zero, from its stderr. Under faults most of
/// these are expected: the report counts them by kind.
fn admin_failure_kind(stderr: &str) -> &'static str {
    let has = |what: &str| stderr.contains(what);
    if has(MERGE_ALREADY_DONE) {
        "merge refused: no merge in progress (two runners, known issue)"
    } else if has("stays pending") {
        "failed on the cluster, left pending"
    } else if has("the map's pending change is now") {
        "finish found another change pending"
    } else if has("another change is pending") {
        "gave up waiting for a pending change"
    } else if has("already starts shard")
        || has("right neighbour")
        || has("rejected: no shard ")
        || has("key not covered")
    {
        "refused: the step no longer applies"
    } else if has("unavailable") {
        "unavailable"
    } else {
        "other"
    }
}

/// The register keys shard `map` could be split at: every key but the
/// first that does not start a shard already.
fn split_keys(map: &ShardMap, keys: u64) -> Vec<String> {
    (1..keys)
        .map(|k| format!("reg{k}"))
        .filter(|k| !map.shards.iter().any(|s| s.start == k.as_bytes()))
        .collect()
}

/// The shards of `map` with a right neighbour to merge in.
fn merge_lefts(map: &ShardMap) -> Vec<u64> {
    map.shards
        .iter()
        .filter(|s| !s.end.is_empty())
        .map(|s| s.id)
        .collect()
}

/// The admin nemesis's next turn, from the map it just read. A pending
/// step is resumed before anything else is tried (another structural
/// change would only wait for it): by one `resume`, by two at once
/// (`resume-race`), or by one that is killed in turn (`admin-kill`).
/// Otherwise one of `actions`: `split` (a split or a merge, left to
/// finish), `admin-kill` (the same, killed at a random moment),
/// `admin-race` (two at once, on one key or left shard or on two),
/// `resume-race` (one, with a `resume` started beside it). `None`: nothing
/// can be done on this map.
fn plan_admin(
    map: &ShardMap,
    actions: &[String],
    keys: u64,
    rng: &mut StdRng,
) -> Option<AdminPlan> {
    let has = |a: &str| actions.iter().any(|x| x == a);
    if map.pending.is_some() {
        return Some(match rng.gen_range(0..20) {
            0..=4 if has("resume-race") => AdminPlan::Pair(AdminCmd::Resume, AdminCmd::Resume),
            5..=7 if has("admin-kill") => AdminPlan::Killed(
                AdminCmd::Resume,
                Duration::from_millis(rng.gen_range(0..ADMIN_KILL_WITHIN_MS)),
            ),
            _ => AdminPlan::One(AdminCmd::Resume),
        });
    }
    // Two ids in hand for a race: each node has a port per shard id.
    let room = map.next_shard_id() + 2 < u64::from(META_SHARD_PORTS);
    let splits: Vec<AdminCmd> = if room {
        split_keys(map, keys)
            .into_iter()
            .map(AdminCmd::Split)
            .collect()
    } else {
        Vec::new()
    };
    let merges: Vec<AdminCmd> = merge_lefts(map).into_iter().map(AdminCmd::Merge).collect();
    let pool = match (splits.is_empty(), merges.is_empty()) {
        (true, true) => return None,
        (false, true) => splits,
        (true, false) => merges,
        (false, false) if rng.gen_bool(0.5) => splits,
        (false, false) => merges,
    };
    let first = rng.gen_range(0..pool.len());
    let cmd = pool[first].clone();
    Some(match actions[rng.gen_range(0..actions.len())].as_str() {
        "admin-kill" => AdminPlan::Killed(
            cmd,
            Duration::from_millis(rng.gen_range(0..ADMIN_KILL_WITHIN_MS)),
        ),
        "admin-race" if rng.gen_bool(0.5) => AdminPlan::Pair(cmd.clone(), cmd),
        // Another key, or another left shard, when the map has one.
        "admin-race" => {
            let other = (first + rng.gen_range(1..pool.len().max(2))) % pool.len();
            AdminPlan::Pair(cmd, pool[other].clone())
        }
        "resume-race" => AdminPlan::WithResume(cmd, Duration::from_millis(rng.gen_range(0..300))),
        _ => AdminPlan::One(cmd),
    })
}

/// Wait for admin processes. `kill` names one to kill at a moment (the
/// admin-kill nemesis); whatever still runs at `deadline`, or once `stop`
/// is set, is killed too. Only processes this harness started.
fn wait_admins(
    children: Vec<AdminChild>,
    kill: Option<(usize, Instant)>,
    deadline: Instant,
    stop: Option<&AtomicBool>,
) -> Vec<AdminExit> {
    let mut running: Vec<Option<AdminChild>> = children.into_iter().map(Some).collect();
    let mut exits: Vec<Option<AdminExit>> = running.iter().map(|_| None).collect();
    let mut kill = kill;
    while running.iter().any(Option::is_some) {
        let now = Instant::now();
        let stopping = stop.is_some_and(|s| s.load(Ordering::Relaxed));
        for i in 0..running.len() {
            let Some(c) = running[i].as_mut() else {
                continue;
            };
            let mut killed = None;
            let mut status = c.child.try_wait().ok().flatten();
            if status.is_none() {
                killed = if kill.is_some_and(|(k, at)| k == i && now >= at) {
                    Some("nemesis")
                } else if now >= deadline {
                    Some("deadline")
                } else if stopping {
                    Some("stop")
                } else {
                    None
                };
                if killed.is_some() {
                    let _ = c.child.kill();
                    status = c.child.wait().ok();
                }
            }
            let Some(status) = status else { continue };
            let c = running[i].take().unwrap();
            exits[i] = Some(AdminExit {
                n: c.n,
                cmd: c.cmd,
                code: status.code(),
                signal: status.signal(),
                killed,
                ms: c.started.elapsed().as_millis() as u64,
                stdout: fs::read_to_string(&c.out).unwrap_or_default(),
                stderr: fs::read_to_string(&c.err).unwrap_or_default(),
            });
        }
        // A kill that found its admin gone is not tried again.
        if kill.is_some_and(|(k, at)| now >= at && running[k].is_none()) {
            kill = None;
        }
        thread::sleep(Duration::from_millis(2));
    }
    exits.into_iter().flatten().collect()
}

/// Meta mode's state for one run: how to reach the meta group, what the
/// map readers saw, and what the admin nemesis did.
struct MetaRun {
    rkv: PathBuf,
    /// The meta replicas' addresses.
    addrs: Vec<String>,
    /// Where each admin's stdout and stderr go (`<n>-<what>.out`, `.err`).
    admin_dir: PathBuf,
    /// The run's start: every time recorded here counts from it, as the
    /// history's do.
    start: Instant,
    /// The newest map any read returned.
    latest: Mutex<Option<ShardMap>>,
    /// Every answered read of the map.
    reads: Mutex<Vec<MapRead>>,
    read_failures: AtomicU64,
    log: Mutex<EpochLog>,
    /// What the reads showed wrong as they came in: one epoch naming two
    /// maps or the id allocator going back, and unsound layouts.
    epoch_problems: Mutex<Vec<String>>,
    layout_problems: Mutex<Vec<String>>,
    counts: Mutex<AdminCounts>,
    /// Changes an admin reported done, held against the map: how many,
    /// the ones the map did not record, and the ones no read could check.
    acks_checked: AtomicU64,
    ack_problems: Mutex<Vec<String>>,
    acks_unverified: Mutex<Vec<String>>,
    /// The register clients ([`MetaRouted`]): requests after which a
    /// client's epoch was looked at, the times it had gone down, and the
    /// clients' fetch counts.
    client_steps: AtomicU64,
    client_problems: Mutex<Vec<String>>,
    client_map: Mutex<ClientMapCounts>,
}

impl MetaRun {
    fn new(rkv: PathBuf, addrs: Vec<String>, admin_dir: PathBuf, start: Instant) -> MetaRun {
        fs::create_dir_all(&admin_dir).unwrap();
        MetaRun {
            rkv,
            addrs,
            admin_dir,
            start,
            latest: Mutex::new(None),
            reads: Mutex::new(Vec::new()),
            read_failures: AtomicU64::new(0),
            log: Mutex::new(EpochLog::default()),
            epoch_problems: Mutex::new(Vec::new()),
            layout_problems: Mutex::new(Vec::new()),
            counts: Mutex::new(AdminCounts::default()),
            acks_checked: AtomicU64::new(0),
            ack_problems: Mutex::new(Vec::new()),
            acks_unverified: Mutex::new(Vec::new()),
            client_steps: AtomicU64::new(0),
            client_problems: Mutex::new(Vec::new()),
            client_map: Mutex::new(ClientMapCounts::default()),
        }
    }

    fn now(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }

    /// A client of the meta group that tries replica `first` first.
    fn client(&self, first: usize, timeout: Duration) -> MetaClient {
        let mut addrs = self.addrs.clone();
        addrs.rotate_left(first % self.addrs.len());
        let mut c = MetaClient::new(addrs);
        c.client.timeout = timeout;
        c.client.rpc_timeout = Duration::from_millis(500);
        c
    }

    /// One linearizable read of the map, recorded for the checks. An
    /// answer of "no map" is recorded as epoch 0: the first map was
    /// installed before any read, so that is an epoch going back.
    fn read_map(&self, client: &mut MetaClient) -> Result<ShardMap, String> {
        let invoke = self.now();
        let r = client.get();
        let respond = self.now();
        match r {
            Ok(m) => {
                self.note_read(invoke, respond, m.as_ref());
                m.ok_or_else(|| "the meta group holds no map".to_string())
            }
            Err(e) => {
                self.read_failures.fetch_add(1, Ordering::Relaxed);
                Err(e.to_string())
            }
        }
    }

    /// One answered read of the map, sent at `invoke` and answered at
    /// `respond`: the map, or `None` for "no map", which counts as epoch 0.
    fn note_read(&self, invoke: u64, respond: u64, map: Option<&ShardMap>) {
        self.reads.lock().unwrap().push(MapRead {
            invoke,
            respond,
            epoch: map.map_or(0, |m| m.epoch),
        });
        if let Some(m) = map {
            self.took(m);
        }
    }

    /// One map a read returned: held against the other maps of its epoch,
    /// its layout checked the first time the epoch is seen, and kept as
    /// the newest if it is.
    fn took(&self, m: &ShardMap) {
        let (new, problems) = self.log.lock().unwrap().record(m);
        self.epoch_problems.lock().unwrap().extend(problems);
        if new {
            self.layout_problems
                .lock()
                .unwrap()
                .extend(layout_problems(m));
        }
        let mut latest = self.latest.lock().unwrap();
        if latest.as_ref().is_none_or(|l| l.epoch < m.epoch) {
            *latest = Some(m.clone());
        }
    }

    /// [`MetaRun::read_map`], tried again for up to `within` (a fault on
    /// the meta group can hold a read up for an election).
    fn read_map_within(&self, client: &mut MetaClient, within: Duration) -> Option<ShardMap> {
        let deadline = Instant::now() + within;
        loop {
            match self.read_map(client) {
                Ok(m) => return Some(m),
                Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(100)),
                Err(_) => return None,
            }
        }
    }

    /// The shard that the newest map a read has returned gives `key`
    /// (shard 0 before the first), and that map's shard ids.
    fn shard_of(&self, key: &[u8]) -> (u64, Vec<u64>) {
        match &*self.latest.lock().unwrap() {
            Some(m) => (
                m.locate(key).map_or(0, |d| d.id),
                m.shards.iter().map(|s| s.id).collect(),
            ),
            None => (0, vec![0]),
        }
    }

    /// Every data node's servers for the shards of the newest map a read
    /// has returned (shard 0 alone before the first).
    fn shard_servers(&self, bases: &[String]) -> Vec<Vec<String>> {
        let ids: Vec<u64> = match &*self.latest.lock().unwrap() {
            Some(m) => m.shards.iter().map(|s| s.id).collect(),
            None => vec![0],
        };
        bases
            .iter()
            .map(|b| ids.iter().filter_map(|s| shard_addr(b, *s)).collect())
            .collect()
    }

    /// Start one admin process.
    fn spawn_admin(&self, cmd: &AdminCmd) -> AdminChild {
        let n = {
            let mut c = self.counts.lock().unwrap();
            c.started += 1;
            c.started
        };
        let meta = self.addrs.join(",");
        let (name, args): (&str, Vec<String>) = match cmd {
            AdminCmd::Split(at) => (
                "split",
                vec!["split".into(), "--meta".into(), meta, at.clone()],
            ),
            AdminCmd::Merge(left) => (
                "merge",
                vec!["merge".into(), "--meta".into(), meta, left.to_string()],
            ),
            AdminCmd::Resume => ("resume", vec!["resume".into(), "--meta".into(), meta]),
        };
        let out = self.admin_dir.join(format!("{n:04}-{name}.out"));
        let err = self.admin_dir.join(format!("{n:04}-{name}.err"));
        let child = Command::new(&self.rkv)
            .args(args)
            .stdin(Stdio::null())
            .stdout(fs::File::create(&out).expect("admin stdout"))
            .stderr(fs::File::create(&err).expect("admin stderr"))
            .spawn()
            .expect("spawn rkv admin");
        AdminChild {
            n,
            cmd: cmd.clone(),
            started: Instant::now(),
            child,
            out,
            err,
        }
    }

    /// Count one admin's exit. Returns its line for the schedule, the step
    /// it reported done (exit 0), and the merge it was refused as not in
    /// progress (the known issue), to look up in the map.
    fn settle(&self, x: &AdminExit) -> (String, Option<MapOp>, Option<MapOp>) {
        let mut c = self.counts.lock().unwrap();
        let label = format!("admin {:04} {} ({} ms)", x.n, x.cmd, x.ms);
        c.slowest_admin_ms = c.slowest_admin_ms.max(x.ms);
        if let Some(why) = x.killed {
            match why {
                "nemesis" => c.admin_kills += 1,
                "deadline" => c.deadline_kills += 1,
                _ => c.stop_kills += 1,
            }
            return (format!("{label}: killed ({why})"), None, None);
        }
        if x.code == Some(0) {
            let op = acked_op(&x.cmd, &x.stdout);
            match (&x.cmd, &op) {
                (AdminCmd::Split(_), _) => c.splits += 1,
                (AdminCmd::Merge(_), _) => c.merges += 1,
                (AdminCmd::Resume, Some(_)) => c.resumes += 1,
                (AdminCmd::Resume, None) => c.resumes_nothing_pending += 1,
            }
            if op.is_none() && x.cmd != AdminCmd::Resume {
                // Exit 0 without the line that names the step: not an
                // acknowledgement this harness can hold against the map.
                self.ack_problems.lock().unwrap().push(format!(
                    "{label} exited 0 but printed {:?}",
                    x.stdout.trim()
                ));
            }
            return (format!("{label}: {}", x.stdout.trim()), op, None);
        }
        if x.code.is_none() {
            let line = format!(
                "{label} died of signal {}, which this harness did not send; its stderr: {:?}",
                x.signal.map_or("?".to_string(), |s| s.to_string()),
                x.stderr.trim().chars().take(300).collect::<String>()
            );
            c.died_of_signal.push(line.clone());
            return (line, None, None);
        }
        let kind = admin_failure_kind(&x.stderr);
        *c.failures.entry(kind.to_string()).or_default() += 1;
        let line: String = x.stderr.trim().chars().take(300).collect();
        if kind == "other" && c.failure_samples.len() < 10 {
            c.failure_samples.push(format!("{label}: {line}"));
        }
        let refused_merge = x
            .stderr
            .contains(MERGE_ALREADY_DONE)
            .then(|| parse_map_op(&x.stderr))
            .flatten();
        (
            format!("{label}: exit {:?}: {line}", x.code),
            None,
            refused_merge,
        )
    }

    /// Count the admins' exits, then hold what they reported against the
    /// map, read again (for up to `within`). Every admin of the turn has
    /// exited, so nothing changes the map between its report and the read:
    /// a step reported done must be recorded and not pending. A merge
    /// refused as "no merge in progress" is tolerated when the map shows
    /// it recorded with nothing pending, and counted either way.
    fn after(
        &self,
        exits: &[AdminExit],
        client: &mut MetaClient,
        schedule: &Mutex<Vec<NemesisEvent>>,
        within: Duration,
    ) {
        let (mut acked, mut refused_merges) = (Vec::new(), Vec::new());
        for x in exits {
            let (line, done, refused) = self.settle(x);
            note_event(schedule, self.start, line);
            acked.extend(done.map(|op| (x.n, op)));
            refused_merges.extend(refused);
        }
        if acked.is_empty() && refused_merges.is_empty() {
            return;
        }
        let Some(map) = self.read_map_within(client, within) else {
            let mut open = self.acks_unverified.lock().unwrap();
            for (n, op) in acked {
                open.push(format!(
                    "admin {n:04} reported {op:?} done; the map could not be read to check"
                ));
            }
            self.counts.lock().unwrap().merge_double_run_unread += refused_merges.len() as u64;
            return;
        };
        for (n, op) in acked {
            self.acks_checked.fetch_add(1, Ordering::Relaxed);
            if !op_recorded(&map, &op) {
                self.ack_problems.lock().unwrap().push(format!(
                    "admin {n:04} reported {op:?} done, but the map at epoch {} does not record \
                     it: {}",
                    map.epoch,
                    serde_json::to_string(&map).unwrap_or_default()
                ));
            }
        }
        let mut c = self.counts.lock().unwrap();
        for op in refused_merges {
            if op_recorded(&map, &op) && map.pending.is_none() {
                c.merge_double_run_tolerated += 1;
            } else {
                c.merge_double_run_still_pending += 1;
            }
        }
    }

    /// Carry out one turn of the admin nemesis.
    fn run_plan(
        &self,
        plan: AdminPlan,
        client: &mut MetaClient,
        stop: &AtomicBool,
        schedule: &Mutex<Vec<NemesisEvent>>,
    ) {
        let note = |s: String| note_event(schedule, self.start, s);
        let mut kill = None;
        let children = match &plan {
            AdminPlan::One(cmd) => {
                note(format!("admin: {cmd}"));
                vec![self.spawn_admin(cmd)]
            }
            AdminPlan::Killed(cmd, after) => {
                note(format!("admin: {cmd}, to be killed after {after:?}"));
                kill = Some((0, Instant::now() + *after));
                vec![self.spawn_admin(cmd)]
            }
            AdminPlan::Pair(a, b) => {
                note(format!("admin race: {a} and {b} at once"));
                {
                    let mut c = self.counts.lock().unwrap();
                    match (a, b) {
                        (AdminCmd::Resume, _) => c.races_two_resumes += 1,
                        _ if a == b => c.races_same_key += 1,
                        _ => c.races_different_keys += 1,
                    }
                }
                vec![self.spawn_admin(a), self.spawn_admin(b)]
            }
            AdminPlan::WithResume(cmd, after) => {
                note(format!("admin race: {cmd}, and a resume {after:?} later"));
                self.counts.lock().unwrap().races_with_resume += 1;
                let first = self.spawn_admin(cmd);
                thread::sleep(*after);
                vec![first, self.spawn_admin(&AdminCmd::Resume)]
            }
        };
        let exits = wait_admins(children, kill, Instant::now() + ADMIN_DEADLINE, Some(stop));
        if kill.is_some() && exits[0].killed != Some("nemesis") {
            self.counts.lock().unwrap().admin_kills_too_late += 1;
        }
        self.after(&exits, client, schedule, Duration::from_secs(10));
    }

    /// After the final heal: `rkv resume --meta` until nothing is pending
    /// (a bounded number of times), then the checks that need the live
    /// cluster. Nothing may be pending in the final map; every shard's
    /// leader must serve the range and replicas the map gives it (polled
    /// with a bound: a status is not a linearizable read, and a leader
    /// elected just after a split may report the old range until it has
    /// applied it); and every register, read through a client that starts
    /// from the final map, must hold a value that loses no acknowledged
    /// write. Those reads also join the history the linearizability check
    /// takes.
    fn final_checks(
        &self,
        keys: u64,
        history: &Mutex<Vec<(u64, Event)>>,
        schedule: &Mutex<Vec<NemesisEvent>>,
    ) -> MetaFinal {
        let mut client = self.client(0, Duration::from_secs(10));
        let mut last = String::from("no resume ran");
        // Until one finds nothing pending. A resume waits 20 s for a
        // leader before it fails, so one failure can be leaders settling
        // after the heal; two in a row, or two minutes of trying, and the
        // step is left for the check below.
        let (began, mut failures) = (Instant::now(), 0);
        while failures < 2 && began.elapsed() < Duration::from_secs(120) {
            let child = self.spawn_admin(&AdminCmd::Resume);
            let deadline = Instant::now() + Duration::from_secs(90);
            let exits = wait_admins(vec![child], None, deadline, None);
            self.after(&exits, &mut client, schedule, Duration::from_secs(30));
            let x = &exits[0];
            if x.code == Some(0) && x.stdout.contains("nothing pending") {
                break;
            }
            if x.code == Some(0) {
                failures = 0;
                continue;
            }
            failures += 1;
            last = match x.killed {
                Some(_) => "the last resume did not finish in 90 s".to_string(),
                None => format!(
                    "the last resume: exit {:?}: {}",
                    x.code,
                    x.stderr.trim().chars().take(300).collect::<String>()
                ),
            };
            thread::sleep(Duration::from_millis(500));
        }
        let Some(map) = self.read_map_within(&mut client, Duration::from_secs(30)) else {
            let open = || vec!["the final map could not be read".to_string()];
            return MetaFinal {
                map: None,
                checks: vec![
                    MapCheck::new("nothing_pending_after_final_resume", 0, vec![], open()),
                    MapCheck::new("final_map_matches_served_ranges", 0, vec![], open()),
                    MapCheck::new(
                        "acknowledged_writes_readable_through_final_map",
                        0,
                        vec![],
                        open(),
                    ),
                ],
            };
        };
        let pending: Vec<String> = map
            .pending
            .iter()
            .map(|p| format!("{p:?} is still pending at epoch {}; {last}", map.epoch))
            .collect();
        let mut checks = vec![MapCheck::new(
            "nothing_pending_after_final_resume",
            1,
            pending,
            vec![],
        )];

        let mut admin = Admin::new(map.clone());
        admin.timeout = Duration::from_secs(2);
        let (mut wrong, mut open) = (Vec::new(), Vec::new());
        // One bound for all the shards: on a sound cluster each answers at
        // once, and a broken one should not hold the report up for long.
        let deadline = Instant::now() + Duration::from_secs(30);
        for d in &map.shards {
            loop {
                let served = admin.leader(d.id).map(|(_, s)| served_mismatch(d, &s));
                match served {
                    Ok(None) => break,
                    Ok(Some(p)) if Instant::now() > deadline => {
                        wrong.push(p);
                        break;
                    }
                    Err(e) if Instant::now() > deadline => {
                        open.push(format!("shard {}: {e}", d.id));
                        break;
                    }
                    _ => thread::sleep(Duration::from_millis(50)),
                }
            }
        }
        checks.push(MapCheck::new(
            "final_map_matches_served_ranges",
            map.shards.len() as u64,
            wrong,
            open,
        ));

        let mut reader = ShardedClient::new(map.clone());
        // A cluster that does not serve the final map will not serve
        // these reads either: do not wait long for each.
        let served = checks.last().is_some_and(|c| c.result == "pass");
        reader.timeout = Duration::from_secs(if served { 10 } else { 3 });
        let mut lost = Vec::new();
        for key in 0..keys {
            let invoke = self.now();
            match reader.get(format!("reg{key}").as_bytes()) {
                Ok(v) => {
                    let value = v
                        .map(|b| String::from_utf8_lossy(&b).parse::<u64>().unwrap_or(0))
                        .unwrap_or(0);
                    let mut h = history.lock().unwrap();
                    let of_key: Vec<Event> = h
                        .iter()
                        .filter(|(k, _)| *k == key)
                        .map(|(_, e)| e.clone())
                        .collect();
                    lost.extend(
                        final_read_problem(&of_key, value).map(|p| format!("reg{key}: {p}")),
                    );
                    h.push((
                        key,
                        Event {
                            op: Op::Read,
                            invoke,
                            respond: Some(self.now()),
                            result: Some(value),
                        },
                    ));
                }
                Err(e) => lost.push(format!(
                    "reg{key} could not be read through the final map: {e}"
                )),
            }
        }
        checks.push(MapCheck::new(
            "acknowledged_writes_readable_through_final_map",
            keys,
            lost,
            vec![],
        ));
        MetaFinal {
            map: Some(map),
            checks,
        }
    }

    /// The report's `meta` object: the counts, and every map check. The
    /// checks over the whole run's reads are made here, once the readers
    /// have stopped: no epoch goes back in real-time order; one epoch
    /// names one map and the id allocator never goes back; every map's
    /// shards neither overlap nor leave a gap; and every change an admin
    /// reported done was in the map read after it.
    fn report(&self, last: MetaFinal, admins_ran: bool) -> MetaReport {
        let reads = self.reads.lock().unwrap();
        let epochs = self.log.lock().unwrap().len() as u64;
        let mut checks = vec![
            MapCheck::new(
                "epoch_never_goes_back",
                reads.len() as u64,
                epoch_regressions(&reads),
                vec![],
            ),
            MapCheck::new(
                "one_map_per_epoch",
                epochs,
                self.epoch_problems.lock().unwrap().clone(),
                vec![],
            ),
            MapCheck::new(
                "shards_cover_key_space_without_overlap",
                epochs,
                self.layout_problems.lock().unwrap().clone(),
                vec![],
            ),
        ];
        let acks = self.acks_checked.load(Ordering::Relaxed);
        let counts = self.counts.lock().unwrap();
        // With no admin nemesis there is no change to report: not checked.
        if admins_ran {
            checks.push(MapCheck::new(
                "acknowledged_changes_recorded",
                acks,
                self.ack_problems.lock().unwrap().clone(),
                self.acks_unverified.lock().unwrap().clone(),
            ));
        }
        // The clients' own maps. A client whose epoch is above the final
        // map's has a map the meta group never gave.
        let client_map = self.client_map.lock().unwrap();
        let mut client_problems = self.client_problems.lock().unwrap().clone();
        if let Some(m) = last
            .map
            .as_ref()
            .filter(|m| client_map.highest_epoch > m.epoch)
        {
            client_problems.push(format!(
                "a client's map reached epoch {}, above the final map's {}",
                client_map.highest_epoch, m.epoch
            ));
        }
        // Clients that never replaced their map although the map changed
        // (a split, a merge, or a resume that finished one) did not
        // exercise the refresh: not a pass.
        let stale = counts.splits + counts.merges + counts.resumes > 0
            && client_map.clients > 0
            && client_map.refreshed == 0;
        checks.push(MapCheck::new(
            "client_epoch_never_goes_back",
            self.client_steps.load(Ordering::Relaxed),
            client_problems,
            if stale {
                vec!["the map changed and no client replaced its map with a newer one".to_string()]
            } else {
                vec![]
            },
        ));
        let final_state_compared = last.sound();
        checks.extend(last.checks);
        let line = |c: &MapCheck| format!("map check {}: {}", c.name, c.problems.join("; "));
        let failed: Vec<String> = checks
            .iter()
            .filter(|c| c.result == "fail")
            .map(line)
            .collect();
        let mut undecided: Vec<String> = checks
            .iter()
            .filter(|c| c.result == "undecided")
            .map(|c| format!("undecided {}", line(c)))
            .collect();
        if admins_ran && counts.splits + counts.merges + counts.resumes == 0 {
            undecided.push("no admin change went through: the map never changed".into());
        }
        let by_name: serde_json::Map<String, serde_json::Value> = checks
            .iter()
            .map(|c| (c.name.to_string(), serde_json::json!(c)))
            .collect();
        let json = serde_json::json!({
            "replicas": self.addrs.len(),
            "admin": *counts,
            // Not visible from outside: the `rkv` admin commands do not
            // print how many of their CASes lost (`MetaAdmin::conflicts`).
            "cas_conflicts": serde_json::Value::Null,
            "client_map": *client_map,
            "map_reads": reads.len(),
            "map_read_failures": self.read_failures.load(Ordering::Relaxed),
            "epochs_seen": epochs,
            // Whether the registers were also compared replica by replica
            // (`final_state_mismatch`): only when the final map checked.
            "final_state_compared": final_state_compared,
            "final_epoch": last.map.as_ref().map(|m| m.epoch),
            "final_next_shard_id": last.map.as_ref().map(ShardMap::next_shard_id),
            "final_shards": last.map.as_ref().map(|m| {
                m.shards
                    .iter()
                    .map(|s| {
                        serde_json::json!({
                            "id": s.id,
                            "start": String::from_utf8_lossy(&s.start),
                            "end": String::from_utf8_lossy(&s.end),
                            "replicas": s.replicas,
                        })
                    })
                    .collect::<Vec<_>>()
            }),
            "map_checks": by_name,
        });
        MetaReport {
            json,
            failed,
            undecided,
            invalid: counts.died_of_signal.clone(),
        }
    }
}

/// Append to the nemesis schedule (meta mode's threads; the fault
/// nemesis has its own closure).
fn note_event(schedule: &Mutex<Vec<NemesisEvent>>, start: Instant, s: String) {
    eprintln!("[{:>7.2}s] nemesis: {s}", start.elapsed().as_secs_f64());
    schedule.lock().unwrap().push(NemesisEvent {
        at_ms: start.elapsed().as_millis() as u64,
        action: s,
    });
}

/// A reader of the meta group's map that starts at replica `first` and
/// reads until `stop`: the reads the epoch checks are made over.
fn spawn_map_reader(
    run: Arc<MetaRun>,
    first: usize,
    stop: Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut client = run.client(first, Duration::from_millis(1500));
        while !stop.load(Ordering::Relaxed) {
            let _ = run.read_map(&mut client);
            thread::sleep(Duration::from_millis(15));
        }
    })
}

/// The admin nemesis of meta mode: until `stop`, read the map, plan a
/// turn on it ([`plan_admin`]) and carry it out with `rkv` processes.
fn admin_nemesis(
    run: &MetaRun,
    actions: &[String],
    seed: u64,
    keys: u64,
    stop: &AtomicBool,
    schedule: &Mutex<Vec<NemesisEvent>>,
) {
    // Its own stream, so the fault nemesis's schedule for a seed does not
    // depend on which admin nemeses are on.
    let mut rng = StdRng::seed_from_u64(seed ^ 0x6d65_7461);
    let mut client = run.client(0, Duration::from_secs(3));
    loop {
        thread::sleep(Duration::from_millis(rng.gen_range(200..1200)));
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let map = match run.read_map(&mut client) {
            Ok(m) => m,
            Err(e) => {
                run.counts.lock().unwrap().map_unreadable += 1;
                note_event(schedule, run.start, format!("admin: map not readable: {e}"));
                continue;
            }
        };
        if let Some(plan) = plan_admin(&map, actions, keys, &mut rng) {
            run.run_plan(plan, &mut client, stop, schedule);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_nodes() -> BTreeMap<u64, String> {
        (1..=3u64)
            .map(|i| (i, format!("127.0.0.1:{}", 12_000 + (i - 1) * 1000)))
            .collect()
    }

    #[test]
    fn a_map_op_is_read_back_from_its_debug_text() {
        let split = MapOp::Split {
            shard: 12,
            at: b"reg2".to_vec(),
            new_shard: 37,
        };
        let merge = MapOp::Merge { left: 4, right: 15 };
        // As `rkv resume` prints a finished step.
        assert_eq!(
            parse_map_op(&format!("finished {split:?}\n")),
            Some(split.clone())
        );
        assert_eq!(
            parse_map_op(&format!("finished {merge:?}\n")),
            Some(merge.clone())
        );
        // As an admin reports the step it left pending: the first op in
        // the text is the one it ran.
        let err = format!(
            "merge: rejected: {merge:?} failed on the cluster: rejected: merge end: \
             Error(\"no merge in progress\"); it stays pending in the shard map"
        );
        assert_eq!(parse_map_op(&err), Some(merge.clone()));
        assert_eq!(
            parse_map_op(&format!("{merge:?} then {split:?}")),
            Some(merge)
        );
        let empty_key = MapOp::Split {
            shard: 0,
            at: vec![],
            new_shard: 1,
        };
        assert_eq!(parse_map_op(&format!("{empty_key:?}")), Some(empty_key));
        assert_eq!(parse_map_op("nothing pending"), None);
        assert_eq!(parse_map_op("Merge { left: 4"), None);
        assert_eq!(
            parse_map_op("Split { shard: 1, at: [300], new_shard: 2 }"),
            None
        );
    }

    #[test]
    fn an_acknowledged_step_is_read_from_what_the_admin_printed() {
        // The CLI's own lines (`src/bin/rkv.rs`).
        assert_eq!(
            acked_op(
                &AdminCmd::Split("reg2".into()),
                "shard 37 now serves [reg2, ...); map epoch 9\n"
            ),
            Some(MapOp::Split {
                shard: 0,
                at: b"reg2".to_vec(),
                new_shard: 37
            })
        );
        assert_eq!(
            acked_op(&AdminCmd::Merge(4), "shard 15 merged into shard 4\n"),
            Some(MapOp::Merge { left: 4, right: 15 })
        );
        assert_eq!(
            acked_op(&AdminCmd::Resume, "finished Merge { left: 4, right: 15 }\n"),
            Some(MapOp::Merge { left: 4, right: 15 })
        );
        assert_eq!(acked_op(&AdminCmd::Resume, "nothing pending\n"), None);
        assert_eq!(acked_op(&AdminCmd::Split("reg2".into()), ""), None);
        assert_eq!(acked_op(&AdminCmd::Merge(4), "merged\n"), None);
    }

    #[test]
    fn an_admin_ended_by_a_foreign_signal_makes_the_run_invalid() {
        let dir = std::env::temp_dir().join(format!("jepsen-settle-{}", std::process::id()));
        let run = MetaRun::new(PathBuf::from("rkv"), vec![], dir.clone(), Instant::now());
        let exit = |code, signal, killed, stderr: &str| AdminExit {
            n: 1,
            cmd: AdminCmd::Merge(0),
            code,
            signal,
            killed,
            ms: 5,
            stdout: String::new(),
            stderr: stderr.to_string(),
        };
        // The harness's own kill, and an ordinary refusal: counted, valid.
        run.settle(&exit(None, Some(9), Some("nemesis"), ""));
        run.settle(&exit(Some(1), None, None, "merge: rejected: no shard 3"));
        let report = |run: &MetaRun| {
            run.report(
                MetaFinal {
                    map: None,
                    checks: vec![],
                },
                true,
            )
        };
        assert!(report(&run).invalid.is_empty());
        {
            let c = run.counts.lock().unwrap();
            assert_eq!((c.admin_kills, c.failures.len()), (1, 1));
        }
        // A signal nobody here sent.
        let (line, done, refused) = run.settle(&exit(None, Some(15), None, ""));
        assert!(line.contains("died of signal 15"), "{line}");
        assert!(done.is_none() && refused.is_none());
        let r = report(&run);
        assert_eq!(r.invalid.len(), 1);
        assert_eq!(r.json["admin"]["died_of_signal"][0], line);
        // It is no kind of failure the cluster gave.
        assert_eq!(run.counts.lock().unwrap().failures.len(), 1);
        let _ = fs::remove_dir_all(dir);
    }

    /// The report of a run with nothing wrong in it, then with one thing
    /// wrong at a time: each lands in its own check, and in the list that
    /// decides the exit code.
    #[test]
    fn each_wrong_thing_fails_its_own_check_in_the_report() {
        let dir = std::env::temp_dir().join(format!("jepsen-report-{}", std::process::id()));
        let nodes: BTreeMap<u64, String> = [(1, "a:1".to_string())].into();
        let one = ShardMap::single(nodes);
        let mut two = one.clone();
        two.epoch = one.epoch + 1;
        let pass = |name| MapCheck::new(name, 1, vec![], vec![]);
        let run = |spoil: &dyn Fn(&MetaRun)| -> MetaReport {
            let run = MetaRun::new(PathBuf::from("rkv"), vec![], dir.clone(), Instant::now());
            for (i, m) in [&one, &two].into_iter().enumerate() {
                run.took(m);
                run.reads.lock().unwrap().push(MapRead {
                    invoke: 10 * i as u64,
                    respond: 10 * i as u64 + 5,
                    epoch: m.epoch,
                });
            }
            run.client_steps.store(4, Ordering::Relaxed);
            *run.client_map.lock().unwrap() = ClientMapCounts {
                clients: 1,
                fetches: 3,
                adopted: 2,
                refreshed: 1,
                unanswered: 0,
                highest_epoch: two.epoch,
            };
            run.counts.lock().unwrap().splits = 1;
            run.acks_checked.store(1, Ordering::Relaxed);
            spoil(&run);
            run.report(
                MetaFinal {
                    map: Some(two.clone()),
                    checks: vec![pass("nothing_pending_after_final_resume")],
                },
                true,
            )
        };
        let failed_checks = |r: &MetaReport| -> Vec<String> {
            let checks = r.json["map_checks"].as_object().unwrap();
            assert_eq!(checks.len(), 6);
            checks
                .iter()
                .filter(|(_, c)| c["result"] == "fail")
                .map(|(name, _)| name.clone())
                .collect()
        };
        type Spoil<'a> = &'a dyn Fn(&MetaRun);
        let clean = run(&|_| {});
        assert!(clean.failed.is_empty() && clean.undecided.is_empty() && clean.invalid.is_empty());
        assert!(failed_checks(&clean).is_empty());
        assert_eq!(clean.json["client_map"]["adopted"], 2);
        assert_eq!(clean.json["client_map"]["refreshed"], 1);

        let spoiled: [(&str, Spoil); 6] = [
            ("epoch_never_goes_back", &|r| {
                r.reads.lock().unwrap().push(MapRead {
                    invoke: 100,
                    respond: 105,
                    epoch: one.epoch,
                })
            }),
            ("one_map_per_epoch", &|r| {
                let mut other = two.clone();
                other.pending = Some(MapOp::Merge { left: 0, right: 1 });
                r.took(&other);
            }),
            ("shards_cover_key_space_without_overlap", &|r| {
                let mut gap = two.clone();
                gap.epoch += 1;
                gap.shards[0].end = b"m".to_vec();
                r.took(&gap);
            }),
            ("acknowledged_changes_recorded", &|r| {
                r.ack_problems.lock().unwrap().push("x".into())
            }),
            ("client_epoch_never_goes_back", &|r| {
                r.client_problems.lock().unwrap().push("x".into())
            }),
            ("client_epoch_never_goes_back", &|r| {
                r.client_map.lock().unwrap().highest_epoch = two.epoch + 1
            }),
        ];
        for (name, spoil) in spoiled {
            let r = run(spoil);
            assert_eq!(failed_checks(&r), vec![name.to_string()]);
            assert_eq!(r.failed.len(), 1, "{name}");
            assert!(r.failed[0].starts_with(&format!("map check {name}: ")));
            assert!(r.undecided.is_empty(), "{name}");
        }
        // A failed final check fails the report too.
        let r = run(&|_| {});
        assert!(r.failed.is_empty());
        let late = MetaRun::new(PathBuf::from("rkv"), vec![], dir.clone(), Instant::now());
        late.took(&one);
        let r = late.report(
            MetaFinal {
                map: Some(one.clone()),
                checks: vec![MapCheck::new(
                    "nothing_pending_after_final_resume",
                    1,
                    vec!["still pending".into()],
                    vec![],
                )],
            },
            false,
        );
        assert_eq!(r.failed.len(), 1);
        assert_eq!(r.json["final_state_compared"], false);
        // Undecided, each for its own reason: the clients never took a
        // newer map although a split went through; no admin change went
        // through at all; an acknowledged change could not be looked up.
        // (`adopted` stays 2: the first fetch of a client is no refresh.)
        let r = run(&|r| r.client_map.lock().unwrap().refreshed = 0);
        assert!(r.failed.is_empty());
        assert_eq!(r.undecided.len(), 1);
        assert!(r.undecided[0].contains("client_epoch_never_goes_back"));
        // A map changed by a merge alone, or by a resume alone, asks the
        // same of the clients; a resume alone is an admin change too.
        for only in ["merges", "resumes"] {
            let alone = |r: &MetaRun, refreshed: u64| {
                let mut c = r.counts.lock().unwrap();
                c.splits = 0;
                match only {
                    "merges" => c.merges = 1,
                    _ => c.resumes = 1,
                }
                r.client_map.lock().unwrap().refreshed = refreshed;
            };
            let r = run(&|r| alone(r, 1));
            assert!(
                r.failed.is_empty() && r.undecided.is_empty(),
                "{only}: {:?}",
                r.undecided
            );
            let r = run(&|r| alone(r, 0));
            assert_eq!(r.undecided.len(), 1, "{only}: {:?}", r.undecided);
            assert!(r.undecided[0].contains("client_epoch_never_goes_back"));
        }
        // With no client, or a map that never changed, nothing is asked.
        let r = run(&|r| {
            let mut m = r.client_map.lock().unwrap();
            m.clients = 0;
            m.refreshed = 0;
        });
        assert!(r.undecided.is_empty(), "{:?}", r.undecided);
        let r = run(&|r| r.counts.lock().unwrap().splits = 0);
        assert!(r.undecided.iter().any(|u| u.contains("no admin change")));
        // ... and a map that never changed asks nothing of clients that
        // never refreshed.
        let r = run(&|r| {
            r.counts.lock().unwrap().splits = 0;
            r.client_map.lock().unwrap().refreshed = 0;
        });
        assert!(
            !r.undecided
                .iter()
                .any(|u| u.contains("client_epoch_never_goes_back")),
            "{:?}",
            r.undecided
        );
        let r = run(&|r| r.acks_unverified.lock().unwrap().push("x".into()));
        assert_eq!(r.undecided.len(), 1);
        assert!(r.undecided[0].contains("acknowledged_changes_recorded"));
        let _ = fs::remove_dir_all(dir);
    }

    /// A run without admin nemeses (`--meta --nemesis kill`): the report
    /// asks nothing about admins. No `acknowledged_changes_recorded`, and
    /// a map that never changed is not "no admin change went through".
    #[test]
    fn without_admin_nemeses_the_report_asks_nothing_of_admins() {
        let dir = std::env::temp_dir().join(format!("jepsen-noadmin-{}", std::process::id()));
        let nodes: BTreeMap<u64, String> = [(1, "a:1".to_string())].into();
        let one = ShardMap::single(nodes);
        let report = |admins_ran: bool| {
            let run = MetaRun::new(PathBuf::from("rkv"), vec![], dir.clone(), Instant::now());
            run.note_read(0, 5, Some(&one));
            run.client_steps.store(4, Ordering::Relaxed);
            run.report(
                MetaFinal {
                    map: Some(one.clone()),
                    checks: vec![MapCheck::new(
                        "nothing_pending_after_final_resume",
                        1,
                        vec![],
                        vec![],
                    )],
                },
                admins_ran,
            )
        };
        let r = report(false);
        let checks = r.json["map_checks"].as_object().unwrap();
        assert!(!checks.contains_key("acknowledged_changes_recorded"));
        assert_eq!(checks.len(), 5);
        assert!(
            r.failed.is_empty() && r.undecided.is_empty(),
            "{:?}",
            r.undecided
        );
        // The same run with admin nemeses on: both are asked, and neither
        // has an answer.
        let r = report(true);
        let checks = r.json["map_checks"].as_object().unwrap();
        assert_eq!(
            checks["acknowledged_changes_recorded"]["result"],
            "undecided"
        );
        assert_eq!(r.undecided.len(), 2);
        assert!(r.undecided.iter().any(|u| u.contains("no admin change")));
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn a_read_that_finds_no_map_is_epoch_zero_and_the_newest_map_is_kept() {
        let dir = std::env::temp_dir().join(format!("jepsen-reads-{}", std::process::id()));
        let nodes: BTreeMap<u64, String> = [(1, "a:1".to_string())].into();
        let one = ShardMap::single(nodes);
        let mut two = one.clone();
        two.epoch = one.epoch + 1;
        let run = MetaRun::new(PathBuf::from("rkv"), vec![], dir.clone(), Instant::now());
        // Newest first, then an older one (a slower reader's answer): the
        // newest stays.
        run.note_read(0, 5, Some(&two));
        run.note_read(1, 4, Some(&one));
        assert_eq!(
            run.latest.lock().unwrap().as_ref().unwrap().epoch,
            two.epoch
        );
        // And a newer one replaces an older one.
        let mut three = two.clone();
        three.epoch += 1;
        run.note_read(6, 7, Some(&three));
        assert_eq!(
            run.latest.lock().unwrap().as_ref().unwrap().epoch,
            three.epoch
        );
        assert_eq!(
            epoch_regressions(&run.reads.lock().unwrap()),
            Vec::<String>::new()
        );
        // "No map", after a map was read: recorded as epoch 0, which is
        // an epoch going back.
        run.note_read(10, 12, None);
        {
            let reads = run.reads.lock().unwrap();
            assert_eq!(reads.len(), 4);
            assert_eq!(reads[3].epoch, 0);
            assert_eq!(epoch_regressions(&reads).len(), 1);
        }
        assert_eq!(
            run.latest.lock().unwrap().as_ref().unwrap().epoch,
            three.epoch
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn the_final_checks_are_sound_only_if_every_one_passed() {
        let check = |problems: Vec<String>, open: Vec<String>| {
            MapCheck::new("nothing_pending_after_final_resume", 1, problems, open)
        };
        let sound = |checks: Vec<MapCheck>| MetaFinal { map: None, checks }.sound();
        assert!(sound(vec![check(vec![], vec![]), check(vec![], vec![])]));
        assert!(!sound(vec![
            check(vec![], vec![]),
            check(vec!["x".into()], vec![])
        ]));
        assert!(!sound(vec![
            check(vec!["x".into()], vec![]),
            check(vec![], vec![])
        ]));
        assert!(!sound(vec![
            check(vec![], vec![]),
            check(vec![], vec!["x".into()])
        ]));
    }

    #[test]
    fn settle_counts_an_exit_and_hands_on_what_to_look_up() {
        let dir = std::env::temp_dir().join(format!("jepsen-settle2-{}", std::process::id()));
        let run = MetaRun::new(PathBuf::from("rkv"), vec![], dir.clone(), Instant::now());
        let exit = |cmd: AdminCmd, code: i32, stdout: &str, stderr: &str| AdminExit {
            n: 3,
            cmd,
            code: Some(code),
            signal: None,
            killed: None,
            ms: 5,
            stdout: stdout.to_string(),
            stderr: stderr.to_string(),
        };
        // Exit 0 with the step's line: the step to look up in the map.
        let split = AdminCmd::Split("reg1".into());
        let said = "shard 4 now serves [reg1, ...); map epoch 9\n";
        let (_, done, refused) = run.settle(&exit(split.clone(), 0, said, ""));
        assert!(
            matches!(done, Some(MapOp::Split { new_shard: 4, .. })),
            "{done:?}"
        );
        assert!(refused.is_none() && run.ack_problems.lock().unwrap().is_empty());
        // A resume that found nothing pending says no step, and that is fine.
        let (_, done, _) = run.settle(&exit(AdminCmd::Resume, 0, "nothing pending\n", ""));
        assert!(done.is_none() && run.ack_problems.lock().unwrap().is_empty());
        // Exit 0 without the step's line: nothing to hold against the map,
        // which is a problem of its own.
        let (_, done, _) = run.settle(&exit(split, 0, "done\n", ""));
        assert!(done.is_none());
        {
            let problems = run.ack_problems.lock().unwrap();
            assert_eq!(problems.len(), 1);
            assert!(problems[0].contains("exited 0 but printed"), "{problems:?}");
        }
        {
            let c = run.counts.lock().unwrap();
            assert_eq!((c.splits, c.resumes, c.resumes_nothing_pending), (2, 0, 1));
        }
        // A merge refused as "no merge in progress": the merge is handed
        // on, to be looked up in the map; any other refusal is not.
        let refused_text = "merge: rejected: Merge { left: 0, right: 1 } failed on the cluster: \
             rejected: merge end: Error(\"no merge in progress\"); it stays pending in the shard map";
        let (_, done, refused) = run.settle(&exit(AdminCmd::Merge(0), 1, "", refused_text));
        assert!(done.is_none());
        assert_eq!(refused, Some(MapOp::Merge { left: 0, right: 1 }));
        let other = "merge: rejected: Merge { left: 0, right: 1 } failed on the cluster: \
             unavailable: shard 1 has no leader; it stays pending in the shard map";
        let (_, done, refused) = run.settle(&exit(AdminCmd::Merge(0), 1, "", other));
        assert!(done.is_none() && refused.is_none());
        assert_eq!(run.counts.lock().unwrap().failures.len(), 2);
        let _ = fs::remove_dir_all(dir);
    }

    /// `wait_admins` on real processes: which kill it reports, and that an
    /// admin that exits on its own is not reported as killed.
    #[test]
    fn wait_admins_says_who_killed_an_admin() {
        let dir = std::env::temp_dir().join(format!("jepsen-wait-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let child = |n: u64, program: &str, arg: &str| AdminChild {
            n,
            cmd: AdminCmd::Resume,
            started: Instant::now(),
            child: Command::new(program).arg(arg).spawn().unwrap(),
            out: dir.join(format!("{n}.out")),
            err: dir.join(format!("{n}.err")),
        };
        let far = || Instant::now() + Duration::from_secs(20);
        // The nemesis's kill of the second admin; the first exits by itself.
        let began = Instant::now();
        let exits = wait_admins(
            vec![child(1, "sleep", "0.2"), child(2, "sleep", "30")],
            Some((1, Instant::now() + Duration::from_millis(50))),
            far(),
            None,
        );
        assert_eq!(exits.len(), 2);
        assert_eq!(
            (exits[0].n, exits[0].code, exits[0].killed),
            (1, Some(0), None)
        );
        assert_eq!(
            (exits[1].n, exits[1].code, exits[1].killed),
            (2, None, Some("nemesis"))
        );
        assert_eq!(exits[1].signal, Some(9));
        // The deadline, with no nemesis kill planned.
        let exits = wait_admins(
            vec![child(3, "sleep", "30")],
            None,
            Instant::now() + Duration::from_millis(50),
            None,
        );
        assert_eq!(exits[0].killed, Some("deadline"));
        // The end of the run.
        let stop = AtomicBool::new(true);
        let exits = wait_admins(vec![child(4, "sleep", "30")], None, far(), Some(&stop));
        assert_eq!(exits[0].killed, Some("stop"));
        // A nemesis kill that comes after the admin has exited kills nobody.
        let exits = wait_admins(
            vec![child(5, "sleep", "0.05")],
            Some((0, Instant::now() + Duration::from_millis(400))),
            far(),
            None,
        );
        assert_eq!((exits[0].code, exits[0].killed), (Some(0), None));
        assert!(began.elapsed() < Duration::from_secs(15));
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn a_clients_first_fetch_is_not_a_refresh() {
        let mut t = ClientMapCounts::default();
        // What `ShardedClient::connect` leaves: one fetch, adopted.
        let fresh = MapStats {
            fetches: 1,
            adopted: 1,
            failed: 0,
            retired_hints: 0,
        };
        t.add(&fresh, 3);
        t.add(&fresh, 2);
        assert_eq!((t.clients, t.fetches, t.adopted, t.refreshed), (2, 2, 2, 0));
        assert_eq!(t.highest_epoch, 3);
        // A client that fetched six more times: two brought a newer map,
        // one got no answer.
        let busy = MapStats {
            fetches: 7,
            adopted: 3,
            failed: 1,
            retired_hints: 0,
        };
        t.add(&busy, 9);
        assert_eq!((t.clients, t.fetches, t.adopted, t.refreshed), (3, 9, 5, 2));
        assert_eq!((t.unanswered, t.highest_epoch), (1, 9));
    }

    #[test]
    fn a_violation_outranks_an_invalid_run() {
        let signal = vec!["admin 0003 merge into shard 0 died of signal 15".to_string()];
        assert!(ends_invalid(&signal, false));
        // The same node problem beside a failed map check: exit 1, not 4.
        assert!(!ends_invalid(&signal, true));
        assert!(!ends_invalid(&[], false));
        assert!(!ends_invalid(&[], true));
    }

    #[test]
    fn admin_failures_are_sorted_by_kind() {
        let kind = admin_failure_kind;
        assert!(kind(
            "merge: rejected: Merge { left: 0, right: 1 } failed on the cluster: rejected: \
             merge end: Error(\"no merge in progress\"); it stays pending in the shard map"
        )
        .contains("known issue"));
        assert_eq!(
            kind("split: rejected: Split { .. } failed on the cluster: unavailable: x; it stays pending in the shard map: run `rkv resume --meta ...` to finish it"),
            "failed on the cluster, left pending"
        );
        assert_eq!(
            kind("split: rejected: reg1 already starts shard 3"),
            "refused: the step no longer applies"
        );
        assert_eq!(
            kind("merge: rejected: shard has no right neighbour"),
            "refused: the step no longer applies"
        );
        assert_eq!(
            kind("merge: rejected: no shard 7"),
            "refused: the step no longer applies"
        );
        assert_eq!(
            kind("split: unavailable: another change is pending in the shard map (Merge { left: 0, right: 1 }) and did not finish in 60s"),
            "gave up waiting for a pending change"
        );
        assert_eq!(
            kind("resume: rejected: finishing Merge { left: 0, right: 1 }: the map's pending change is now None"),
            "finish found another change pending"
        );
        assert_eq!(
            kind("read the shard map: unavailable: timed out"),
            "unavailable"
        );
        assert_eq!(kind("thread 'main' panicked"), "other");
    }

    #[test]
    fn the_admin_plan_follows_the_map() {
        let all: Vec<String> = META_ADMIN_NEMESES.iter().map(|s| s.to_string()).collect();
        let cmds = |p: &AdminPlan| -> Vec<AdminCmd> {
            match p {
                AdminPlan::One(c) | AdminPlan::Killed(c, _) | AdminPlan::WithResume(c, _) => {
                    vec![c.clone()]
                }
                AdminPlan::Pair(a, b) => vec![a.clone(), b.clone()],
            }
        };
        // One shard: only splits, at a key that is not the first.
        let one = ShardMap::single(test_nodes());
        let (mut killed, mut pairs, mut different, mut with_resume, mut plain) = (0, 0, 0, 0, 0);
        for seed in 0..200 {
            let mut rng = StdRng::seed_from_u64(seed);
            let plan = plan_admin(&one, &all, 3, &mut rng).unwrap();
            for c in cmds(&plan) {
                assert!(
                    c == AdminCmd::Split("reg1".into()) || c == AdminCmd::Split("reg2".into()),
                    "{plan:?}"
                );
            }
            match &plan {
                AdminPlan::One(_) => plain += 1,
                AdminPlan::Killed(_, after) => {
                    assert!(*after < Duration::from_millis(ADMIN_KILL_WITHIN_MS));
                    killed += 1;
                }
                AdminPlan::Pair(a, b) => {
                    pairs += 1;
                    different += usize::from(a != b);
                }
                AdminPlan::WithResume(..) => with_resume += 1,
            }
        }
        assert!(
            plain > 20 && killed > 20 && pairs > 20 && with_resume > 20,
            "{plain} {killed} {pairs} {with_resume}"
        );
        assert!(
            different > 5 && different < pairs - 5,
            "{different} of {pairs}"
        );
        // Each nemesis alone gives its own kind of turn.
        for (only, want) in [("admin-kill", 0), ("admin-race", 1), ("resume-race", 2)] {
            for seed in 0..30 {
                let mut rng = StdRng::seed_from_u64(seed);
                let plan = plan_admin(&one, &[only.to_string()], 3, &mut rng).unwrap();
                let got = match plan {
                    AdminPlan::Killed(..) => 0,
                    AdminPlan::Pair(..) => 1,
                    AdminPlan::WithResume(..) => 2,
                    AdminPlan::One(_) => 3,
                };
                assert_eq!(got, want, "{only}");
            }
        }
        // Only the plain nemesis: one admin at a time, never killed.
        for seed in 0..50 {
            let mut rng = StdRng::seed_from_u64(seed);
            let plan = plan_admin(&one, &["split".to_string()], 3, &mut rng).unwrap();
            assert!(
                matches!(plan, AdminPlan::One(AdminCmd::Split(_))),
                "{plan:?}"
            );
        }
        // Every key starts a shard: only merges, into a shard that has a
        // right neighbour.
        let mut full = one.clone();
        full.apply_split(0, b"reg1", 1);
        full.apply_split(1, b"reg2", 2);
        assert_eq!(split_keys(&full, 3), Vec::<String>::new());
        assert_eq!(merge_lefts(&full), vec![0, 1]);
        for seed in 0..50 {
            let mut rng = StdRng::seed_from_u64(seed);
            for c in cmds(&plan_admin(&full, &all, 3, &mut rng).unwrap()) {
                assert!(c == AdminCmd::Merge(0) || c == AdminCmd::Merge(1), "{c:?}");
            }
        }
        // A pending step is resumed before anything else, whatever is on.
        let mut pending = full.clone();
        pending.pending = Some(MapOp::Merge { left: 0, right: 1 });
        let (mut two, mut kills) = (0, 0);
        for seed in 0..100 {
            let mut rng = StdRng::seed_from_u64(seed);
            let plan = plan_admin(&pending, &all, 3, &mut rng).unwrap();
            assert!(
                cmds(&plan).iter().all(|c| *c == AdminCmd::Resume),
                "{plan:?}"
            );
            two += usize::from(matches!(plan, AdminPlan::Pair(..)));
            kills += usize::from(matches!(plan, AdminPlan::Killed(..)));
            let mut rng = StdRng::seed_from_u64(seed);
            let plain = plan_admin(&pending, &["split".to_string()], 3, &mut rng).unwrap();
            assert_eq!(plain, AdminPlan::One(AdminCmd::Resume));
        }
        assert!(two > 5 && kills > 3, "{two} {kills}");
        // Two resumes at once belong to resume-race, a killed one to
        // admin-kill.
        for seed in 0..100 {
            let mut rng = StdRng::seed_from_u64(seed);
            let on = ["split".to_string(), "admin-race".to_string()];
            assert_eq!(
                plan_admin(&pending, &on, 3, &mut rng).unwrap(),
                AdminPlan::One(AdminCmd::Resume)
            );
        }
        // No key to split at and nothing to merge: no turn.
        let mut rng = StdRng::seed_from_u64(1);
        assert_eq!(plan_admin(&one, &all, 1, &mut rng), None);
        // The shard ports are used up: no more splits.
        let mut used = one.clone();
        used.next_id = u64::from(META_SHARD_PORTS) - 2;
        assert_eq!(plan_admin(&used, &all, 3, &mut rng), None);
    }

    #[test]
    fn a_map_check_fails_on_a_problem_and_is_undecided_without_evidence() {
        let c = MapCheck::new("x", 3, vec![], vec![]);
        assert_eq!((c.result, c.problems.len()), ("pass", 0));
        let c = MapCheck::new("x", 3, vec!["bad".into()], vec!["open".into()]);
        assert_eq!(
            (c.result, c.problems.clone()),
            ("fail", vec!["bad".to_string()])
        );
        let c = MapCheck::new("x", 3, vec![], vec!["open".into()]);
        assert_eq!(c.result, "undecided");
        // Nothing looked at is not a pass.
        let c = MapCheck::new("x", 0, vec![], vec![]);
        assert_eq!(c.result, "undecided");
        // A long list is cut, and says so.
        let many: Vec<String> = (0..20).map(|i| format!("p{i}")).collect();
        let c = MapCheck::new("x", 1, many, vec![]);
        assert_eq!(c.problems.len(), 9);
        assert_eq!(c.problems[8], "and 12 more");
    }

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
