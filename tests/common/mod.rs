//! Helpers shared by the multi-node sharding tests.
#![allow(dead_code)]

use lsm::replicated::{Node, NodeConfig};
use lsm::Options;
use std::collections::{BTreeMap, BTreeSet};
use std::net::TcpListener;
use std::sync::atomic::Ordering;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Base addresses with `reserve` consecutive free ports at and above each.
///
/// The ports above a base are bound only when a split creates that shard,
/// so they must not be handed out to anything else meanwhile. Two things
/// would: another test in this process, and the OS choosing an ephemeral
/// source port for an outgoing peer connection (macOS uses 49152-65535,
/// Linux 32768-60999, and `bind(0)` returns ports from the same range). So
/// bases come from below every ephemeral range, and a process-wide set
/// keeps concurrent tests apart.
pub fn free_bases(n: usize, reserve: u16) -> BTreeMap<u64, String> {
    static TAKEN: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
    let mut taken = TAKEN.lock().unwrap();
    let mut out = BTreeMap::new();
    // Spread processes (other test binaries, other sessions) apart.
    let mut port: u16 = 20_000 + (std::process::id() % 1000) as u16 * 10;
    while out.len() < n {
        port += reserve;
        if port > 32_000 {
            port = 20_000;
        }
        let range = port..port + reserve;
        if range.clone().any(|p| taken.contains(&p)) {
            continue;
        }
        let held: Vec<TcpListener> = range
            .clone()
            .filter_map(|p| TcpListener::bind(("127.0.0.1", p)).ok())
            .collect();
        if held.len() != reserve as usize {
            continue;
        }
        drop(held);
        taken.extend(range);
        out.insert(out.len() as u64 + 1, format!("127.0.0.1:{port}"));
    }
    out
}

/// Where a failed test keeps its cluster's directory: `RKV_TEST_KEEP`
/// names it (CI sets it and uploads what a failure leaves there).
pub fn keep_root() -> Option<std::path::PathBuf> {
    std::env::var_os("RKV_TEST_KEEP").map(Into::into)
}

/// A temporary directory, under `keep_root()` and named after the test
/// when that is set.
pub fn test_dir() -> tempfile::TempDir {
    match keep_root() {
        Some(root) => {
            std::fs::create_dir_all(&root).unwrap();
            let name = std::thread::current()
                .name()
                .unwrap_or("test")
                .replace("::", "-");
            tempfile::Builder::new()
                .prefix(&format!("{name}-"))
                .tempdir_in(root)
                .unwrap()
        }
        None => tempfile::tempdir().unwrap(),
    }
}

/// No replica in this process refused, at apply, a request that passed
/// admission (`lsm::replicated::apply_errors`). The count is the whole
/// test binary's, so the test that fails may not be the one that caused it.
pub fn no_apply_errors() {
    let n = lsm::replicated::apply_errors();
    if n > 0 && !std::thread::panicking() {
        panic!("{n} apply errors in this test binary (APPLY-ERROR on stderr)");
    }
}

/// Nodes on localhost, each started with its own view of the cluster.
/// A test that fails with `RKV_TEST_KEEP` set leaves the directory (every
/// node's data and trace ring) behind for reading.
/// Election timeouts `Cluster::wait_for_leader` allows before it fails:
/// room for split votes on a loaded runner.
pub const ELECTION_ROUNDS: u64 = 10;

pub struct Cluster {
    pub dir: tempfile::TempDir,
    pub running: BTreeMap<u64, Node>,
    /// What each node was started with: (known nodes, join).
    pub configs: BTreeMap<u64, (BTreeMap<u64, String>, bool)>,
    pub snapshot_threshold: u64,
    pub db_options: Options,
    /// Raft check-quorum (on, as in production, unless a test turns it
    /// off to keep a leader through slowed followers).
    pub check_quorum: bool,
    /// Ticks (5 ms) before a replica answers an unfinished request
    /// `Timeout`; held reads wait past it only while held.
    pub request_timeout_ticks: u64,
    /// Election timeout in ticks (5 ms), randomized in [this, 2 * this).
    pub election_tick: usize,
}

impl Cluster {
    pub fn new(snapshot_threshold: u64) -> Cluster {
        Cluster {
            dir: test_dir(),
            running: BTreeMap::new(),
            configs: BTreeMap::new(),
            snapshot_threshold,
            db_options: Options::small_for_tests(),
            check_quorum: true,
            request_timeout_ticks: 400,
            election_tick: 10,
        }
    }

    /// Start (or restart) node `id` knowing `nodes`; `join` only matters
    /// for a node with no data yet.
    pub fn start_node(&mut self, id: u64, nodes: BTreeMap<u64, String>, join: bool) {
        self.configs.insert(id, (nodes.clone(), join));
        let mut cfg = NodeConfig::new(id, self.dir.path().join(format!("n{id}")), nodes);
        cfg.tick = Duration::from_millis(5);
        cfg.election_tick = self.election_tick;
        cfg.snapshot_threshold = self.snapshot_threshold;
        cfg.sync = false;
        cfg.db_options = self.db_options.clone();
        cfg.request_timeout_ticks = self.request_timeout_ticks;
        // Fault injection is honoured only when a test asks for it.
        cfg.chaos = true;
        cfg.check_quorum = self.check_quorum;
        cfg.join = join;
        if keep_root().is_some() {
            cfg.trace_mb = 1;
        }
        let node = Node::start(cfg).unwrap();
        self.running.insert(id, node);
    }

    pub fn restart(&mut self, id: u64) {
        let (nodes, join) = self.configs[&id].clone();
        self.start_node(id, nodes, join);
    }

    pub fn stop(&mut self, id: u64) {
        self.running.remove(&id).unwrap().stop();
    }

    pub fn shards_of(&self, id: u64) -> Vec<u64> {
        self.running[&id].shards()
    }

    /// Wait until some running replica of `shard` is its leader. An
    /// election runs in ticks, and a slow runner runs ticks late: on hosted
    /// macOS a 400-tick election timeout took 12 to 13 s of a test's 20 s
    /// first request (PR 186's sweep). So the bound is in ticks: the wait
    /// fails only once every replica has run `ELECTION_ROUNDS` election
    /// timeouts (each under `2 * election_tick` ticks) since it began with
    /// no leader. A wall-clock backstop many times longer catches replicas
    /// that stopped ticking altogether.
    pub fn wait_for_leader(&self, shard: u64) {
        let statuses: Vec<_> = self
            .running
            .values()
            .filter_map(|n| n.status(shard))
            .collect();
        assert!(!statuses.is_empty(), "no replica hosts shard {shard}");
        let start: Vec<u64> = statuses
            .iter()
            .map(|s| s.ticks.load(Ordering::SeqCst))
            .collect();
        let bound = ELECTION_ROUNDS * 2 * self.election_tick as u64;
        let backstop = Instant::now() + Duration::from_secs(600);
        while !statuses.iter().any(|s| s.is_leader()) {
            let ran = statuses
                .iter()
                .zip(&start)
                .map(|(s, t0)| s.ticks.load(Ordering::SeqCst) - t0)
                .min()
                .unwrap();
            assert!(
                ran <= bound,
                "shard {shard} has no leader after {ran} ticks on every replica (bound {bound})"
            );
            assert!(
                Instant::now() < backstop,
                "shard {shard} has no leader in 600 s: a replica stopped ticking"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn wait_shards(&self, id: u64, want: &[u64]) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while self.shards_of(id) != want {
            assert!(
                Instant::now() < deadline,
                "node {id} shards {:?}, want {want:?}",
                self.shards_of(id)
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        // Stop the nodes before their directory goes (or is kept).
        self.running.clear();
        no_apply_errors();
        if std::thread::panicking() && keep_root().is_some() {
            self.dir.disable_cleanup(true);
            eprintln!(
                "kept the cluster's directory: {}",
                self.dir.path().display()
            );
        }
    }
}

/// Pipelines requests `1..=n` (made by `make`) on one connection to
/// `addr`, keeping at most `PIPELINE_WINDOW` unanswered: under the queue
/// bound (`transport::MAX_QUEUED_REQUESTS`), so admission control has no
/// reason to refuse one and a flood measures the loop, not refusals.
/// Refusal under a read flood is checked only in tests/admission.rs,
/// `a_read_flood_at_a_slowed_leader_is_refused_past_the_queue_bound`. A
/// request answered `Overloaded` anyway is resent after the library
/// client's backoff (10 ms, doubling up to 200 ms while resent requests
/// are refused again) until it has another answer. Returns the answers
/// indexed by id (index 0 unused) and how many requests were resent.
///
/// Why a window: with every request sent at once and each refusal resent
/// after 1 ms, a hosted macOS runner resent 599,242 gets for 100,000 and
/// slow_disk's read flood ran 0.391 of its ticks. With the library
/// client's backoff it resent 50,994 to 187,184 and ran 0.609 to 0.990 (20
/// runs). Answering and resending refusals costs CPU on the same machine.
#[allow(dead_code)]
pub fn pipeline_resending(
    addr: &str,
    n: u64,
    make: impl Fn(u64) -> lsm::replicated::RequestKind,
) -> (Vec<Option<lsm::replicated::ResponseBody>>, u64) {
    use lsm::replicated::transport::{read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
    use lsm::replicated::{Request, Response, ResponseBody};
    use std::io::{BufWriter, Write};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    let s = std::net::TcpStream::connect(addr).unwrap();
    let mut r = s.try_clone().unwrap();
    let (tx, rx) = std::sync::mpsc::channel::<u64>();
    // Responses read so far, refusals included.
    let received = Arc::new(AtomicU64::new(0));
    let reader = {
        let received = received.clone();
        std::thread::spawn(move || {
            let mut answers: Vec<Option<ResponseBody>> = vec![None; n as usize + 1];
            let mut answered = 0;
            while answered < n {
                let (tag, payload) = read_frame(&mut r).unwrap();
                assert_eq!(tag, TAG_RESPONSE);
                let resp = Response::decode(&payload).unwrap();
                if resp.body == ResponseBody::Overloaded {
                    tx.send(resp.id).unwrap();
                } else {
                    assert!(
                        answers[resp.id as usize].is_none(),
                        "{} answered twice",
                        resp.id
                    );
                    answers[resp.id as usize] = Some(resp.body);
                    answered += 1;
                }
                received.fetch_add(1, Ordering::Release);
            }
            answers
        })
    };
    let mut w = BufWriter::new(s);
    let mut sent = 0u64;
    let mut send = |w: &mut BufWriter<std::net::TcpStream>, id: u64| {
        if sent - received.load(Ordering::Acquire) >= PIPELINE_WINDOW {
            w.flush().unwrap();
            while sent - received.load(Ordering::Acquire) >= PIPELINE_WINDOW {
                std::thread::sleep(Duration::from_micros(20));
            }
        }
        let req = Request {
            id,
            kind: make(id),
            session: None,
        };
        write_frame(w, TAG_REQUEST, &req.encode()).unwrap();
        sent += 1;
    };
    for id in 1..=n {
        send(&mut w, id);
    }
    w.flush().unwrap();
    let mut resent = 0;
    let mut was_resent = vec![false; n as usize + 1];
    let mut backoff = Duration::from_millis(10);
    // Ends when the reader has every answer and drops its sender.
    while let Ok(first) = rx.recv() {
        std::thread::sleep(backoff);
        let batch: Vec<u64> = std::iter::once(first).chain(rx.try_iter()).collect();
        let again = batch.iter().any(|&id| was_resent[id as usize]);
        backoff = if again {
            (backoff * 2).min(Duration::from_millis(200))
        } else {
            Duration::from_millis(10)
        };
        for id in batch {
            was_resent[id as usize] = true;
            send(&mut w, id);
            resent += 1;
        }
        w.flush().unwrap();
    }
    (reader.join().unwrap(), resent)
}

/// Unanswered requests `pipeline_resending` allows: 512 under the queue
/// bound.
#[allow(dead_code)]
pub const PIPELINE_WINDOW: u64 = lsm::replicated::transport::MAX_QUEUED_REQUESTS - 512;
