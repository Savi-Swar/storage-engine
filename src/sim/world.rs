//! The simulated world: a virtual clock, a seeded scheduler that lets one
//! thread run at a time, a network with delays, loss, duplication and
//! partitions, and node crashes that never resume a thread.
//!
//! Every thread of a simulated node is a real OS thread running the
//! shipped code. It runs only while it holds the baton. It gives the baton
//! back only inside an [`rt`] seam that would otherwise block or depend on
//! the outside world: a wait, a sleep, a channel receive, a thread join,
//! finishing. The seeded scheduler then picks who runs next. Since nothing
//! else runs in between, the order of everything is a function of the
//! seed, and so is every result.

use crate::replicated::transport::{Inbox, Replier};
use crate::replicated::{Request, Response};
use crate::rt::{self, Hooks};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{JoinHandle, ThreadId};
use std::time::{Duration, Instant, SystemTime};

/// splitmix64: small, fast, and the same on every platform.
#[derive(Clone, Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n` (`n > 0`).
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    /// Uniform in `lo..=hi`.
    pub fn between(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi - lo + 1)
    }

    /// True with probability `per_million / 1e6`.
    pub fn chance(&mut self, per_million: u64) -> bool {
        self.below(1_000_000) < per_million
    }

    /// An independent stream, so that one consumer drawing more numbers
    /// does not shift another's.
    pub fn fork(&mut self) -> Rng {
        Rng::new(self.next_u64())
    }
}

#[derive(Clone, Debug)]
pub struct NetConfig {
    pub min_delay: Duration,
    pub max_delay: Duration,
    pub drop_per_million: u64,
    pub dup_per_million: u64,
}

#[derive(Clone, Debug)]
pub struct WorldConfig {
    pub seed: u64,
    pub net: NetConfig,
    /// Each time a thread gives up the baton the clock moves on by up to
    /// this much (at least 1 ns), standing for the CPU time it used.
    pub slice_cost_max: Duration,
    /// A thread whose wait is already satisfied still gives up the baton
    /// with this probability, so a busy thread does not run unopposed.
    pub preempt_per_million: u64,
    /// Each failpoint reached crashes its node with this probability.
    pub failpoint_crash_per_million: u64,
    /// Each flush (`rt::io_fault("flush")`) fails with this probability.
    pub io_fault_per_million: u64,
    /// Each engine WAL write (`rt::io_fault("wal")`) fails with this probability.
    pub wal_fault_per_million: u64,
    /// Each Raft log append, hard-state write and sync
    /// (`rt::io_fault("raft-log-append")`, `"raft-log-hard-state"`,
    /// `"raft-log-sync"`) fails with this probability.
    pub raft_log_fault_per_million: u64,
}

impl WorldConfig {
    pub fn new(seed: u64) -> WorldConfig {
        WorldConfig {
            seed,
            net: NetConfig {
                min_delay: Duration::from_micros(100),
                max_delay: Duration::from_millis(5),
                drop_per_million: 0,
                dup_per_million: 0,
            },
            slice_cost_max: Duration::from_micros(20),
            preempt_per_million: 100_000,
            failpoint_crash_per_million: 0,
            io_fault_per_million: 0,
            wal_fault_per_million: 0,
            raft_log_fault_per_million: 0,
        }
    }
}

/// A node and its incarnation: a restarted node is a new process.
pub type NodeKey = (u64, u32);

/// A waiting thread's condition, called by whichever thread is scheduling
/// while the waiter is blocked (see [`Hooks::wait`]).
struct Pred(*mut (dyn FnMut() -> bool + 'static));

// SAFETY: the closure lives on the stack of a thread blocked inside
// `World::block`, which does not return (so the closure stays alive) until
// the scheduler has stopped calling it. The scheduler calls it only while
// holding the world lock and while the owning thread is blocked, so it is
// never called concurrently with its owner or with itself.
unsafe impl Send for Pred {}

enum TState {
    Runnable,
    Running,
    Waiting { deadline: Option<u64>, pred: Pred },
    Finished,
    Dead,
}

struct Slot {
    name: String,
    node: Option<NodeKey>,
    state: TState,
    /// Whether the wait that last made this thread runnable was satisfied
    /// (rather than timed out).
    woke: bool,
    cv: Arc<Condvar>,
    finished: Arc<AtomicBool>,
    os: Option<ThreadId>,
}

/// A reply slot for one client call.
type CallSlot = Arc<Mutex<Option<io::Result<Response>>>>;

enum Delivery {
    Raft {
        to: String,
        payload: Vec<u8>,
    },
    Request {
        to: String,
        req: Request,
        slot: CallSlot,
    },
    Reply {
        slot: CallSlot,
        resp: io::Result<Response>,
    },
}

struct NodeState {
    incarnation: u32,
    alive: bool,
    paused_until: u64,
    skew_ns: i64,
    /// Why this incarnation stopped itself (`rt::fail_stop`), if it did.
    stopped_why: Option<String>,
}

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct Stats {
    pub slices: u64,
    pub raft_sent: u64,
    pub raft_dropped: u64,
    pub requests: u64,
    pub crashes: u64,
    pub failpoints: BTreeMap<String, u64>,
    pub failpoint_crashes: BTreeMap<String, u64>,
    /// Injected I/O failures, by point.
    pub io_faults: BTreeMap<String, u64>,
    /// Nodes that stopped themselves (`rt::fail_stop`), by reason.
    pub fail_stops: BTreeMap<String, u64>,
    pub restarts: u64,
    pub pauses: u64,
    pub partitions: u64,
    pub threads: u64,
}

struct State {
    threads: Vec<Slot>,
    running: usize,
    sched: Rng,
    net: Rng,
    rand: Rng,
    fault: Rng,
    queue: BTreeMap<(u64, u64), Delivery>,
    seq: u64,
    inboxes: BTreeMap<String, (NodeKey, Inbox)>,
    locks: BTreeMap<PathBuf, Option<NodeKey>>,
    nodes: BTreeMap<u64, NodeState>,
    addr_node: BTreeMap<String, u64>,
    /// Cut links, `(from, to)` by node id.
    blocked: BTreeSet<(u64, u64)>,
    failure: Option<String>,
    digest: u64,
    stats: Stats,
    over: bool,
    /// A failing I/O point keeps failing until this simulated time, by
    /// (node, point): a full or broken disk does not heal at the next try.
    io_down: BTreeMap<(u64, String), u64>,
    /// Set by [`World::stop_io_faults`]: no more injected I/O errors.
    io_quiet: bool,
}

impl State {
    fn mix(&mut self, x: u64) {
        self.digest = (self.digest ^ x).wrapping_mul(0x0000_0100_0000_01b3);
    }

    fn alive(&self, k: NodeKey) -> bool {
        self.nodes
            .get(&k.0)
            .is_some_and(|n| n.alive && n.incarnation == k.1)
    }

    fn paused(&self, node: Option<NodeKey>, now: u64) -> bool {
        node.is_some_and(|k| self.nodes.get(&k.0).is_some_and(|n| n.paused_until > now))
    }

    fn fail(&mut self, why: String) {
        if self.failure.is_none() {
            self.failure = Some(why);
        }
    }
}

fn hash_bytes(b: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &x in b {
        h = (h ^ x as u64).wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// A fixed wall-clock origin, so that a seed's timestamps are the same
/// on every run (2026-01-01T00:00:00Z).
const WALL_ORIGIN_SECS: u64 = 1_767_225_600;

thread_local! {
    static TID: Cell<usize> = const { Cell::new(usize::MAX) };
}

pub struct World {
    cfg: WorldConfig,
    st: Mutex<State>,
    clock: AtomicU64,
    base: Instant,
}

impl World {
    pub fn new(cfg: WorldConfig) -> Arc<World> {
        let mut root = Rng::new(cfg.seed);
        let st = State {
            threads: Vec::new(),
            running: 0,
            sched: root.fork(),
            net: root.fork(),
            rand: root.fork(),
            fault: root.fork(),
            queue: BTreeMap::new(),
            seq: 0,
            inboxes: BTreeMap::new(),
            locks: BTreeMap::new(),
            nodes: BTreeMap::new(),
            addr_node: BTreeMap::new(),
            blocked: BTreeSet::new(),
            failure: None,
            digest: 0xcbf2_9ce4_8422_2325,
            stats: Stats::default(),
            over: false,
            io_down: BTreeMap::new(),
            io_quiet: false,
        };
        Arc::new(World {
            cfg,
            st: Mutex::new(st),
            clock: AtomicU64::new(0),
            base: Instant::now(), // rt-ok: only ever differenced
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Simulated nanoseconds since the start.
    pub fn now_ns(&self) -> u64 {
        self.clock.load(Ordering::SeqCst)
    }

    pub fn failure(&self) -> Option<String> {
        self.lock().failure.clone()
    }

    pub fn fail(&self, why: String) {
        self.lock().fail(why);
    }

    pub fn digest(&self) -> u64 {
        self.lock().digest
    }

    pub fn stats(&self) -> Stats {
        self.lock().stats.clone()
    }

    /// Fold `x` into the run's digest (for events the driver observes).
    pub fn note(&self, x: u64) {
        self.lock().mix(x);
    }

    /// Fold `b` into the run's digest.
    pub fn note_bytes(&self, b: &[u8]) {
        self.note(hash_bytes(b));
    }

    /// The fault-injection random stream (for the driver's nemesis).
    pub fn fault_rng(&self) -> Rng {
        self.lock().fault.fork()
    }

    /// Run `driver` on this thread as the simulation's first thread. Every
    /// other simulated thread is blocked for good when it returns.
    pub fn run<R>(self: &Arc<Self>, driver: impl FnOnce() -> R) -> R {
        {
            let mut st = self.lock();
            assert!(st.threads.is_empty(), "a world runs once");
            st.threads.push(Slot {
                name: "driver".into(),
                node: None,
                state: TState::Running,
                woke: false,
                cv: Arc::new(Condvar::new()),
                finished: Arc::new(AtomicBool::new(false)),
                os: Some(std::thread::current().id()),
            });
            st.running = 0;
        }
        TID.with(|t| t.set(0));
        self.watchdog();
        let r = rt::with_hooks(self.hooks(None), driver);
        TID.with(|t| t.set(usize::MAX));
        self.lock().over = true;
        r
    }

    /// A thread that blocks outside a seam (on a lock the simulation does
    /// not know about, say) keeps the baton and stops the run without a
    /// deadlock the scheduler could see. If no slice ends for
    /// `STUCK_SECS` of real time, say which thread holds the baton and
    /// exit with status 3, so a sweep records the seed instead of hanging.
    fn watchdog(self: &Arc<Self>) {
        const STUCK_SECS: u64 = 120;
        let w = Arc::downgrade(self);
        std::thread::spawn(move || {
            let mut last = u64::MAX;
            loop {
                std::thread::sleep(Duration::from_secs(STUCK_SECS));
                let Some(w) = w.upgrade() else { return };
                let st = w.lock();
                if st.over {
                    return;
                }
                if st.stats.slices == last {
                    let name = st.threads[st.running].name.clone();
                    eprintln!(
                        "seed {}: simulation stuck for {STUCK_SECS} s: {name} blocked outside a seam",
                        w.cfg.seed
                    );
                    std::process::exit(3);
                }
                last = st.stats.slices;
            }
        });
    }

    /// The hooks for a thread of `node` (`None`: the driver and clients).
    pub fn hooks(self: &Arc<Self>, node: Option<NodeKey>) -> Arc<dyn Hooks> {
        Arc::new(SimHooks {
            world: self.clone(),
            node,
        })
    }

    /// Say that the replica at `addr` belongs to `node` (for partitions).
    pub fn set_addr_node(&self, addr: &str, node: u64) {
        self.lock().addr_node.insert(addr.to_string(), node);
    }

    /// Start a new incarnation of `node` and return its key.
    pub fn boot(&self, node: u64) -> NodeKey {
        let mut st = self.lock();
        let n = st.nodes.entry(node).or_insert(NodeState {
            incarnation: 0,
            alive: false,
            paused_until: 0,
            skew_ns: 0,
            stopped_why: None,
        });
        assert!(!n.alive, "node {node} is already running");
        n.incarnation += 1;
        n.alive = true;
        n.paused_until = 0;
        n.stopped_why = None;
        let k = (node, n.incarnation);
        if k.1 > 1 {
            st.stats.restarts += 1;
        }
        st.mix(0xb007 ^ (node << 8) ^ k.1 as u64);
        k
    }

    /// The reason `node`'s current incarnation stopped itself with
    /// (`rt::fail_stop`), or `None` if it is running, crashed, or never ran.
    pub fn stop_reason(&self, node: u64) -> Option<String> {
        self.lock()
            .nodes
            .get(&node)
            .and_then(|n| n.stopped_why.clone())
    }

    pub fn is_alive(&self, node: u64) -> bool {
        self.lock().nodes.get(&node).is_some_and(|n| n.alive)
    }

    /// Crash `node` (as `kill -9`): none of its threads runs again, its
    /// listeners and file locks go away, and messages to it are dropped.
    pub fn crash(&self, node: u64) {
        let mut st = self.lock();
        Self::crash_locked(&mut st, node);
    }

    fn crash_locked(st: &mut State, node: u64) {
        let Some(n) = st.nodes.get_mut(&node) else {
            return;
        };
        if !n.alive {
            return;
        }
        n.alive = false;
        let k = (node, n.incarnation);
        for s in st.threads.iter_mut() {
            if s.node == Some(k) && !matches!(s.state, TState::Finished) {
                s.state = TState::Dead;
            }
        }
        st.inboxes.retain(|_, (owner, _)| *owner != k);
        st.locks.retain(|_, owner| *owner != Some(k));
        st.stats.crashes += 1;
        st.mix(0xdead ^ (node << 8) ^ k.1 as u64);
    }

    /// Stop scheduling `node`'s threads for `d` (a stalled process).
    pub fn pause(&self, node: u64, d: Duration) {
        let now = self.now_ns();
        let mut st = self.lock();
        if let Some(n) = st.nodes.get_mut(&node) {
            n.paused_until = now + d.as_nanos() as u64;
        }
        st.stats.pauses += 1;
        st.mix(0x9a05e ^ (node << 8) ^ d.as_nanos() as u64);
    }

    /// Offset `node`'s wall clock by `skew_ns`.
    pub fn skew(&self, node: u64, skew_ns: i64) {
        let mut st = self.lock();
        if let Some(n) = st.nodes.get_mut(&node) {
            n.skew_ns = skew_ns;
        }
        st.mix(0x5ce3 ^ (node << 8) ^ skew_ns as u64);
    }

    /// Cut every link between a node in `side` and one outside it.
    pub fn partition(&self, side: &BTreeSet<u64>, all: &[u64]) {
        let mut st = self.lock();
        st.blocked.clear();
        for &a in all {
            for &b in all {
                if side.contains(&a) != side.contains(&b) {
                    st.blocked.insert((a, b));
                }
            }
        }
        st.stats.partitions += 1;
        let h = side.iter().fold(0u64, |h, n| h.rotate_left(7) ^ n);
        st.mix(0x9a27 ^ h);
    }

    pub fn heal(&self) {
        let mut st = self.lock();
        st.blocked.clear();
        st.mix(0x4ea1);
    }

    /// End fault injection, and any outage in progress, for the rest of the
    /// run (the final heal): no more injected I/O failures, and no more
    /// crashes at failpoints.
    pub fn stop_io_faults(&self) {
        let mut st = self.lock();
        st.io_quiet = true;
        st.io_down.clear();
    }

    pub fn unpause_all(&self) {
        let mut st = self.lock();
        for n in st.nodes.values_mut() {
            n.paused_until = 0;
        }
        st.mix(0x3e5);
    }

    fn me() -> usize {
        let t = TID.with(|t| t.get());
        assert!(t != usize::MAX, "not a simulated thread");
        t
    }

    /// Give up the baton in `state`, and block until this thread is picked
    /// again (never, if it is dead). Returns whether its wait was satisfied.
    fn block(self: &Arc<Self>, me: usize, state: TState) -> bool {
        let mut st = self.lock();
        st.threads[me].state = state;
        let cost = 1 + st
            .sched
            .below(self.cfg.slice_cost_max.as_nanos().max(1) as u64);
        self.clock.fetch_add(cost, Ordering::SeqCst);
        st.stats.slices += 1;
        st = self.pick(st);
        let cv = st.threads[me].cv.clone();
        while st.running != me || !matches!(st.threads[me].state, TState::Running) {
            st = cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        st.threads[me].woke
    }

    /// Choose the next thread to run and hand it the baton. Delivers due
    /// messages and moves the clock on as needed.
    fn pick<'a>(self: &'a Arc<Self>, mut st: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        loop {
            if st.over {
                return st;
            }
            let now = self.now_ns();
            // Deliveries due by now, in (time, sequence) order. Those that
            // call into a server run without the world lock: a server may
            // reply (or rt::now may be called) from inside them.
            while let Some(entry) = st.queue.first_entry() {
                if entry.key().0 > now {
                    break;
                }
                let d = entry.remove();
                match d {
                    Delivery::Reply { slot, resp } => {
                        st.mix(0x4e91 ^ resp.as_ref().map(|r| r.id).unwrap_or(u64::MAX));
                        let mut s = slot.lock().unwrap_or_else(|e| e.into_inner());
                        if s.is_none() {
                            *s = Some(resp);
                        }
                    }
                    Delivery::Raft { to, payload } => {
                        let inbox = st.inboxes.get(&to).map(|(_, i)| i.clone());
                        st.mix(
                            0x4af7_u64.wrapping_add(hash_bytes(to.as_bytes()))
                                ^ hash_bytes(&payload),
                        );
                        if let Some(inbox) = inbox {
                            drop(st);
                            inbox.raft(&payload);
                            st = self.lock();
                        }
                    }
                    Delivery::Request { to, req, slot } => {
                        let inbox = st.inboxes.get(&to).map(|(_, i)| i.clone());
                        st.mix(0x4e9 ^ req.id ^ hash_bytes(to.as_bytes()));
                        match inbox {
                            Some(inbox) => {
                                drop(st);
                                let world = self.clone();
                                let replier = Replier::from_fn(move |resp: &Response| {
                                    world.send_reply(slot.clone(), Ok(resp.clone()));
                                });
                                inbox.request(req, replier);
                                st = self.lock();
                            }
                            None => {
                                let at = now + Self::delay(&mut st, &self.cfg);
                                Self::enqueue(
                                    &mut st,
                                    at,
                                    Delivery::Reply {
                                        slot,
                                        resp: Err(io::ErrorKind::ConnectionRefused.into()),
                                    },
                                );
                            }
                        }
                    }
                }
            }
            // Wake waiters whose condition holds or whose time has come.
            for i in 0..st.threads.len() {
                let wake = match &mut st.threads[i].state {
                    TState::Waiting { deadline, pred } => {
                        // SAFETY: see `Pred`.
                        if unsafe { (*pred.0)() } {
                            Some(true)
                        } else if deadline.is_some_and(|d| d <= now) {
                            Some(false)
                        } else {
                            None
                        }
                    }
                    _ => None,
                };
                if let Some(w) = wake {
                    st.threads[i].state = TState::Runnable;
                    st.threads[i].woke = w;
                }
            }
            if st.failure.is_some() {
                // Hand the driver the baton so that it can stop the run.
                if !matches!(st.threads[0].state, TState::Finished) {
                    st.threads[0].state = TState::Running;
                    st.threads[0].woke = false;
                    st.running = 0;
                    st.threads[0].cv.notify_one();
                    return st;
                }
            }
            let candidates: Vec<usize> = (0..st.threads.len())
                .filter(|&i| {
                    matches!(st.threads[i].state, TState::Runnable)
                        && !st.paused(st.threads[i].node, now)
                })
                .collect();
            if !candidates.is_empty() {
                let i = candidates[st.sched.below(candidates.len() as u64) as usize];
                st.mix(i as u64 ^ (now << 16));
                st.threads[i].state = TState::Running;
                st.running = i;
                st.threads[i].cv.notify_one();
                return st;
            }
            // Nothing can run now: move the clock to the next thing.
            let mut next = u64::MAX;
            for s in &st.threads {
                if let TState::Waiting {
                    deadline: Some(d), ..
                } = s.state
                {
                    next = next.min(d);
                }
                if matches!(s.state, TState::Runnable) {
                    if let Some((n, _)) = s.node {
                        next = next.min(st.nodes[&n].paused_until);
                    }
                }
            }
            if let Some(((t, _), _)) = st.queue.first_key_value() {
                next = next.min(*t);
            }
            if next == u64::MAX {
                let states: Vec<String> = st
                    .threads
                    .iter()
                    .filter(|s| !matches!(s.state, TState::Finished | TState::Dead))
                    .map(|s| s.name.clone())
                    .collect();
                st.fail(format!("deadlock: nothing can run, waiting: {states:?}"));
                continue;
            }
            self.clock.fetch_max(next, Ordering::SeqCst);
        }
    }

    fn delay(st: &mut State, cfg: &WorldConfig) -> u64 {
        st.net.between(
            cfg.net.min_delay.as_nanos() as u64,
            cfg.net.max_delay.as_nanos() as u64,
        )
    }

    fn enqueue(st: &mut State, at: u64, d: Delivery) {
        st.seq += 1;
        let k = (at, st.seq);
        st.queue.insert(k, d);
    }

    fn send_reply(&self, slot: CallSlot, resp: io::Result<Response>) {
        let now = self.now_ns();
        let mut st = self.lock();
        let at = now + Self::delay(&mut st, &self.cfg);
        Self::enqueue(&mut st, at, Delivery::Reply { slot, resp });
    }

    fn wait(self: &Arc<Self>, timeout: Option<Duration>, ready: &mut dyn FnMut() -> bool) -> bool {
        let me = Self::me();
        if ready() {
            let preempt = self.lock().sched.chance(self.cfg.preempt_per_million);
            if preempt {
                self.block(me, TState::Runnable);
            }
            return true;
        }
        let deadline = timeout.map(|d| {
            self.now_ns()
                .saturating_add(d.as_nanos().min(u64::MAX as u128) as u64)
        });
        // SAFETY: erases the closure's lifetime; see `Pred`.
        let pred = Pred(unsafe {
            std::mem::transmute::<
                *mut (dyn FnMut() -> bool + '_),
                *mut (dyn FnMut() -> bool + 'static),
            >(ready as *mut _)
        });
        self.block(me, TState::Waiting { deadline, pred })
    }

    fn spawn(
        self: &Arc<Self>,
        node: Option<NodeKey>,
        name: String,
        f: Box<dyn FnOnce() + Send>,
    ) -> io::Result<JoinHandle<()>> {
        let (tid, cv) = {
            let mut st = self.lock();
            let tid = st.threads.len();
            let cv = Arc::new(Condvar::new());
            st.threads.push(Slot {
                name: name.clone(),
                node,
                state: TState::Runnable,
                woke: false,
                cv: cv.clone(),
                finished: Arc::new(AtomicBool::new(false)),
                os: None,
            });
            st.stats.threads += 1;
            st.mix(0x5a17 ^ hash_bytes(name.as_bytes()));
            (tid, cv)
        };
        let w = self.clone();
        let h = std::thread::Builder::new()
            .name(name.clone())
            .spawn(move || {
                TID.with(|t| t.set(tid));
                {
                    let mut st = w.lock();
                    while st.running != tid || !matches!(st.threads[tid].state, TState::Running) {
                        st = cv.wait(st).unwrap_or_else(|e| e.into_inner());
                    }
                }
                if let Err(e) = catch_unwind(AssertUnwindSafe(f)) {
                    let msg = e
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_default();
                    w.fail(format!("thread {name} panicked: {msg}"));
                }
                let mut st = w.lock();
                st.threads[tid].state = TState::Finished;
                st.threads[tid].finished.store(true, Ordering::SeqCst);
                drop(w.pick(st));
            })?;
        self.lock().threads[tid].os = Some(h.thread().id());
        Ok(h)
    }
}

struct SimHooks {
    world: Arc<World>,
    node: Option<NodeKey>,
}

impl SimHooks {
    fn node_id(&self) -> Option<u64> {
        self.node.map(|k| k.0)
    }
}

impl Hooks for SimHooks {
    fn now(&self) -> Instant {
        self.world.base + Duration::from_nanos(self.world.now_ns())
    }

    fn system_time(&self) -> SystemTime {
        let skew = self.node_id().map_or(0, |n| {
            self.world.lock().nodes.get(&n).map_or(0, |s| s.skew_ns)
        });
        let t =
            (WALL_ORIGIN_SECS as i128) * 1_000_000_000 + self.world.now_ns() as i128 + skew as i128;
        SystemTime::UNIX_EPOCH + Duration::from_nanos(t.max(0) as u64)
    }

    fn sleep(&self, d: Duration) {
        self.wait(Some(d), &mut || false);
    }

    fn wait(&self, timeout: Option<Duration>, ready: &mut dyn FnMut() -> bool) -> bool {
        self.world.wait(timeout, ready)
    }

    fn random_u64(&self) -> u64 {
        let mut st = self.world.lock();
        let x = st.rand.next_u64();
        st.mix(x);
        x
    }

    fn failpoint(&self, name: &str) {
        let Some(k) = self.node else { return };
        let mut st = self.world.lock();
        *st.stats.failpoints.entry(name.to_string()).or_default() += 1;
        st.mix(0xf417 ^ hash_bytes(name.as_bytes()));
        // After the final heal a failpoint is only counted: a crash there is
        // injected like an I/O fault, and injection has stopped.
        if st.io_quiet || !st.fault.chance(self.world.cfg.failpoint_crash_per_million) {
            return;
        }
        *st.stats
            .failpoint_crashes
            .entry(name.to_string())
            .or_default() += 1;
        World::crash_locked(&mut st, k.0);
        drop(st);
        // This thread is dead now: it never gets the baton back.
        let me = World::me();
        self.world.block(me, TState::Dead);
        unreachable!("a crashed node's thread ran again");
    }

    fn io_fault(&self, name: &str) -> bool {
        let Some(k) = self.node else { return false };
        let now = self.world.now_ns();
        let mut st = self.world.lock();
        if st.io_quiet {
            return false;
        }
        let key = (k.0, name.to_string());
        if st.io_down.get(&key).is_some_and(|&until| now < until) {
            *st.stats.io_faults.entry(name.to_string()).or_default() += 1;
            return true;
        }
        st.mix(0x10fa ^ hash_bytes(name.as_bytes()));
        // Per-write points (the engine's WAL, the Raft log's sync, once per
        // Ready) run far more often than a flush: they fail once, without
        // taking the disk down.
        let raft_log = name.starts_with("raft-log");
        let per_write = name == "wal" || raft_log;
        let rate = if name == "wal" {
            self.world.cfg.wal_fault_per_million
        } else if raft_log {
            self.world.cfg.raft_log_fault_per_million
        } else {
            self.world.cfg.io_fault_per_million
        };
        if !st.fault.chance(rate) {
            return false;
        }
        // A failed flush means the disk is down for 0.1 to 2 simulated
        // seconds; a failed WAL write is one transient error.
        if !per_write {
            let for_ns = 100_000_000 + st.fault.next_u64() % 1_900_000_000;
            st.io_down.insert(key, now + for_ns);
        }
        *st.stats.io_faults.entry(name.to_string()).or_default() += 1;
        true
    }

    fn fail_stop(&self, why: &str) {
        let Some(k) = self.node else { return };
        let mut st = self.world.lock();
        // The reason without its numbers, so the counts group.
        let what: String = why.chars().filter(|c| !c.is_ascii_digit()).collect();
        *st.stats.fail_stops.entry(what).or_default() += 1;
        if let Some(n) = st.nodes.get_mut(&k.0).filter(|n| n.incarnation == k.1) {
            n.stopped_why = Some(why.to_string());
        }
        World::crash_locked(&mut st, k.0);
        drop(st);
        let me = World::me();
        self.world.block(me, TState::Dead);
        unreachable!("a stopped node's thread ran again");
    }

    fn spawn(&self, name: String, f: Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>> {
        self.world.spawn(self.node, name, f)
    }

    fn join(&self, h: JoinHandle<()>) -> std::thread::Result<()> {
        let id = h.thread().id();
        let finished = {
            let st = self.world.lock();
            st.threads
                .iter()
                .find(|s| s.os == Some(id))
                .map(|s| s.finished.clone())
        };
        if let Some(f) = finished {
            // False only when the run has failed and the driver is being
            // stopped: the thread may never finish, so do not block on it.
            if !self.wait(None, &mut || f.load(Ordering::SeqCst)) {
                return Err(Box::new("simulation stopped"));
            }
        }
        h.join()
    }

    fn lock_file(&self, path: &Path) -> bool {
        let mut st = self.world.lock();
        if let Some(holder) = st.locks.get(path) {
            match holder {
                Some(k) if st.alive(*k) => return false,
                None => return false,
                _ => {}
            }
        }
        st.locks.insert(path.to_path_buf(), self.node);
        true
    }

    fn unlock_file(&self, path: &Path) {
        let mut st = self.world.lock();
        if st.locks.get(path) == Some(&self.node) {
            st.locks.remove(path);
        }
    }

    fn listen(&self, addr: &str, inbox: Inbox) {
        let Some(k) = self.node else {
            panic!("only a node's thread can listen");
        };
        let mut st = self.world.lock();
        if st.alive(k) {
            st.inboxes.insert(addr.to_string(), (k, inbox));
        }
    }

    fn send_raft(&self, to: &str, payload: Vec<u8>) {
        let now = self.world.now_ns();
        let mut st = self.world.lock();
        st.stats.raft_sent += 1;
        let from = self.node_id();
        let to_node = st.addr_node.get(to).copied();
        let cut = matches!((from, to_node), (Some(a), Some(b)) if st.blocked.contains(&(a, b)));
        let cfg = &self.world.cfg;
        if cut || st.net.chance(cfg.net.drop_per_million) {
            st.stats.raft_dropped += 1;
            return;
        }
        let copies = if st.net.chance(cfg.net.dup_per_million) {
            2
        } else {
            1
        };
        for _ in 0..copies {
            let at = now + World::delay(&mut st, cfg);
            World::enqueue(
                &mut st,
                at,
                Delivery::Raft {
                    to: to.to_string(),
                    payload: payload.clone(),
                },
            );
        }
    }

    fn call(&self, to: &str, req: &Request, timeout: Duration) -> io::Result<Response> {
        let slot: CallSlot = Arc::new(Mutex::new(None));
        {
            let now = self.world.now_ns();
            let mut st = self.world.lock();
            st.stats.requests += 1;
            let at = now + World::delay(&mut st, &self.world.cfg);
            World::enqueue(
                &mut st,
                at,
                Delivery::Request {
                    to: to.to_string(),
                    req: req.clone(),
                    slot: slot.clone(),
                },
            );
        }
        let got = self.wait(Some(timeout), &mut || {
            slot.lock().unwrap_or_else(|e| e.into_inner()).is_some()
        });
        if !got {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "simulated timeout"));
        }
        let r = slot.lock().unwrap_or_else(|e| e.into_inner()).take();
        r.unwrap_or_else(|| Err(io::ErrorKind::TimedOut.into()))
    }
}
