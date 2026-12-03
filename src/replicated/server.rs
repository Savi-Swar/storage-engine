//! The server loop: one thread owns the Raft core, the durable log and the
//! LSM state machine. Network threads feed it [`Event`]s.
//!
//! Per `Ready`: persist entries and hard state, `sync`, then send messages,
//! then apply committed entries to the engine, then answer clients. The
//! applied index is written into the engine under a reserved key after
//! each batch, so a restart re-applies only what the engine never saw
//! (and re-applying is harmless: every operation is idempotent).

use super::command::{
    decode_kvs, encode_kvs, Command, Op, Request, RequestKind, Response, ResponseBody,
};
use super::transport::{spawn_listener, Chaos, Event, Peers, Replier};
use super::KvPair;
use crate::db::{Db, Options};
use crate::raft::{
    ConfChange, ConfState, Config, EntryKind, FileStorage, NodeId, RawNode, ReadState, Role,
    Storage,
};
use std::collections::{BTreeMap, HashMap};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Keys with this prefix are the server's own; clients may not use them.
pub const META_PREFIX: &[u8] = b"\x00\x00rkv/";
const META_APPLIED: &[u8] = b"\x00\x00rkv/applied";

pub struct ServerConfig {
    pub id: NodeId,
    pub dir: PathBuf,
    /// Bound listener for both peer and client traffic.
    pub listener: TcpListener,
    /// Every member's address, this node included.
    pub peers: BTreeMap<NodeId, String>,
    pub tick: Duration,
    pub election_tick: usize,
    pub heartbeat_tick: usize,
    /// Take a snapshot and compact the log once this many entries are
    /// applied past the last snapshot.
    pub snapshot_threshold: u64,
    /// fsync the Raft log before sending (always on outside tests).
    pub sync: bool,
    pub db_options: Options,
    /// Client requests outstanding longer than this many ticks get `Timeout`.
    pub request_timeout_ticks: u64,
    /// Honour `RequestKind::Chaos` (fault injection for the harness).
    pub chaos: bool,
}

impl ServerConfig {
    pub fn new(
        id: NodeId,
        dir: PathBuf,
        listener: TcpListener,
        peers: BTreeMap<NodeId, String>,
    ) -> ServerConfig {
        ServerConfig {
            id,
            dir,
            listener,
            peers,
            tick: Duration::from_millis(10),
            election_tick: 15,
            heartbeat_tick: 1,
            snapshot_threshold: 10_000,
            sync: true,
            db_options: Options::default(),
            request_timeout_ticks: 500,
            chaos: false,
        }
    }
}

/// Observable state, updated by the server thread.
#[derive(Default)]
pub struct Status {
    pub term: AtomicU64,
    /// 0 = unknown.
    pub leader: AtomicU64,
    pub role: AtomicU8,
    pub applied: AtomicU64,
    pub snapshots_taken: AtomicU64,
    pub snapshots_installed: AtomicU64,
}

impl Status {
    pub fn is_leader(&self) -> bool {
        self.role.load(Ordering::Relaxed) == Role::Leader as u8
    }
    pub fn leader(&self) -> Option<NodeId> {
        match self.leader.load(Ordering::Relaxed) {
            0 => None,
            l => Some(l),
        }
    }
}

pub struct ServerHandle {
    pub id: NodeId,
    pub addr: String,
    pub status: Arc<Status>,
    tx: Sender<Event>,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
    accept: Option<JoinHandle<()>>,
}

impl ServerHandle {
    /// Stop the server thread and release the listener. Everything the
    /// Raft log acknowledged is on disk; the engine's WAL replays on reopen.
    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.tx.send(Event::Shutdown);
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
        if let Some(a) = self.accept.take() {
            let _ = a.join();
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.tx.send(Event::Shutdown);
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
        if let Some(a) = self.accept.take() {
            let _ = a.join();
        }
    }
}

struct PendingWrite {
    replier: Replier,
    client_id: u64,
    deadline: u64,
}

struct PendingRead {
    replier: Replier,
    request: Request,
    deadline: u64,
    /// Set once Raft confirms the read index.
    index: Option<u64>,
}

pub struct Server {
    id: NodeId,
    cfg_snapshot_threshold: u64,
    request_timeout_ticks: u64,
    db_dir: PathBuf,
    db_options: Options,
    db: Option<Db>,
    storage: FileStorage,
    node: RawNode<FileStorage>,
    peers: Peers,
    status: Arc<Status>,
    ticks: u64,
    next_req: u64,
    writes: HashMap<u64, PendingWrite>,
    reads: BTreeMap<u64, PendingRead>,
    applied: u64,
    was_leader: bool,
    chaos: Arc<Chaos>,
}

impl Server {
    /// Open storage, start network threads and the server loop.
    pub fn start(cfg: ServerConfig) -> crate::Result<ServerHandle> {
        std::fs::create_dir_all(&cfg.dir)?;
        let db_dir = cfg.dir.join("db");
        let db = Db::open(&db_dir, cfg.db_options.clone())?;
        let applied = db
            .get(META_APPLIED)?
            .map(|v| u64::from_le_bytes(v[..8].try_into().unwrap()))
            .unwrap_or(0);
        let conf = ConfState {
            voters: cfg.peers.keys().copied().collect(),
            learners: vec![],
        };
        let storage = FileStorage::open(&cfg.dir.join("raft"), conf, cfg.sync)
            .map_err(|e| crate::Error::Corruption(format!("raft log: {e:?}")))?;
        let mut rcfg = Config::new(cfg.id);
        rcfg.election_tick = cfg.election_tick;
        rcfg.heartbeat_tick = cfg.heartbeat_tick;
        rcfg.seed =
            cfg.id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ Instant::now().elapsed().as_nanos() as u64;
        let mut node = RawNode::new(rcfg, storage.clone());
        // Membership changes already applied to the engine live in the log
        // between the snapshot and `applied`; replay them into the core.
        let first = storage.first_index();
        if applied >= first {
            if let Ok(ents) = storage.entries(first, applied + 1) {
                for e in ents {
                    if e.kind == EntryKind::ConfChange {
                        if let Some(cc) = ConfChange::decode(&e.data) {
                            node.apply_conf_change(cc);
                        }
                    }
                }
            }
        }
        node.set_applied(applied);
        let applied = node.applied_index();

        let addr = cfg.listener.local_addr()?.to_string();
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel::<Event>();
        let chaos = Arc::new(Chaos {
            enabled: cfg.chaos,
            ..Default::default()
        });
        let accept = spawn_listener(cfg.listener, tx.clone(), stop.clone(), chaos.clone());
        let peers = Peers::new(cfg.id, &cfg.peers, stop.clone(), chaos.clone());
        let status = Arc::new(Status::default());
        status.applied.store(applied, Ordering::Relaxed);

        let mut server = Server {
            id: cfg.id,
            cfg_snapshot_threshold: cfg.snapshot_threshold,
            request_timeout_ticks: cfg.request_timeout_ticks,
            db_dir,
            db_options: cfg.db_options,
            db: Some(db),
            storage,
            node,
            peers,
            status: status.clone(),
            ticks: 0,
            next_req: 1,
            writes: HashMap::new(),
            reads: BTreeMap::new(),
            applied,
            was_leader: false,
            chaos,
        };
        let tick = cfg.tick;
        let id = cfg.id;
        let join = std::thread::Builder::new()
            .name(format!("rkv-{id}"))
            .spawn(move || server.run(rx, tick))?;
        Ok(ServerHandle {
            id,
            addr,
            status,
            tx,
            stop,
            join: Some(join),
            accept: Some(accept),
        })
    }

    fn db(&self) -> &Db {
        self.db.as_ref().expect("db open")
    }

    fn run(&mut self, rx: mpsc::Receiver<Event>, tick: Duration) {
        let mut next_tick = Instant::now() + tick;
        loop {
            let now = Instant::now();
            if now >= next_tick {
                self.node.tick();
                self.ticks += 1;
                next_tick += tick;
                if next_tick < now {
                    next_tick = now + tick; // fell behind; do not burst
                }
                self.expire();
            } else {
                let first = match rx.recv_timeout(next_tick - now) {
                    Ok(ev) => Some(ev),
                    Err(RecvTimeoutError::Disconnected) => break,
                    Err(RecvTimeoutError::Timeout) => None,
                };
                // Drain whatever else is queued so one persist + sync below
                // covers the whole batch instead of one fsync per message.
                let mut shutdown = false;
                let mut n = 0;
                let mut next = first;
                while let Some(ev) = next {
                    match ev {
                        Event::Raft(m) => {
                            self.node.step(m);
                        }
                        Event::Client(req, replier) => self.handle_client(req, replier),
                        Event::Shutdown => {
                            shutdown = true;
                            break;
                        }
                    }
                    n += 1;
                    next = if n < 1024 { rx.try_recv().ok() } else { None };
                }
                if shutdown {
                    break;
                }
            }
            let mut rounds = 0;
            while self.node.has_ready() && rounds < 4 {
                self.process_ready();
                rounds += 1;
            }
        }
        // Drop the engine cleanly (threads joined); the log is already synced.
        self.db.take();
    }

    fn handle_client(&mut self, req: Request, replier: Replier) {
        let id = req.id;
        if let RequestKind::Chaos {
            partition_from,
            disk_stall_ms,
        } = &req.kind
        {
            let body = if self.chaos.enabled {
                *self.chaos.partition.lock() = partition_from.iter().copied().collect();
                self.chaos
                    .disk_stall_ms
                    .store(*disk_stall_ms, Ordering::Relaxed);
                ResponseBody::Ok
            } else {
                ResponseBody::Error("chaos disabled".into())
            };
            replier.reply(&Response { id, body });
            return;
        }
        let bad_key = |k: &[u8]| k.is_empty() || k.starts_with(&META_PREFIX[..2]);
        match &req.kind {
            RequestKind::Put { key, .. }
            | RequestKind::Delete { key }
            | RequestKind::Get { key } => {
                if bad_key(key) {
                    replier.reply(&Response {
                        id,
                        body: ResponseBody::Error("invalid key".into()),
                    });
                    return;
                }
            }
            RequestKind::Scan { .. } | RequestKind::Chaos { .. } => {}
        }
        let is_write = matches!(
            req.kind,
            RequestKind::Put { .. } | RequestKind::Delete { .. }
        );
        if is_write && !self.node.is_leader() {
            replier.reply(&Response {
                id,
                body: ResponseBody::NotLeader(self.leader_hint()),
            });
            return;
        }
        if !is_write && self.node.soft_state().leader.is_none() {
            replier.reply(&Response {
                id,
                body: ResponseBody::NotLeader(None),
            });
            return;
        }
        let req_id = self.next_req;
        self.next_req += 1;
        let deadline = self.ticks + self.request_timeout_ticks;
        if is_write {
            let ops = match req.kind {
                RequestKind::Put { key, value } => vec![Op::Put { key, value }],
                RequestKind::Delete { key } => vec![Op::Delete { key }],
                _ => unreachable!(),
            };
            let cmd = Command {
                proposer: self.id,
                req_id,
                ops,
            };
            if !self.node.propose(cmd.encode()) {
                replier.reply(&Response {
                    id,
                    body: ResponseBody::NotLeader(self.leader_hint()),
                });
                return;
            }
            self.writes.insert(
                req_id,
                PendingWrite {
                    replier,
                    client_id: id,
                    deadline,
                },
            );
        } else {
            self.node.read_index(req_id.to_le_bytes().to_vec());
            self.reads.insert(
                req_id,
                PendingRead {
                    replier,
                    request: req,
                    deadline,
                    index: None,
                },
            );
        }
    }

    fn leader_hint(&self) -> Option<String> {
        self.node
            .soft_state()
            .leader
            .and_then(|l| self.peers.addr(l).cloned())
    }

    fn expire(&mut self) {
        let now = self.ticks;
        let expired: Vec<u64> = self
            .writes
            .iter()
            .filter(|(_, w)| w.deadline <= now)
            .map(|(k, _)| *k)
            .collect();
        for k in expired {
            let w = self.writes.remove(&k).unwrap();
            w.replier.reply(&Response {
                id: w.client_id,
                body: ResponseBody::Timeout,
            });
        }
        let expired: Vec<u64> = self
            .reads
            .iter()
            .filter(|(_, r)| r.deadline <= now)
            .map(|(k, _)| *k)
            .collect();
        for k in expired {
            let r = self.reads.remove(&k).unwrap();
            r.replier.reply(&Response {
                id: r.request.id,
                body: ResponseBody::Timeout,
            });
        }
    }

    fn process_ready(&mut self) {
        let rd = self.node.ready();

        // 1. Persist, in order: snapshot, entries, hard state; then sync.
        if let Some(snap) = &rd.snapshot {
            if let Err(e) = self.storage.apply_snapshot(snap.clone()) {
                eprintln!("rkv-{}: apply_snapshot: {e:?}", self.id);
            } else {
                self.restore_engine(snap.meta.index, &snap.data);
                self.status
                    .snapshots_installed
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        if let Err(e) = self.storage.append(&rd.entries) {
            eprintln!("rkv-{}: append: {e:?}", self.id);
        }
        if let Some(hs) = rd.hard_state {
            if let Err(e) = self.storage.set_hard_state(hs) {
                eprintln!("rkv-{}: hard state: {e:?}", self.id);
            }
            self.status.term.store(hs.term, Ordering::Relaxed);
        }
        let stall = self.chaos.disk_stall_ms.load(Ordering::Relaxed);
        if stall > 0 {
            std::thread::sleep(Duration::from_millis(stall));
        }
        if let Err(e) = self.storage.sync() {
            eprintln!("rkv-{}: sync: {e:?}", self.id);
        }

        // 2. Send.
        for m in &rd.messages {
            self.peers.send(m);
        }

        // 3. Role changes.
        if let Some(ss) = rd.soft_state {
            self.status.role.store(ss.role as u8, Ordering::Relaxed);
            self.status
                .leader
                .store(ss.leader.unwrap_or(0), Ordering::Relaxed);
            let is_leader = ss.role == Role::Leader;
            if self.was_leader && !is_leader {
                let hint = ss.leader.and_then(|l| self.peers.addr(l).cloned());
                for (_, w) in self.writes.drain() {
                    w.replier.reply(&Response {
                        id: w.client_id,
                        body: ResponseBody::NotLeader(hint.clone()),
                    });
                }
            }
            self.was_leader = is_leader;
        }

        // 4. Apply.
        if !rd.committed_entries.is_empty() {
            let mut last = self.applied;
            for e in &rd.committed_entries {
                match e.kind {
                    EntryKind::Normal if !e.data.is_empty() => {
                        if let Some(cmd) = Command::decode(&e.data) {
                            for op in &cmd.ops {
                                let r = match op {
                                    Op::Put { key, value } => self.db().put(key, value),
                                    Op::Delete { key } => self.db().delete(key),
                                };
                                if let Err(err) = r {
                                    eprintln!("rkv-{}: apply: {err}", self.id);
                                }
                            }
                            if cmd.proposer == self.id {
                                if let Some(w) = self.writes.remove(&cmd.req_id) {
                                    w.replier.reply(&Response {
                                        id: w.client_id,
                                        body: ResponseBody::Ok,
                                    });
                                }
                            }
                        }
                    }
                    EntryKind::ConfChange => {
                        if let Some(cc) = ConfChange::decode(&e.data) {
                            self.node.apply_conf_change(cc);
                        }
                    }
                    _ => {}
                }
                last = e.index;
            }
            if let Err(err) = self.db().put(META_APPLIED, &last.to_le_bytes()) {
                eprintln!("rkv-{}: applied marker: {err}", self.id);
            }
            self.applied = last;
            self.status.applied.store(last, Ordering::Relaxed);
        }

        // 5. Reads whose index is confirmed and applied.
        for ReadState { index, context } in &rd.read_states {
            if context.len() == 8 {
                let req_id = u64::from_le_bytes(context[..].try_into().unwrap());
                if let Some(r) = self.reads.get_mut(&req_id) {
                    r.index = Some(*index);
                }
            }
        }
        self.serve_reads();

        self.node.advance(rd);
        self.maybe_snapshot();
    }

    fn serve_reads(&mut self) {
        let ready: Vec<u64> = self
            .reads
            .iter()
            .filter(|(_, r)| r.index.is_some_and(|i| i <= self.applied))
            .map(|(k, _)| *k)
            .collect();
        for k in ready {
            let r = self.reads.remove(&k).unwrap();
            let body = match &r.request.kind {
                RequestKind::Get { key } => match self.db().get(key) {
                    Ok(v) => ResponseBody::Value(v),
                    Err(e) => ResponseBody::Error(e.to_string()),
                },
                RequestKind::Scan { start, end, limit } => {
                    let end_opt = if end.is_empty() {
                        None
                    } else {
                        Some(end.as_slice())
                    };
                    let start_opt = if start.is_empty() {
                        None
                    } else {
                        Some(start.as_slice())
                    };
                    match self.db().scan(start_opt, end_opt) {
                        Ok(it) => {
                            let mut out = Vec::new();
                            for kv in it {
                                match kv {
                                    Ok((k, v)) => {
                                        if k.starts_with(&META_PREFIX[..2]) {
                                            continue;
                                        }
                                        out.push((k, v));
                                        if out.len() as u64 >= *limit {
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        out.clear();
                                        r.replier.reply(&Response {
                                            id: r.request.id,
                                            body: ResponseBody::Error(e.to_string()),
                                        });
                                        break;
                                    }
                                }
                            }
                            ResponseBody::Kvs(out)
                        }
                        Err(e) => ResponseBody::Error(e.to_string()),
                    }
                }
                _ => ResponseBody::Error("not a read".into()),
            };
            r.replier.reply(&Response {
                id: r.request.id,
                body,
            });
        }
    }

    fn maybe_snapshot(&mut self) {
        let first = self.storage.first_index();
        if self.applied < first || self.applied - first + 1 < self.cfg_snapshot_threshold {
            return;
        }
        let kvs = match self.dump_engine() {
            Ok(k) => k,
            Err(e) => {
                eprintln!("rkv-{}: snapshot scan: {e}", self.id);
                return;
            }
        };
        let data = encode_kvs(&kvs);
        let conf = self.node.conf_state();
        if let Err(e) = self.storage.create_snapshot(self.applied, conf, data) {
            eprintln!("rkv-{}: create_snapshot: {e:?}", self.id);
            return;
        }
        if let Err(e) = self.storage.compact(self.applied) {
            eprintln!("rkv-{}: compact: {e:?}", self.id);
        }
        self.status.snapshots_taken.fetch_add(1, Ordering::Relaxed);
    }

    fn dump_engine(&self) -> crate::Result<Vec<KvPair>> {
        let mut out = Vec::new();
        for kv in self.db().scan(None, None)? {
            let (k, v) = kv?;
            if k.starts_with(&META_PREFIX[..2]) {
                continue;
            }
            out.push((k, v));
        }
        Ok(out)
    }

    /// Replace the engine's contents with a snapshot received from the leader.
    fn restore_engine(&mut self, index: u64, data: &[u8]) {
        let kvs = match decode_kvs(data) {
            Some(k) => k,
            None => {
                eprintln!("rkv-{}: snapshot payload undecodable", self.id);
                return;
            }
        };
        self.db.take();
        let _ = std::fs::remove_dir_all(&self.db_dir);
        let db = match Db::open(&self.db_dir, self.db_options.clone()) {
            Ok(d) => d,
            Err(e) => panic!("rkv-{}: reopen engine after snapshot: {e}", self.id),
        };
        for (k, v) in &kvs {
            if let Err(e) = db.put(k, v) {
                eprintln!("rkv-{}: restore put: {e}", self.id);
            }
        }
        if let Err(e) = db.put(META_APPLIED, &index.to_le_bytes()) {
            eprintln!("rkv-{}: restore marker: {e}", self.id);
        }
        self.db = Some(db);
        self.applied = index;
        self.status.applied.store(index, Ordering::Relaxed);
        // Nothing we proposed can still be pending on a node that needed a
        // snapshot; drop stale waiters rather than answer them wrongly.
        for (_, w) in self.writes.drain() {
            w.replier.reply(&Response {
                id: w.client_id,
                body: ResponseBody::Timeout,
            });
        }
    }
}
