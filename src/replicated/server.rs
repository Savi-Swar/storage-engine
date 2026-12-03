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
use super::shard::shard_addr;
use super::transport::{spawn_listener, Chaos, Event, Peers, Replier};
use super::KvPair;
use crate::coding::{get_varint, put_varint};
use crate::db::{Db, Options};
use crate::raft::codec::{get_bytes, put_bytes};
use crate::raft::{
    ConfChange, ConfState, Config, EntryKind, FileStorage, NodeId, RawNode, ReadState, Role,
    Snapshot, SnapshotMeta, Storage,
};
use crate::version::Bounds;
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
/// Shards split off from this one: `(id, start, end)*`, so a stale client
/// can be pointed at the owner of a key this shard no longer serves.
const META_CHILDREN: &[u8] = b"\x00\x00rkv/children";
/// Only ever inside a snapshot payload: the shard's bounds at that point.
const META_BOUNDS: &[u8] = b"\x00\x00rkv/bounds";
/// Snapshot payload of a shard that was just split off: the real payload
/// is produced from the engine when a replica actually needs it.
const PLACEHOLDER: &[u8] = b"\x00rkv-placeholder";

/// A shard that split off from this server's shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildShard {
    pub id: u64,
    pub start: Vec<u8>,
    pub end: Vec<u8>,
}

fn encode_children(c: &[ChildShard]) -> Vec<u8> {
    let mut b = Vec::new();
    for ch in c {
        put_varint(&mut b, ch.id);
        put_bytes(&mut b, &ch.start);
        put_bytes(&mut b, &ch.end);
    }
    b
}

fn decode_children(b: &[u8]) -> Vec<ChildShard> {
    let mut out = Vec::new();
    let mut p = 0;
    while p < b.len() {
        let (Some(id), Some(start), Some(end)) = (
            get_varint(b, &mut p),
            get_bytes(b, &mut p),
            get_bytes(b, &mut p),
        ) else {
            break;
        };
        out.push(ChildShard {
            id,
            start: start.to_vec(),
            end: end.to_vec(),
        });
    }
    out
}

/// Sent to the hosting node when this shard split: start a server for
/// `shard` on `dir` (its engine and log are ready).
#[derive(Clone, Debug)]
pub struct SplitEvent {
    pub shard: u64,
    pub dir: PathBuf,
}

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
    /// Which shard this server serves (0 for an unsharded group).
    pub shard: u64,
    /// Every node's base address; node `n`'s replica of shard `s` listens
    /// on `base_port + s`. Defaults to `peers` (right for shard 0).
    pub bases: BTreeMap<NodeId, String>,
    /// Directory that holds `shard-<id>` subdirectories. `None` disables
    /// splitting.
    pub shard_root: Option<PathBuf>,
    /// Where to announce shards split off from this one.
    pub on_split: Option<Sender<SplitEvent>>,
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
            peers: peers.clone(),
            tick: Duration::from_millis(10),
            election_tick: 15,
            heartbeat_tick: 1,
            snapshot_threshold: 10_000,
            sync: true,
            db_options: Options::default(),
            request_timeout_ticks: 500,
            chaos: false,
            shard: 0,
            bases: peers,
            shard_root: None,
            on_split: None,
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
    shard: u64,
    bases: BTreeMap<NodeId, String>,
    shard_root: Option<PathBuf>,
    on_split: Option<Sender<SplitEvent>>,
    children: Vec<ChildShard>,
}

impl Server {
    /// Open storage, start network threads and the server loop.
    pub fn start(cfg: ServerConfig) -> crate::Result<ServerHandle> {
        std::fs::create_dir_all(&cfg.dir)?;
        let db_dir = cfg.dir.join("db");
        let mut db_options = cfg.db_options.clone();
        db_options.bounds_exempt_prefix = Some(META_PREFIX[..2].to_vec());
        let db = Db::open(&db_dir, db_options.clone())?;
        let children = db
            .get(META_CHILDREN)?
            .map(|v| decode_children(&v))
            .unwrap_or_default();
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
        let accept = spawn_listener(
            cfg.listener,
            tx.clone(),
            stop.clone(),
            chaos.clone(),
            cfg.shard,
        );
        let peers = Peers::new(cfg.id, &cfg.peers, stop.clone(), chaos.clone(), cfg.shard);
        let status = Arc::new(Status::default());
        status.applied.store(applied, Ordering::Relaxed);

        let mut server = Server {
            id: cfg.id,
            cfg_snapshot_threshold: cfg.snapshot_threshold,
            request_timeout_ticks: cfg.request_timeout_ticks,
            db_dir,
            db_options,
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
            shard: cfg.shard,
            bases: cfg.bases,
            shard_root: cfg.shard_root,
            on_split: cfg.on_split,
            children,
        };
        // Children that exist on disk but whose server never started (a
        // crash between the split and the hosting node noticing).
        for c in server.children.clone() {
            server.announce_child(c.id);
        }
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
        let bounds = self.db().bounds();
        let reject = |body: ResponseBody| replier.reply(&Response { id, body });
        match &req.kind {
            RequestKind::Put { key, .. }
            | RequestKind::Delete { key }
            | RequestKind::Get { key } => {
                if bad_key(key) {
                    reject(ResponseBody::Error("invalid key".into()));
                    return;
                }
                if !bounds.contains(key) {
                    reject(self.wrong_shard(key, &bounds));
                    return;
                }
            }
            RequestKind::Scan { start, end, .. } => {
                if !bounds.contains(start) {
                    reject(self.wrong_shard(start, &bounds));
                    return;
                }
                // A scan that runs past this shard's end would be clipped
                // silently; tell the client where the rest lives instead.
                if !bounds.end.is_empty() && (end.is_empty() || end > &bounds.end) {
                    reject(self.wrong_shard(&bounds.end, &bounds));
                    return;
                }
            }
            RequestKind::Split { at, new_shard } => {
                if bad_key(at) {
                    reject(ResponseBody::Error("invalid split key".into()));
                    return;
                }
                if self.shard_root.is_none() {
                    reject(ResponseBody::Error("sharding disabled on this node".into()));
                    return;
                }
                if !bounds.contains(at) {
                    reject(self.wrong_shard(at, &bounds));
                    return;
                }
                if at == &bounds.start {
                    reject(ResponseBody::Error("split key equals shard start".into()));
                    return;
                }
                if *new_shard == self.shard || self.children.iter().any(|c| c.id == *new_shard) {
                    reject(ResponseBody::Error("shard id already in use".into()));
                    return;
                }
            }
            RequestKind::Chaos { .. } => {}
        }
        let is_write = matches!(
            req.kind,
            RequestKind::Put { .. } | RequestKind::Delete { .. } | RequestKind::Split { .. }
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
                RequestKind::Split { at, new_shard } => vec![Op::Split { at, new_shard }],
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

    fn shard_addrs(&self, shard: u64) -> Vec<String> {
        self.bases
            .values()
            .filter_map(|b| shard_addr(b, shard))
            .collect()
    }

    /// `key` is outside `bounds`: name the shard that owns it if a split
    /// from here produced it, else describe this shard so the client can
    /// correct its map.
    fn wrong_shard(&self, key: &[u8], bounds: &Bounds) -> ResponseBody {
        if !bounds.end.is_empty() && key >= bounds.end.as_slice() {
            if let Some(c) = self
                .children
                .iter()
                .filter(|c| c.start.as_slice() <= key)
                .max_by(|a, b| a.start.cmp(&b.start))
            {
                return ResponseBody::WrongShard {
                    shard: c.id,
                    start: c.start.clone(),
                    end: c.end.clone(),
                    addrs: self.shard_addrs(c.id),
                };
            }
        }
        ResponseBody::WrongShard {
            shard: self.shard,
            start: bounds.start.clone(),
            end: bounds.end.clone(),
            addrs: self.shard_addrs(self.shard),
        }
    }

    fn child_dir(&self, shard: u64) -> Option<PathBuf> {
        self.shard_root
            .as_ref()
            .map(|r| r.join(format!("shard-{shard}")))
    }

    fn announce_child(&self, shard: u64) {
        if let (Some(tx), Some(dir)) = (&self.on_split, self.child_dir(shard)) {
            if dir.exists() {
                let _ = tx.send(SplitEvent { shard, dir });
            }
        }
    }

    fn remember_child(&mut self, c: ChildShard) -> crate::Result<()> {
        if self.children.iter().any(|x| x.id == c.id) {
            return Ok(());
        }
        self.children.push(c);
        self.db()
            .put(META_CHILDREN, &encode_children(&self.children))
    }

    /// Apply `Split{at, new_shard}` at this log position. Idempotent and
    /// crash-safe: the child is built under `shard-<id>.tmp` and renamed
    /// once its engine and log are complete, and this shard's own bounds
    /// (in its MANIFEST) say whether the engine-level split already ran.
    fn apply_split(&mut self, at: &[u8], new_shard: u64) -> crate::Result<()> {
        let Some(new_dir) = self.child_dir(new_shard) else {
            return Err(crate::Error::InvalidArgument(
                "sharding disabled on this node".into(),
            ));
        };
        let tmp = new_dir.with_extension("tmp");
        let bounds = self.db().bounds();
        let child_end = self
            .children
            .iter()
            .find(|c| c.id == new_shard)
            .map(|c| c.end.clone())
            .unwrap_or_else(|| bounds.end.clone());
        if bounds.contains(at) && at != bounds.start.as_slice() {
            // Not split yet (a half-built child from a crash is discarded).
            let _ = std::fs::remove_dir_all(&tmp);
            self.db().split(at, &tmp.join("db"))?;
        }
        if tmp.exists() {
            // The child's engine holds a copy of this shard's markers: reset
            // them, then give its log a snapshot at index 1 so that a
            // replica joining with an empty engine is sent the real state.
            let conf = self.node.conf_state();
            {
                let cdb = Db::open(tmp.join("db"), self.db_options.clone())?;
                cdb.put(META_APPLIED, &1u64.to_le_bytes())?;
                cdb.delete(META_CHILDREN)?;
            }
            let st = FileStorage::open(&tmp.join("raft"), conf.clone(), true)
                .map_err(|e| crate::Error::Corruption(format!("child log: {e:?}")))?;
            st.apply_snapshot(Snapshot {
                meta: SnapshotMeta {
                    index: 1,
                    term: 1,
                    conf,
                },
                data: PLACEHOLDER.to_vec(),
            })
            .map_err(|e| crate::Error::Corruption(format!("child snapshot: {e:?}")))?;
            st.sync()
                .map_err(|e| crate::Error::Corruption(format!("child sync: {e:?}")))?;
            drop(st);
            std::fs::rename(&tmp, &new_dir)?;
        }
        self.remember_child(ChildShard {
            id: new_shard,
            start: at.to_vec(),
            end: child_end,
        })?;
        self.announce_child(new_shard);
        Ok(())
    }

    /// Build a real snapshot from the engine, replacing the split placeholder.
    fn materialise_snapshot(&mut self) -> Option<Snapshot> {
        let kvs = match self.dump_engine() {
            Ok(k) => k,
            Err(e) => {
                eprintln!("rkv-{}: snapshot scan: {e}", self.id);
                return None;
            }
        };
        let data = encode_kvs(&kvs);
        let conf = self.node.conf_state();
        let cur = self.storage.snapshot().ok()?;
        if self.applied <= cur.meta.index {
            return self.storage.set_snapshot_data(data).ok();
        }
        let snap = self
            .storage
            .create_snapshot(self.applied, conf, data)
            .ok()?;
        if let Err(e) = self.storage.compact(self.applied) {
            eprintln!("rkv-{}: compact: {e:?}", self.id);
        }
        Some(snap)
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
        let mut rd = self.node.ready();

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

        // 2. Send. A snapshot that is still the split placeholder is
        // replaced by one built from the engine right now.
        let mut messages = std::mem::take(&mut rd.messages);
        for m in &mut messages {
            if m.snapshot.as_ref().is_some_and(|s| s.data == PLACEHOLDER) {
                match self.materialise_snapshot() {
                    Some(s) => m.snapshot = Some(s),
                    None => continue,
                }
            }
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
                                    Op::Split { at, new_shard } => self.apply_split(at, *new_shard),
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

    /// Everything a replica needs to rebuild this shard: the user keys in
    /// bounds, the children list and the bounds themselves.
    fn dump_engine(&self) -> crate::Result<Vec<KvPair>> {
        let mut out = Vec::new();
        let b = self.db().bounds();
        let mut bv = Vec::new();
        put_bytes(&mut bv, &b.start);
        put_bytes(&mut bv, &b.end);
        out.push((META_BOUNDS.to_vec(), bv));
        if !self.children.is_empty() {
            out.push((META_CHILDREN.to_vec(), encode_children(&self.children)));
        }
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
        let mut children = Vec::new();
        for (k, v) in &kvs {
            if k == META_BOUNDS {
                let mut p = 0;
                if let (Some(s), Some(e)) = (get_bytes(v, &mut p), get_bytes(v, &mut p)) {
                    let b = Bounds {
                        start: s.to_vec(),
                        end: e.to_vec(),
                    };
                    if let Err(e) = db.set_bounds(b) {
                        eprintln!("rkv-{}: restore bounds: {e}", self.id);
                    }
                }
                continue;
            }
            if k == META_CHILDREN {
                children = decode_children(v);
            }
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
        // Splits this replica never applied: create each child empty, with
        // a fresh log, so the child's leader sends it a snapshot.
        for c in &children {
            if let Some(dir) = self.child_dir(c.id) {
                if !dir.exists() {
                    if let Err(e) = self.bootstrap_empty_child(c, &dir) {
                        eprintln!("rkv-{}: bootstrap child {}: {e}", self.id, c.id);
                    }
                }
            }
            self.announce_child(c.id);
        }
        self.children = children;
        // Nothing we proposed can still be pending on a node that needed a
        // snapshot; drop stale waiters rather than answer them wrongly.
        for (_, w) in self.writes.drain() {
            w.replier.reply(&Response {
                id: w.client_id,
                body: ResponseBody::Timeout,
            });
        }
    }

    fn bootstrap_empty_child(&self, c: &ChildShard, dir: &std::path::Path) -> crate::Result<()> {
        let tmp = dir.with_extension("tmp");
        let _ = std::fs::remove_dir_all(&tmp);
        {
            let cdb = Db::open(tmp.join("db"), self.db_options.clone())?;
            cdb.set_bounds(Bounds {
                start: c.start.clone(),
                end: c.end.clone(),
            })?;
            cdb.put(META_APPLIED, &0u64.to_le_bytes())?;
        }
        std::fs::rename(&tmp, dir)?;
        Ok(())
    }
}
