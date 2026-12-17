//! A node hosts one [`Server`] per shard it replicates. Shard `s` of node
//! `n` listens on `base_port(n) + s`, stores under `<dir>/shard-<s>`, and
//! when it applies a `Split` the node starts a server for the new shard.
//! On start the node reopens every `shard-*` directory it finds. A fresh
//! node either forms shard 0 over the whole key space with the other
//! configured nodes, or (`join`) starts shard 0 empty and waits to be
//! added. Admin requests make it host an empty replica of any shard (so a
//! leader can add it as a learner) and retire a replica that was removed.

use super::server::{Listener, NodeEvent, Server, ServerConfig, ServerHandle, Status};
use super::shard::shard_addr;
use crate::db::Options;
use crate::raft::NodeId;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Sender};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

#[derive(Clone)]
pub struct NodeConfig {
    pub id: NodeId,
    pub dir: PathBuf,
    /// Every node's base address, this node included.
    pub nodes: BTreeMap<NodeId, String>,
    pub tick: Duration,
    pub election_tick: usize,
    pub heartbeat_tick: usize,
    pub snapshot_threshold: u64,
    pub sync: bool,
    pub chaos: bool,
    pub db_options: Options,
    pub request_timeout_ticks: u64,
    /// Join an existing cluster instead of forming one (fresh nodes only).
    pub join: bool,
    /// Per-shard trace ring size in MiB (0: none); see [`super::trace`].
    pub trace_mb: u64,
    /// Raft check-quorum (a leader that cannot reach a quorum steps down).
    /// On by default; off only in fault tests (`rkv server
    /// --no-check-quorum`), never in production: read safety must not
    /// depend on it, but without it a cut-off leader keeps taking requests
    /// it cannot serve.
    pub check_quorum: bool,
    /// See [`super::ServerConfig::cluster_id`].
    pub cluster_id: u64,
}

impl NodeConfig {
    pub fn new(id: NodeId, dir: PathBuf, nodes: BTreeMap<NodeId, String>) -> NodeConfig {
        NodeConfig {
            id,
            dir,
            nodes,
            tick: Duration::from_millis(10),
            election_tick: 15,
            heartbeat_tick: 1,
            snapshot_threshold: 10_000,
            sync: true,
            chaos: false,
            db_options: Options::default(),
            request_timeout_ticks: 500,
            join: false,
            trace_mb: 0,
            check_quorum: true,
            cluster_id: 0,
        }
    }
}

pub struct Node {
    pub id: NodeId,
    shards: Arc<Mutex<BTreeMap<u64, ServerHandle>>>,
    tx: Sender<Option<NodeEvent>>,
    spawner: Option<JoinHandle<()>>,
}

/// Shard ids found as `shard-<id>` directories under `dir`.
pub fn shards_on_disk(dir: &Path) -> std::io::Result<Vec<u64>> {
    let mut out = Vec::new();
    if !dir.exists() {
        return Ok(out);
    }
    for e in std::fs::read_dir(dir)? {
        let e = e?;
        let name = e.file_name();
        let Some(rest) = name.to_str().and_then(|n| n.strip_prefix("shard-")) else {
            continue;
        };
        if let Ok(id) = rest.parse::<u64>() {
            if e.path().is_dir() {
                out.push(id);
            }
        }
    }
    out.sort_unstable();
    Ok(out)
}

impl Node {
    pub fn start(cfg: NodeConfig) -> crate::Result<Node> {
        std::fs::create_dir_all(&cfg.dir)?;
        clear_retired(&cfg.dir);
        let mut ids = shards_on_disk(&cfg.dir)?;
        let mut join_first = false;
        if ids.is_empty() {
            std::fs::create_dir_all(cfg.dir.join("shard-0"))?;
            ids.push(0);
            join_first = cfg.join;
        }
        let (tx, rx) = mpsc::channel::<Option<NodeEvent>>();
        let shards = Arc::new(Mutex::new(BTreeMap::new()));
        for id in ids {
            let h = start_shard(&cfg, id, tx.clone(), join_first)?;
            shards.lock().insert(id, h);
        }
        let spawner = {
            let cfg = cfg.clone();
            let shards = shards.clone();
            let tx = tx.clone();
            super::rt::spawn(format!("rkv-node-{}", cfg.id), move || {
                while let Ok(Some(ev)) = super::rt::recv(&rx) {
                    handle_event(&cfg, &shards, &tx, ev);
                }
            })?
        };
        Ok(Node {
            id: cfg.id,
            shards,
            tx,
            spawner: Some(spawner),
        })
    }

    pub fn shards(&self) -> Vec<u64> {
        self.shards.lock().keys().copied().collect()
    }

    pub fn status(&self, shard: u64) -> Option<Arc<Status>> {
        self.shards.lock().get(&shard).map(|h| h.status.clone())
    }

    /// [`ServerHandle::hold_apply`] on this node's replica of `shard`
    /// (false: no such replica, or chaos is off).
    pub fn hold_apply(&self, shard: u64, on: bool) -> bool {
        self.shards
            .lock()
            .get(&shard)
            .is_some_and(|h| h.hold_apply(on))
    }

    /// Stop every shard server. Durable state is on disk.
    pub fn stop(mut self) {
        self.shutdown();
    }

    fn shutdown(&mut self) {
        let _ = self.tx.send(None);
        if let Some(j) = self.spawner.take() {
            let _ = super::rt::join(j);
        }
        let handles: Vec<ServerHandle> = {
            let mut s = self.shards.lock();
            std::mem::take(&mut *s).into_values().collect()
        };
        for h in handles {
            h.stop();
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.shutdown();
    }
}

type Shards = Arc<Mutex<BTreeMap<u64, ServerHandle>>>;

fn handle_event(cfg: &NodeConfig, shards: &Shards, tx: &Sender<Option<NodeEvent>>, ev: NodeEvent) {
    match ev {
        NodeEvent::Child { shard, .. } => {
            if shards.lock().contains_key(&shard) {
                return;
            }
            match start_shard(cfg, shard, tx.clone(), false) {
                Ok(h) => {
                    shards.lock().insert(shard, h);
                }
                Err(e) => eprintln!("rkv node {}: start shard {shard}: {e}", cfg.id),
            }
        }
        NodeEvent::Host { shard } => {
            if shards.lock().contains_key(&shard) {
                return;
            }
            let dir = cfg.dir.join(format!("shard-{shard}"));
            if let Err(e) = std::fs::create_dir_all(&dir) {
                eprintln!("rkv node {}: host shard {shard}: {e}", cfg.id);
                return;
            }
            match start_shard(cfg, shard, tx.clone(), true) {
                Ok(h) => {
                    shards.lock().insert(shard, h);
                }
                Err(e) => eprintln!("rkv node {}: host shard {shard}: {e}", cfg.id),
            }
        }
        NodeEvent::Retired { shard } => {
            let h = shards.lock().remove(&shard);
            if let Some(h) = h {
                h.stop();
            }
            // Rename first so a crash mid-delete never leaves a shard dir
            // that would be reopened as a member.
            let dir = cfg.dir.join(format!("shard-{shard}"));
            let gone = cfg.dir.join(format!("retired-{shard}-{}", unique()));
            if std::fs::rename(&dir, &gone).is_ok() {
                let _ = std::fs::remove_dir_all(&gone);
            }
            // Shard 0's port is the node's admin address: keep an empty,
            // non-member replica there.
            if shard == 0 {
                let _ = std::fs::create_dir_all(&dir);
                match start_shard(cfg, 0, tx.clone(), true) {
                    Ok(h) => {
                        shards.lock().insert(0, h);
                    }
                    Err(e) => eprintln!("rkv node {}: restart shard 0: {e}", cfg.id),
                }
            }
        }
    }
}

fn unique() -> u128 {
    super::rt::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

/// Remove leftovers of retirements interrupted by a crash.
fn clear_retired(dir: &Path) {
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            if e.file_name().to_string_lossy().starts_with("retired-") {
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
    }
}

fn start_shard(
    cfg: &NodeConfig,
    shard: u64,
    tx: Sender<Option<NodeEvent>>,
    join: bool,
) -> crate::Result<ServerHandle> {
    // A shard other than 0 with no raft log yet is an empty child replica
    // waiting for its leader's snapshot: it must not assume the node-wide
    // peer list as its membership. Only shard 0 bootstraps from the list.
    let log = cfg
        .dir
        .join(format!("shard-{shard}"))
        .join("raft")
        .join(crate::raft::file_storage::LOG_NAME);
    let join = join || (shard != 0 && !log.exists());
    let peers: BTreeMap<NodeId, String> = cfg
        .nodes
        .iter()
        .filter_map(|(id, base)| shard_addr(base, shard).map(|a| (*id, a)))
        .collect();
    let addr = peers
        .get(&cfg.id)
        .ok_or_else(|| crate::Error::InvalidArgument("node id not in node list".into()))?
        .clone();
    let listener = if super::rt::simulated() {
        Listener::Simulated(addr.clone())
    } else {
        // The port may still be in TIME_WAIT right after a restart.
        let deadline = Instant::now() + Duration::from_secs(5); // rt-ok: TCP only
        loop {
            match TcpListener::bind(&addr) {
                Ok(l) => break Listener::Tcp(l),
                // rt-ok: TCP only
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20)); // rt-ok: TCP only
                }
                Err(e) => return Err(e.into()),
            }
        }
    };
    let (split_tx, split_rx) = mpsc::channel::<NodeEvent>();
    // Forward split announcements into the node's channel.
    super::rt::spawn(format!("rkv-split-{}-{shard}", cfg.id), move || {
        while let Ok(ev) = super::rt::recv(&split_rx) {
            if tx.send(Some(ev)).is_err() {
                break;
            }
        }
    })?;
    let mut sc = ServerConfig::new(
        cfg.id,
        cfg.dir.join(format!("shard-{shard}")),
        listener,
        peers,
    );
    sc.tick = cfg.tick;
    sc.election_tick = cfg.election_tick;
    sc.check_quorum = cfg.check_quorum;
    sc.heartbeat_tick = cfg.heartbeat_tick;
    sc.snapshot_threshold = cfg.snapshot_threshold;
    sc.sync = cfg.sync;
    sc.chaos = cfg.chaos;
    sc.db_options = cfg.db_options.clone();
    sc.request_timeout_ticks = cfg.request_timeout_ticks;
    sc.shard = shard;
    sc.bases = cfg.nodes.clone();
    sc.shard_root = Some(cfg.dir.clone());
    sc.on_split = Some(split_tx);
    sc.join = join;
    sc.trace_mb = cfg.trace_mb;
    sc.cluster_id = cfg.cluster_id;
    Server::start(sc)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_retired_directory_name_uses_wall_clock_nanoseconds() {
        let ns = 1_767_225_600_123_456_789i64;
        let u = super::super::rt::WallClock::run(ns, |_| super::unique());
        assert_eq!(u, ns as u128);
        // Before the epoch the read fails, and the name falls back to 0.
        let u = super::super::rt::WallClock::run(-1, |_| super::unique());
        assert_eq!(u, 0);
    }
}
