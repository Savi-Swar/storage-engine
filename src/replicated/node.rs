//! A node hosts one [`Server`] per shard it replicates. Shard `s` of node
//! `n` listens on `base_port(n) + s`, stores under `<dir>/shard-<s>`, and
//! when it applies a `Split` the node starts a server for the new shard.
//! On start the node reopens every `shard-*` directory it finds (a fresh
//! node starts shard 0 over the whole key space).

use super::server::{Server, ServerConfig, ServerHandle, SplitEvent, Status};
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
        }
    }
}

pub struct Node {
    pub id: NodeId,
    shards: Arc<Mutex<BTreeMap<u64, ServerHandle>>>,
    tx: Sender<Option<SplitEvent>>,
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
        let mut ids = shards_on_disk(&cfg.dir)?;
        if ids.is_empty() {
            std::fs::create_dir_all(cfg.dir.join("shard-0"))?;
            ids.push(0);
        }
        let (tx, rx) = mpsc::channel::<Option<SplitEvent>>();
        let shards = Arc::new(Mutex::new(BTreeMap::new()));
        for id in ids {
            let h = start_shard(&cfg, id, tx.clone())?;
            shards.lock().insert(id, h);
        }
        let spawner = {
            let cfg = cfg.clone();
            let shards = shards.clone();
            let tx = tx.clone();
            std::thread::Builder::new()
                .name(format!("rkv-node-{}", cfg.id))
                .spawn(move || {
                    while let Ok(Some(ev)) = rx.recv() {
                        if shards.lock().contains_key(&ev.shard) {
                            continue;
                        }
                        match start_shard(&cfg, ev.shard, tx.clone()) {
                            Ok(h) => {
                                shards.lock().insert(ev.shard, h);
                            }
                            Err(e) => {
                                eprintln!("rkv node {}: start shard {}: {e}", cfg.id, ev.shard)
                            }
                        }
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

    /// Stop every shard server. Durable state is on disk.
    pub fn stop(mut self) {
        self.shutdown();
    }

    fn shutdown(&mut self) {
        let _ = self.tx.send(None);
        if let Some(j) = self.spawner.take() {
            let _ = j.join();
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

fn start_shard(
    cfg: &NodeConfig,
    shard: u64,
    tx: Sender<Option<SplitEvent>>,
) -> crate::Result<ServerHandle> {
    let peers: BTreeMap<NodeId, String> = cfg
        .nodes
        .iter()
        .filter_map(|(id, base)| shard_addr(base, shard).map(|a| (*id, a)))
        .collect();
    let addr = peers
        .get(&cfg.id)
        .ok_or_else(|| crate::Error::InvalidArgument("node id not in node list".into()))?
        .clone();
    // The port may still be in TIME_WAIT right after a restart.
    let deadline = Instant::now() + Duration::from_secs(5);
    let listener = loop {
        match TcpListener::bind(&addr) {
            Ok(l) => break l,
            Err(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(e) => return Err(e.into()),
        }
    };
    let (split_tx, split_rx) = mpsc::channel::<SplitEvent>();
    // Forward split announcements into the node's channel.
    std::thread::spawn(move || {
        while let Ok(ev) = split_rx.recv() {
            if tx.send(Some(ev)).is_err() {
                break;
            }
        }
    });
    let mut sc = ServerConfig::new(
        cfg.id,
        cfg.dir.join(format!("shard-{shard}")),
        listener,
        peers,
    );
    sc.tick = cfg.tick;
    sc.election_tick = cfg.election_tick;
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
    Server::start(sc)
}
