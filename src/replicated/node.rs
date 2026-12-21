//! A node hosts one [`Server`] per shard it replicates. Shard `s` of node
//! `n` listens on `base_port(n) + s`, stores under `<dir>/shard-<s>`, and
//! when it applies a `Split` the node starts a server for the new shard.
//! On start the node reopens every `shard-*` directory it finds. A fresh
//! node either forms shard 0 over the whole key space with the other
//! configured nodes, or (`join`) starts shard 0 empty and waits to be
//! added. Admin requests make it host an empty replica of any shard (so a
//! leader can add it as a learner) and retire a replica that was removed.
//! A shard's leader asks it to found a replica of a shard that lists it as
//! a voter but that it does not host (it missed the split, and the parent
//! is gone); it does so only if a majority of that leader's voters confirm
//! the leader and the membership, and never for a shard it once retired
//! (a tombstone, `tombstone-<id>` in its directory).

use super::command::{RequestKind, Response, ResponseBody, StatusInfo};
use super::server::{Listener, NodeEvent, Server, ServerConfig, ServerHandle, Status, SHARD_DIRS};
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
            let h = start_shard(&cfg, id, tx.clone(), join_first, 0)?;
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

    /// [`ServerHandle::hold_raft_in`] on this node's replica of `shard`
    /// (false: no such replica, or chaos is off).
    pub fn hold_raft_in(&self, shard: u64, on: bool) -> bool {
        self.shards
            .lock()
            .get(&shard)
            .is_some_and(|h| h.hold_raft_in(on))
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
            match start_shard(cfg, shard, tx.clone(), false, 0) {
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
            match start_shard(cfg, shard, tx.clone(), true, 0) {
                Ok(h) => {
                    shards.lock().insert(shard, h);
                }
                Err(e) => eprintln!("rkv node {}: host shard {shard}: {e}", cfg.id),
            }
        }
        NodeEvent::Found {
            shard,
            term,
            id,
            replier,
            confirmed,
        } => {
            if shards.lock().contains_key(&shard) {
                replier.reply(&Response {
                    id,
                    body: ResponseBody::Ok,
                });
                return;
            }
            if let Some(why) = tombstoned(cfg, shard) {
                replier.reply(&Response {
                    id,
                    body: ResponseBody::Error(format!(
                        "node {}: not founding shard {shard}: {why}",
                        cfg.id
                    )),
                });
                return;
            }
            if confirmed {
                // `term` is the term floor here: see `confirm_voter`.
                let body = found(cfg, shards, tx, shard, term);
                replier.reply(&Response { id, body });
                return;
            }
            // The check asks other nodes: off this thread, which starts
            // and stops every shard server. A confirmed request comes back
            // here, so that only this thread starts servers.
            let (node, tx2) = (cfg.clone(), tx.clone());
            let spawned = super::rt::spawn(format!("rkv-found-{}-{shard}", cfg.id), move || {
                let why = match confirm_voter(&node, shard, term) {
                    Ok(floor) => {
                        let ev = NodeEvent::Found {
                            shard,
                            term: floor,
                            id,
                            replier: replier.clone(),
                            confirmed: true,
                        };
                        if tx2.send(Some(ev)).is_ok() {
                            return;
                        }
                        "the node is stopping".to_string()
                    }
                    Err(why) => why,
                };
                replier.reply(&Response {
                    id,
                    body: ResponseBody::Error(format!(
                        "node {}: not founding shard {shard}: {why}",
                        node.id
                    )),
                });
            });
            if let Err(e) = spawned {
                eprintln!("rkv node {}: found shard {shard}: {e}", cfg.id);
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
                match start_shard(cfg, 0, tx.clone(), true, 0) {
                    Ok(h) => {
                        shards.lock().insert(0, h);
                    }
                    Err(e) => eprintln!("rkv node {}: restart shard 0: {e}", cfg.id),
                }
            }
        }
    }
}

/// Whether `shard`'s group, as a majority of its voters sees it, lists
/// this node as a voter under a leader at exactly `term`. On success,
/// the highest term any replica reported: the founded replica's term
/// floor (no leader of an earlier term can give it state).
///
/// The node holds no shard map, and the group's own membership is newer
/// than any map's (an admin writes the map after the change), so the
/// group is asked by `Status`: its replicas on the other nodes this node
/// knows, and every member those replicas' descriptors name.
///
/// A leader's word alone is not enough: a leader deposed while it could
/// not hear its group still reports itself leader at its old term, and a
/// replica founded on its word would hand it a quorum of its stale
/// configuration. So the request is refused if any replica reports a term
/// above the request's, and otherwise needs a caught-up, unfrozen leader
/// at exactly `term` that lists this node as a voter, confirmed by a
/// majority of the voters it lists (itself included, this node excluded:
/// this node has no replica to vote with), each reporting that leader, that
/// term, this node as a voter, and no freeze. In a group of three the
/// node needs both other voters to answer.
fn confirm_voter(cfg: &NodeConfig, shard: u64, term: u64) -> Result<u64, String> {
    let ask = |addr: &str, kind: RequestKind| {
        let mut c = super::Client::new(vec![addr.to_string()]);
        c.timeout = Duration::from_secs(2);
        c.rpc_timeout = Duration::from_secs(2);
        c.cluster = cfg.cluster_id;
        c.call(kind)
    };
    let mine = cfg.nodes.get(&cfg.id).and_then(|b| shard_addr(b, shard));
    let mut addrs: Vec<String> = cfg
        .nodes
        .iter()
        .filter(|(n, _)| **n != cfg.id)
        .filter_map(|(_, b)| shard_addr(b, shard))
        .collect();
    // A member that joined after this node started is not in its node
    // list (a move's destination, which the move makes leader): every
    // replica's own descriptor names the addresses of all of them.
    for a in addrs.clone() {
        if let Ok(ResponseBody::WrongShard {
            shard: s,
            addrs: more,
            ..
        }) = ask(&a, RequestKind::Describe)
        {
            if s == shard {
                for m in more {
                    if Some(&m) != mine.as_ref() && !addrs.contains(&m) {
                        addrs.push(m);
                    }
                }
            }
        }
    }
    let mut answers: BTreeMap<NodeId, StatusInfo> = BTreeMap::new();
    for addr in &addrs {
        if let Ok(ResponseBody::Status(s)) = ask(addr, RequestKind::Status) {
            if s.shard == shard && s.id != cfg.id {
                answers.entry(s.id).or_insert(*s);
            }
        }
    }
    judge(cfg.id, term, &answers)
}

/// The decision of [`confirm_voter`] from the `Status` answers of the
/// shard's other replicas (`answers`, by node; `me` is the asking node).
fn judge(me: NodeId, term: u64, answers: &BTreeMap<NodeId, StatusInfo>) -> Result<u64, String> {
    // Any replica at a later term: the request is stale, whoever leads.
    if let Some(s) = answers
        .values()
        .filter(|s| s.term > term)
        .max_by_key(|s| (s.is_leader, s.term))
    {
        return Err(if s.is_leader {
            format!(
                "the request's term {term} is below its leader's term {} (node {})",
                s.term, s.id
            )
        } else {
            format!(
                "node {} reports term {}, above the request's term {term}",
                s.id, s.term
            )
        });
    }
    let Some(l) = answers.values().find(|s| s.is_leader && s.term == term) else {
        let seen: Vec<String> = answers
            .values()
            .filter(|s| s.is_leader)
            .map(|s| format!("node {} leads at term {}", s.id, s.term))
            .collect();
        return Err(if seen.is_empty() {
            "no leader answers".into()
        } else {
            format!(
                "no leader at the request's term {term} or later ({})",
                seen.join(", ")
            )
        });
    };
    let n = l.id;
    if l.frozen {
        return Err(format!("its leader on node {n} is frozen (merging away)"));
    }
    if !l.voters.contains(&me) {
        return Err(format!(
            "its leader on node {n} at term {} lists voters {:?}",
            l.term, l.voters
        ));
    }
    let need = l.voters.len() / 2 + 1;
    let mut confirmed = Vec::new();
    let mut not = Vec::new();
    for v in l.voters.iter().copied().filter(|v| *v != me) {
        match answers.get(&v) {
            None => not.push(format!("node {v} did not answer")),
            Some(s) if s.term != term => not.push(format!("node {v} is at term {}", s.term)),
            Some(s) if s.id != n && s.leader != n => {
                not.push(format!("node {v} reports leader {}", s.leader))
            }
            Some(s) if !s.voters.contains(&me) => {
                not.push(format!("node {v} lists voters {:?}", s.voters))
            }
            Some(s) if s.frozen => not.push(format!("node {v} is frozen")),
            Some(_) => confirmed.push(v),
        }
    }
    if confirmed.len() < need {
        return Err(format!(
            "no quorum: {} of the {} voters node {n} lists at term {term} confirm it \
             (need {need}; confirmed by {confirmed:?}; this node has no replica to count; {})",
            confirmed.len(),
            l.voters.len(),
            not.join(", ")
        ));
    }
    Ok(answers.values().map(|s| s.term).max().unwrap_or(term))
}

/// The tombstone of `shard` in the node directory `dir`: written when the
/// node retires its replica, so that the node never founds that replica
/// again from nothing. A replica that was removed and comes back empty has
/// forgotten what it promised (votes, terms, acknowledged entries); only a
/// committed conf change (admin `HostShard`, then learner, then voter) may
/// bring it back, never `FoundReplica`. Never deleted.
pub(super) fn tombstone_path(dir: &Path, shard: u64) -> PathBuf {
    dir.join(format!("tombstone-{shard}"))
}

/// Persist `shard`'s tombstone with the highest term its replica saw,
/// synced (file and directory) before the caller acknowledges the retire.
pub(super) fn write_tombstone(dir: &Path, shard: u64, term: u64) -> std::io::Result<()> {
    use std::io::Write;
    let path = tombstone_path(dir, shard);
    let tmp = path.with_extension("tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        writeln!(f, "term {term}")?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &path)?;
    std::fs::File::open(dir)?.sync_all()
}

/// Why the node must not found `shard` (it has a tombstone), if so.
fn tombstoned(cfg: &NodeConfig, shard: u64) -> Option<String> {
    let path = tombstone_path(&cfg.dir, shard);
    let text = std::fs::read_to_string(&path).ok();
    if text.is_none() && !path.exists() {
        return None;
    }
    let term = text
        .as_deref()
        .and_then(|t| t.trim().strip_prefix("term "))
        .unwrap_or("?")
        .to_string();
    Some(format!(
        "it retired its replica of shard {shard} (tombstone, highest term {term}); \
         only a conf change may add it back"
    ))
}

/// Start an empty replica of `shard` that waits for its leader's snapshot,
/// unless the node hosts one, or a split or snapshot is creating its
/// directory (that path starts it).
fn found(
    cfg: &NodeConfig,
    shards: &Shards,
    tx: &Sender<Option<NodeEvent>>,
    shard: u64,
    term: u64,
) -> ResponseBody {
    let dir = cfg.dir.join(format!("shard-{shard}"));
    {
        let _dirs = SHARD_DIRS.lock();
        if dir.exists() || dir.with_extension("tmp").exists() {
            return ResponseBody::Ok;
        }
        // A retire that finished while the group was being asked.
        if let Some(why) = tombstoned(cfg, shard) {
            return ResponseBody::Error(format!(
                "node {}: not founding shard {shard}: {why}",
                cfg.id
            ));
        }
        if let Err(e) = std::fs::create_dir_all(&dir) {
            return ResponseBody::Error(format!("found shard {shard}: {e}"));
        }
    }
    match start_shard(cfg, shard, tx.clone(), true, term) {
        Ok(h) => {
            eprintln!(
                "rkv node {}: founded an empty replica of shard {shard}",
                cfg.id
            );
            shards.lock().insert(shard, h);
            ResponseBody::Ok
        }
        Err(e) => ResponseBody::Error(format!("found shard {shard}: {e}")),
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
    found_term: u64,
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
                Ok(l) => {
                    if std::env::var_os("RKV_PORT_LOG").is_some() {
                        eprintln!("PORTBIND node={} shard={shard} addr={addr}", cfg.id);
                    }
                    break Listener::Tcp(l);
                }
                // rt-ok: TCP only
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20)); // rt-ok: TCP only
                }
                Err(e) => {
                    if let Some((_, port)) = addr.rsplit_once(':') {
                        let ss = std::process::Command::new("sh")
                            .arg("-c")
                            .arg(format!("ss -tanpe 2>&1 | grep -E ':{port}\\b'"))
                            .output()
                            .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                            .unwrap_or_default();
                        eprintln!("PORTDIAG node bind {addr}: {e}\n{ss}");
                    }
                    return Err(e.into());
                }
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
    sc.found_term = found_term;
    Server::start(sc)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A replica founded on a leader's request starts at that leader's
    /// term, so no leader of an earlier term can hand it a snapshot or
    /// entries (the Raft side: `a_replica_with_no_configuration_takes_state_only_from_a_leader_at_its_term_or_later`).
    /// Nothing else talks to it here, so its term stays where founding
    /// put it.
    #[test]
    fn a_founded_replica_starts_at_the_confirming_leaders_term() {
        let dir = tempfile::tempdir().unwrap();
        let base = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };
        let nodes: BTreeMap<NodeId, String> = [(1, base), (2, "127.0.0.1:9".to_string())]
            .into_iter()
            .collect();
        let mut cfg = NodeConfig::new(1, dir.path().join("n1"), nodes);
        cfg.sync = false;
        let (tx, _rx) = mpsc::channel();
        let shards: Shards = Arc::new(Mutex::new(BTreeMap::new()));
        assert_eq!(found(&cfg, &shards, &tx, 0, 7), ResponseBody::Ok);
        let h = shards.lock().remove(&0).unwrap();
        let mut c = super::super::Client::new(vec![h.addr.clone()]);
        c.timeout = Duration::from_secs(5);
        let s = match c.call(RequestKind::Status).unwrap() {
            ResponseBody::Status(s) => s,
            other => panic!("{other:?}"),
        };
        assert_eq!((s.term, s.leader, s.voters.len()), (7, 0, 0), "{s:?}");
        h.stop();
    }

    /// A shard directory that exists (the node hosts or is starting the
    /// replica), or a split's half-built `.tmp` child, is left alone:
    /// `found` answers Ok and starts nothing, and the split path that owns
    /// the directory starts the replica.
    #[test]
    fn found_leaves_an_existing_shard_directory_or_a_splits_tmp_alone() {
        let dir = tempfile::tempdir().unwrap();
        let base = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };
        let nodes: BTreeMap<NodeId, String> = [(1, base), (2, "127.0.0.1:9".to_string())]
            .into_iter()
            .collect();
        let mut cfg = NodeConfig::new(1, dir.path().join("n1"), nodes);
        cfg.sync = false;
        std::fs::create_dir_all(cfg.dir.join("shard-5")).unwrap();
        std::fs::write(cfg.dir.join("shard-5").join("marker"), b"x").unwrap();
        std::fs::create_dir_all(cfg.dir.join("shard-6.tmp")).unwrap();
        let (tx, _rx) = mpsc::channel();
        let shards: Shards = Arc::new(Mutex::new(BTreeMap::new()));
        assert_eq!(found(&cfg, &shards, &tx, 5, 7), ResponseBody::Ok);
        assert_eq!(found(&cfg, &shards, &tx, 6, 7), ResponseBody::Ok);
        let started: Vec<u64> = shards.lock().keys().copied().collect();
        for (_, h) in std::mem::take(&mut *shards.lock()) {
            h.stop();
        }
        assert_eq!(started, Vec::<u64>::new());
        assert!(!cfg.dir.join("shard-6").exists());
        let left: Vec<_> = std::fs::read_dir(cfg.dir.join("shard-5"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from("marker")]);
    }

    /// A retire that finishes while the node is asking the group: `found`
    /// itself refuses a shard with a tombstone, and starts nothing.
    #[test]
    fn found_refuses_a_shard_retired_while_the_group_was_asked() {
        let dir = tempfile::tempdir().unwrap();
        let base = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };
        let nodes: BTreeMap<NodeId, String> = [(1, base), (2, "127.0.0.1:9".to_string())]
            .into_iter()
            .collect();
        let mut cfg = NodeConfig::new(1, dir.path().join("n1"), nodes);
        cfg.sync = false;
        std::fs::create_dir_all(&cfg.dir).unwrap();
        write_tombstone(&cfg.dir, 5, 4).unwrap();
        let (tx, _rx) = mpsc::channel();
        let shards: Shards = Arc::new(Mutex::new(BTreeMap::new()));
        let r = found(&cfg, &shards, &tx, 5, 7);
        let started: Vec<u64> = shards.lock().keys().copied().collect();
        for (_, h) in std::mem::take(&mut *shards.lock()) {
            h.stop();
        }
        match r {
            ResponseBody::Error(e) if e.contains("tombstone, highest term 4") => {}
            other => panic!("{other:?}"),
        }
        assert_eq!(started, Vec::<u64>::new());
        assert!(!cfg.dir.join("shard-5").exists());
    }

    /// A replica's `Status` answer, as [`judge`] reads it.
    fn st(id: NodeId, term: u64, leader: NodeId, voters: &[NodeId]) -> StatusInfo {
        StatusInfo {
            shard: 2,
            id,
            term,
            leader,
            is_leader: leader == id,
            voters: voters.to_vec(),
            ..Default::default()
        }
    }

    fn answers(list: Vec<StatusInfo>) -> BTreeMap<NodeId, StatusInfo> {
        list.into_iter().map(|s| (s.id, s)).collect()
    }

    #[track_caller]
    fn refused(r: Result<u64, String>, why: &str) {
        match r {
            Err(e) if e.contains(why) => {}
            other => panic!("want a refusal because {why:?}, got {other:?}"),
        }
    }

    /// Node 3 asks at term 5; node 1 leads [1, 2, 3]. Node 2 confirms only
    /// if it reports that term, that leader, node 3 among its voters, and
    /// no freeze: each condition alone refuses (no quorum: 1 of 3).
    #[test]
    fn a_voter_confirms_only_at_the_term_under_the_leader_listing_the_asker_unfrozen() {
        let leader = st(1, 5, 1, &[1, 2, 3]);
        let ok = st(2, 5, 1, &[1, 2, 3]);
        assert_eq!(
            judge(3, 5, &answers(vec![leader.clone(), ok.clone()])),
            Ok(5)
        );
        let cases = [
            (st(2, 4, 1, &[1, 2, 3]), "node 2 is at term 4"),
            (st(2, 5, 0, &[1, 2, 3]), "node 2 reports leader 0"),
            (st(2, 5, 1, &[1, 2]), "node 2 lists voters [1, 2]"),
            (
                StatusInfo {
                    frozen: true,
                    ..ok.clone()
                },
                "node 2 is frozen",
            ),
        ];
        for (two, why) in cases {
            let r = judge(3, 5, &answers(vec![leader.clone(), two]));
            refused(
                r.clone(),
                "no quorum: 1 of the 3 voters node 1 lists at term 5",
            );
            refused(r, why);
        }
        refused(
            judge(3, 5, &answers(vec![leader.clone()])),
            "node 2 did not answer",
        );
    }

    /// The other refusals, each on its own: a later term anywhere (leader
    /// or not), no leader, a leader at an earlier term, a frozen leader, a
    /// leader that does not list the asker; and a five-voter group needs
    /// three of the four others.
    #[test]
    fn judge_refuses_each_stale_or_unconfirmed_request_and_counts_a_majority() {
        let leader = st(1, 5, 1, &[1, 2, 3]);
        refused(
            judge(
                3,
                5,
                &answers(vec![leader.clone(), st(2, 6, 0, &[1, 2, 3])]),
            ),
            "node 2 reports term 6, above the request's term 5",
        );
        refused(
            judge(
                3,
                4,
                &answers(vec![leader.clone(), st(2, 5, 1, &[1, 2, 3])]),
            ),
            "below its leader's term 5 (node 1)",
        );
        refused(
            judge(3, 5, &answers(vec![st(2, 5, 0, &[1, 2, 3])])),
            "no leader answers",
        );
        refused(
            judge(3, 6, &answers(vec![leader.clone()])),
            "no leader at the request's term 6 or later (node 1 leads at term 5)",
        );
        let frozen = StatusInfo {
            frozen: true,
            ..leader.clone()
        };
        refused(judge(3, 5, &answers(vec![frozen])), "is frozen");
        refused(
            judge(3, 5, &answers(vec![st(1, 5, 1, &[1, 2])])),
            "at term 5 lists voters [1, 2]",
        );
        let five = [1, 2, 3, 4, 5];
        let two_of_four = answers(vec![st(1, 5, 1, &five), st(2, 5, 1, &five)]);
        refused(judge(3, 5, &two_of_four), "no quorum: 2 of the 5 voters");
        let three = answers(vec![
            st(1, 5, 1, &five),
            st(2, 5, 1, &five),
            st(4, 5, 1, &five),
        ]);
        assert_eq!(judge(3, 5, &three), Ok(5));
    }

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
