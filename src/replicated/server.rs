//! The server loop: one thread owns the Raft core, the durable log and the
//! LSM state machine. Network threads feed it [`Event`]s.
//!
//! Per `Ready`: persist entries and hard state, `sync`, then send messages,
//! then apply committed entries to the engine, then answer clients. The
//! applied index is written into the engine under a reserved key after
//! each batch, so a restart re-applies only what the engine never saw
//! (and re-applying is harmless: every operation is idempotent).

use super::command::{
    decode_kvs, encode_kvs, Command, Op, ReadStats, Request, RequestKind, Response, ResponseBody,
    StatusInfo,
};
use super::rowhold::{RowHolds, Settled};
use super::shard::{shard_addr, ShardMap, META_SHARD};
use super::trace::{self, Trace};
use super::transport::{spawn_listener, Admission, Chaos, Event, Inbox, Peers, Replier};
use super::txn::{self, Outcome, TxnOp, TxnReply};
use super::KvPair;
use crate::coding::{claimed, get_varint, put_varint};
use crate::db::{Db, Options, WriteOp};
use crate::raft::codec::{get_bytes, put_bytes};
use crate::raft::{
    ConfChange, ConfChangeKind, ConfState, Config, EntryKind, FileStorage, Message, MsgType,
    NodeId, RawNode, ReadState, Role, Snapshot, SnapshotMeta, Storage,
};
use crate::version::Bounds;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender, TryRecvError};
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
/// Base address of every member, as membership changes apply.
const META_NODES: &[u8] = b"\x00\x00rkv/nodes";
/// This shard is frozen for a merge into the given shard.
const META_FROZEN: &[u8] = b"\x00\x00rkv/frozen";
/// This shard is absorbing a right neighbour: `old_end | right id`.
const META_MERGING: &[u8] = b"\x00\x00rkv/merging";
/// Meta group only: the shard map, `epoch | index | map JSON` (epoch and
/// index 8 bytes LE each), where `index` is the log index of the `MapCas`
/// that installed it. Replicated state like the session rows: in
/// snapshots, and read and written only through the log (`Op::MapCas`,
/// `RequestKind::MapGet`).
pub const META_MAP: &[u8] = b"\x00\x00rkv/map";
/// Client session table: `prefix | id (8 bytes BE)` -> `seq | index` (8
/// bytes LE each): the last applied write of that session and the log
/// index it was applied at (for eviction).
pub const META_SESSION: &[u8] = b"\x00\x00rkv/s/";
pub const META_SESSION_END: &[u8] = b"\x00\x00rkv/s0";
/// Sessions kept per shard. Past this, the session whose last write is
/// oldest (lowest log index) is forgotten; a retry from it after that is
/// applied again. A constant, not a setting: every replica must evict the
/// same session at the same entry.
pub const MAX_SESSIONS: usize = 10_000;

/// The longest a row hold lasts, whatever its request asks for.
pub const MAX_HOLD_MS: u64 = 10_000;

/// Whether a read admitted earlier counts in `Status::reads_refused_at_serve`:
/// it is answered by `placed`, the serve-time refusal, which `serve_reads`
/// gives only when the engine is not behind (a behind engine's reads get
/// `Error(behind)` first, refused or not).
fn refused_at_serve(placed: &Option<ResponseBody>, behind: &Option<String>) -> bool {
    placed.is_some() && behind.is_none()
}

/// In ticks of `tick_ms`: how long a hold lasts once granted, and how long
/// its request may wait. A hold lasts `MAX_HOLD_MS` at most and one tick at
/// least. A request is answered before any other request would time out.
fn hold_ticks(ttl_ms: u64, wait_ms: u64, tick_ms: u64, request_timeout_ticks: u64) -> (u64, u64) {
    let ticks = |ms: u64| ms.div_ceil(tick_ms);
    let ttl = ticks(ttl_ms.min(MAX_HOLD_MS)).max(1);
    let wait = ticks(wait_ms).min(request_timeout_ticks);
    (ttl, wait)
}
/// The stored shard map row: its epoch, the log index of the entry that
/// installed it, and its JSON. `None` for a row too short for the first two.
fn decode_map_row(v: &[u8]) -> Option<(u64, u64, &[u8])> {
    let epoch = u64::from_le_bytes(v.get(..8)?.try_into().ok()?);
    let index = u64::from_le_bytes(v.get(8..16)?.try_into().ok()?);
    Some((epoch, index, &v[16..]))
}

fn encode_map_row(epoch: u64, index: u64, map: &[u8]) -> Vec<u8> {
    let mut v = epoch.to_le_bytes().to_vec();
    v.extend_from_slice(&index.to_le_bytes());
    v.extend_from_slice(map);
    v
}

/// The meta group's compare-and-set rule: with the stored map at epoch
/// `current` (0: none), a CAS that expects `expect` and installs `epoch`
/// applies only if `current == expect` and `epoch > current`. `Some` is a
/// conflict, carrying `current`. A pure function of replicated state and
/// the entry, so every replica decides the same.
fn map_cas_conflict(current: u64, expect: u64, epoch: u64) -> Option<u64> {
    (current != expect || epoch <= current).then_some(current)
}

/// What applying a `MapCas` does: see [`map_cas_outcome`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MapCasApplied {
    /// The map is replaced (and the session recorded with it).
    Installed,
    /// This entry installed the stored map already (a replay): record the
    /// session if it is missing, change nothing else.
    Replayed,
    /// An entry before the one that installed the stored map (a replay):
    /// its outcome is on disk already, so it writes nothing.
    Superseded,
    /// The stored map's epoch is this, not the expected one: nothing.
    Conflict(u64),
}

/// The meta group's decision for the `MapCas` at log `index`, given the
/// stored map's epoch `current` and the index `installed_at` of the entry
/// that installed it (0 for no map; log indexes start at 1).
///
/// An entry at or before `installed_at` is a replay: the engine has
/// applied the later entry, and after a process crash it keeps every
/// completed write in order, so this entry's own outcome is on disk (a win
/// wrote its session row in the same batch as its map row; a loss wrote
/// nothing). Judging it again against a later map could install a map the
/// other replicas refused, so it is not judged again.
fn map_cas_outcome(
    current: u64,
    installed_at: u64,
    index: u64,
    expect: u64,
    epoch: u64,
) -> MapCasApplied {
    if index < installed_at {
        MapCasApplied::Superseded
    } else if index == installed_at {
        MapCasApplied::Replayed
    } else {
        match map_cas_conflict(current, expect, epoch) {
            Some(c) => MapCasApplied::Conflict(c),
            None => MapCasApplied::Installed,
        }
    }
}

/// Snapshot payload of a shard that was just split off: the real payload
/// is produced from the engine when a replica actually needs it.
const PLACEHOLDER: &[u8] = b"\x00rkv-placeholder";

/// A shard that split off from this server's shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildShard {
    pub id: u64,
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    /// The parent's members (voters and learners) when the split applied:
    /// exactly the nodes that host the child from birth. A replica that
    /// joins the parent later learns of the child from a snapshot but must
    /// not host it.
    pub members: Vec<NodeId>,
}

fn encode_children(c: &[ChildShard]) -> Vec<u8> {
    let mut b = Vec::new();
    for ch in c {
        put_varint(&mut b, ch.id);
        put_bytes(&mut b, &ch.start);
        put_bytes(&mut b, &ch.end);
        put_varint(&mut b, ch.members.len() as u64);
        for m in &ch.members {
            put_varint(&mut b, *m);
        }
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
        let Some(n) = get_varint(b, &mut p) else {
            break;
        };
        let mut members = Vec::with_capacity(claimed(n, b.len() - p));
        for _ in 0..n {
            match get_varint(b, &mut p) {
                Some(m) => members.push(m),
                None => break,
            }
        }
        out.push(ChildShard {
            id,
            start: start.to_vec(),
            end: end.to_vec(),
            members,
        });
    }
    out
}

fn encode_nodes(m: &BTreeMap<NodeId, String>) -> Vec<u8> {
    let mut b = Vec::new();
    for (id, a) in m {
        put_varint(&mut b, *id);
        put_bytes(&mut b, a.as_bytes());
    }
    b
}

fn decode_nodes(b: &[u8]) -> BTreeMap<NodeId, String> {
    let mut out = BTreeMap::new();
    let mut p = 0;
    while p < b.len() {
        let (Some(id), Some(a)) = (get_varint(b, &mut p), get_bytes(b, &mut p)) else {
            break;
        };
        out.insert(id, String::from_utf8_lossy(a).into_owned());
    }
    out
}

/// `ready` is false between writing the marker and finishing the purge of
/// stale rows in the absorbed range; a re-applied `MergeBegin` resumes.
fn encode_merging(old_end: &[u8], right: u64, ready: bool) -> Vec<u8> {
    let mut b = Vec::new();
    put_bytes(&mut b, old_end);
    put_varint(&mut b, right);
    b.push(ready as u8);
    b
}

fn decode_merging_phase(b: &[u8]) -> Option<(Vec<u8>, u64, bool)> {
    let mut p = 0;
    let e = get_bytes(b, &mut p)?.to_vec();
    let right = get_varint(b, &mut p)?;
    Some((e, right, b.get(p).is_none_or(|x| *x == 1)))
}

fn decode_merging(b: &[u8]) -> Option<(Vec<u8>, u64)> {
    decode_merging_phase(b).map(|(e, r, _)| (e, r))
}

/// This replica's Raft incarnation (`raft::Config::incarnation`), kept in
/// `dir/incarnation`: a restart keeps it. A replica retired and re-created
/// starts in a fresh directory and must get a larger one, or its peers drop
/// its messages as coming from its old self (`raft/node.rs`).
///
/// A fresh incarnation is the wall clock in nanoseconds, so a node whose
/// disk was wiped still comes back later than its old replicas. But a clock
/// stepped back would give a re-created replica a smaller one. So when
/// `floor` names a file (`incarnation-floor-<shard>` in the node's
/// directory, which outlives the replica's), the new incarnation is also
/// above every one this node gave that shard before: the floor is raised
/// past it, and synced when `sync` is set, before the incarnation is
/// written. A crash between the two leaves the floor higher, never lower.
fn incarnation(
    dir: &std::path::Path,
    floor: Option<&std::path::Path>,
    sync: bool,
) -> crate::Result<u64> {
    if let Some(inc) = read_u64(&dir.join("incarnation"))? {
        return Ok(inc);
    }
    let mut inc = wall_ns();
    if let Some(floor) = floor {
        inc = inc.max(read_u64(floor)?.unwrap_or(0));
        let next = inc.checked_add(1).ok_or_else(|| {
            crate::Error::Corruption(format!("{}: incarnations exhausted", floor.display()))
        })?;
        let (fdir, name) = (
            floor.parent().unwrap_or(std::path::Path::new(".")),
            floor
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("incarnation-floor"),
        );
        write_u64(fdir, name, next, sync)?;
    }
    write_u64(dir, "incarnation", inc, sync)?;
    Ok(inc)
}

/// The wall clock in nanoseconds since the epoch, at least 1 (0 is
/// reserved, and a clock before the epoch reads as 1).
fn wall_ns() -> u64 {
    super::rt::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |d| d.as_nanos() as u64)
        .max(1)
}

/// The 8-byte little-endian number in `path`, `None` if there is no file;
/// any other length is corruption.
fn read_u64(path: &std::path::Path) -> crate::Result<Option<u64>> {
    match std::fs::read(path) {
        Ok(b) => {
            let a: [u8; 8] = b.as_slice().try_into().map_err(|_| {
                crate::Error::Corruption(format!("{}: {} bytes", path.display(), b.len()))
            })?;
            Ok(Some(u64::from_le_bytes(a)))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Replace `dir/name` with `v` all at once: a temporary file, synced when
/// `sync` is set, renamed over it, and the directory synced.
fn write_u64(dir: &std::path::Path, name: &str, v: u64, sync: bool) -> crate::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&v.to_le_bytes())?;
        if sync {
            f.sync_all()?;
        }
    }
    std::fs::rename(&tmp, dir.join(name))?;
    if sync {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Write the founding membership into a fresh log as committed `AddVoter`
/// entries at indices `1..=n`, term 1, identical on every founding replica
/// (as etcd does). Without them the membership lives only in each founder's
/// initial state, and a replica that catches up by replaying the log from
/// index 1 (a node started with `--join`) would see only later changes and
/// believe a wrong set of voters. Applying them on a founder is a no-op.
fn bootstrap_log(storage: &FileStorage, conf: &ConfState) -> crate::Result<()> {
    let mut voters = conf.voters.clone();
    voters.sort_unstable();
    let entries: Vec<crate::raft::Entry> = voters
        .iter()
        .enumerate()
        .map(|(i, v)| crate::raft::Entry {
            term: 1,
            index: i as u64 + 1,
            kind: EntryKind::ConfChange,
            data: ConfChange {
                kind: ConfChangeKind::AddVoter,
                node: *v,
            }
            .encode(),
        })
        .collect();
    let err = |e| crate::Error::Corruption(format!("raft bootstrap: {e:?}"));
    storage.append(&entries).map_err(err)?;
    storage
        .set_hard_state(crate::raft::HardState {
            term: 1,
            vote: None,
            commit: entries.len() as u64,
        })
        .map_err(err)?;
    storage.sync().map_err(err)
}

/// What a shard server asks of the node hosting it.
#[derive(Clone, Debug)]
pub enum NodeEvent {
    /// A split produced `shard` in `dir` (engine and log ready): start it.
    Child { shard: u64, dir: PathBuf },
    /// Start an empty, non-member server for `shard` (to be added).
    Host { shard: u64 },
    /// This node's replica of `shard` left the group: stop and delete it.
    Retired { shard: u64 },
    /// `shard`'s leader at `term` asks this node to found a replica it
    /// lists as a voter (`RequestKind::FoundReplica`). The node checks
    /// first (`confirmed` once it has) and answers request `id` through
    /// `replier`.
    Found {
        shard: u64,
        term: u64,
        id: u64,
        replier: Replier,
        confirmed: bool,
    },
}

/// Held while a shard directory is checked for and created, by a split
/// building its child, by a snapshot creating an empty child, and by a
/// node founding a replica on request, so that two of them never both
/// decide to create the same directory.
pub(super) static SHARD_DIRS: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// A leader checks every this many ticks for voters that have acknowledged
/// nothing, and asks the node of one silent at two checks in a row to
/// found its replica (`RequestKind::FoundReplica`).
const FOUND_PROBE_TICKS: u64 = 100;

/// Reads one `serve_reads` call serves even when the next tick is already
/// due, so a loop that is behind still answers them.
const SERVE_FLOOR: usize = 64;

/// The most client writes (put, delete, txn) a leader holds proposed and
/// not yet answered. Past it a new one is answered
/// [`ResponseBody::Overloaded`] before it is proposed, so a burst of writes
/// cannot grow the log's uncommitted tail and the pending set without
/// bound. Admin writes (splits, merges, map CASes, ingests, conf changes)
/// are never refused, so rebalancing still runs under load.
pub const MAX_PENDING_WRITES: usize = 4096;

/// The number of committed entries a `process_ready` applies before it may
/// stop at the next tick, leaving the rest committed for the next Ready.
/// Each entry is its own engine write, so without a bound a pass that
/// commits thousands of writes applies them all before the loop can tick
/// again: under a burst of pipelined puts a leader ran 2% to 8% of its
/// ticks with both admission bounds in place (tests/admission.rs). One
/// entry is enough to make progress; on a Mac a floor of 16 left 43% to
/// 47% of the ticks, 4 left 66% to 73%, and 1 left 74% to 80%.
const APPLY_FLOOR: usize = 1;

/// Whether applying stops before the next committed entry: past the floor,
/// once the next tick is due.
fn apply_stops(applied: usize, now: Instant, tick_due: Instant) -> bool {
    applied >= APPLY_FLOOR && now >= tick_due
}

/// Whether `serve_reads` stops before its next read, having served
/// `served` this call: only past the floor, and only once the next tick is
/// due.
fn serve_stops(served: usize, now: Instant, tick_due: Instant) -> bool {
    served >= SERVE_FLOOR && now >= tick_due
}

/// Whether a replica runs the silent-voter probe: only a caught-up leader
/// (an earlier term's leader may not know the group's membership), not
/// frozen (being merged away), not retired, hosted by a node (it is the
/// node that founds), and never the meta group (its replicas are not
/// hosted by a node's shard set).
fn may_probe(
    caught_up_leader: bool,
    frozen: bool,
    retired: bool,
    hosted: bool,
    shard: u64,
) -> bool {
    caught_up_leader && !frozen && !retired && hosted && shard != META_SHARD
}

/// One probe's voters: those other than `me` that have acknowledged
/// nothing (`matched` is 0), and of those the ones silent at the probe
/// `before` too, which are the ones asked. A voter that acknowledged
/// anything hosts a replica; one silent at a single probe may only be
/// slow.
fn silent_voters(
    me: NodeId,
    voters: &[NodeId],
    matched: impl Fn(NodeId) -> Option<u64>,
    before: &[NodeId],
) -> (Vec<NodeId>, Vec<NodeId>) {
    let silent: Vec<NodeId> = voters
        .iter()
        .copied()
        .filter(|v| *v != me && matched(*v) == Some(0))
        .collect();
    let ask = silent
        .iter()
        .copied()
        .filter(|v| before.contains(v))
        .collect();
    (silent, ask)
}

/// Whether any of `entries` is a conf change that adds `node` (as a voter
/// or a learner).
fn adds_node(entries: &[crate::raft::Entry], node: NodeId) -> bool {
    entries.iter().any(|e| {
        e.kind == EntryKind::ConfChange
            && ConfChange::decode_with_context(&e.data)
                .is_some_and(|(c, _)| c.node == node && c.kind != ConfChangeKind::RemoveNode)
    })
}

/// Append a line to the server's trace ring, if it has one.
macro_rules! tr {
    ($s:expr, $($a:tt)*) => {
        if let Some(t) = $s.trace.as_mut() {
            t.line(format_args!($($a)*));
        }
    };
}

/// A replica's inbound side.
pub enum Listener {
    /// A bound socket for both peer and client traffic.
    Tcp(TcpListener),
    /// No socket: the address a simulation delivers to (see [`super::rt`]).
    /// Starting a server with one outside a simulation fails.
    Simulated(String),
}

impl From<TcpListener> for Listener {
    fn from(l: TcpListener) -> Listener {
        Listener::Tcp(l)
    }
}

pub struct ServerConfig {
    pub id: NodeId,
    pub dir: PathBuf,
    /// Where peer and client traffic arrives.
    pub listener: Listener,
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
    /// Share the drive-cache flush behind each Raft log sync with every
    /// log, in any process, that names the same file here
    /// (`crate::shared_flush`). Matters where a sync is a full flush of the
    /// drive (macOS); the file must be on the logs' volume.
    pub shared_flush: Option<PathBuf>,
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
    /// Where to announce shards split off from this one, and other
    /// requests to the hosting node.
    pub on_split: Option<Sender<NodeEvent>>,
    /// A fresh log starts with no members: this replica waits to be added
    /// to an existing group instead of forming one from `peers`.
    pub join: bool,
    /// Keep the most recent this-many MiB of request handling in
    /// `dir/trace.*` (see [`super::trace`]); 0 keeps none.
    pub trace_mb: u64,
    /// Raft check-quorum; see [`super::NodeConfig::check_quorum`].
    pub check_quorum: bool,
    /// This cluster's id, the same on every member (0: none). Recorded in
    /// `dir/CLUSTER` on first start; a later start with another id fails.
    /// See [`super::transport`] for how connections are checked.
    pub cluster_id: u64,
    /// A replica founded on a leader's `FoundReplica`: the term of the
    /// leader that confirmed it. A fresh log starts at this term, so the
    /// replica takes no snapshot or entries from an earlier leader (0:
    /// not founded).
    pub found_term: u64,
}

impl ServerConfig {
    pub fn new(
        id: NodeId,
        dir: PathBuf,
        listener: impl Into<Listener>,
        peers: BTreeMap<NodeId, String>,
    ) -> ServerConfig {
        ServerConfig {
            id,
            dir,
            listener: listener.into(),
            peers: peers.clone(),
            tick: Duration::from_millis(10),
            election_tick: 15,
            heartbeat_tick: 1,
            snapshot_threshold: 10_000,
            sync: true,
            shared_flush: None,
            db_options: Options::default(),
            request_timeout_ticks: 500,
            chaos: false,
            shard: 0,
            bases: peers,
            shard_root: None,
            on_split: None,
            join: false,
            trace_mb: 0,
            check_quorum: true,
            cluster_id: 0,
            found_term: 0,
        }
    }
}

/// The file in a replica's directory that names its cluster.
const CLUSTER_FILE: &str = "CLUSTER";

/// The cluster this replica's directory belongs to: the recorded id, or
/// `configured` (recorded now) for a directory that has none. 0 on both
/// sides means an unnamed cluster. A directory of one cluster never starts
/// as a member of another.
fn adopt_cluster_id(dir: &Path, configured: u64) -> crate::Result<u64> {
    let path = dir.join(CLUSTER_FILE);
    match std::fs::read_to_string(&path) {
        Ok(s) => {
            let recorded = u64::from_str_radix(s.trim(), 16).map_err(|_| {
                crate::Error::Corruption(format!("{}: not a cluster id", path.display()))
            })?;
            if configured != 0 && configured != recorded {
                return Err(crate::Error::InvalidArgument(format!(
                    "{} belongs to cluster {recorded:x}, not {configured:x}",
                    dir.display()
                )));
            }
            Ok(recorded)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if configured != 0 {
                let tmp = dir.join("CLUSTER.tmp");
                let mut f = std::fs::File::create(&tmp)?;
                std::io::Write::write_all(&mut f, format!("{configured:x}\n").as_bytes())?;
                f.sync_all()?;
                std::fs::rename(&tmp, &path)?;
                std::fs::File::open(dir)?.sync_all()?;
            }
            Ok(configured)
        }
        Err(e) => Err(e.into()),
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
    /// Ticks this replica has run: a loop that keeps time runs one per
    /// tick interval.
    pub ticks: AtomicU64,
    /// First request id this incarnation handed out (see
    /// `initial_req_id`).
    pub first_req_id: AtomicU64,
    /// Linearizable reads this replica has admitted (each joins a
    /// read-index round).
    pub reads_admitted: AtomicU64,
    /// Reads admitted earlier and refused when served, by the same check as
    /// admission (`placement`): a freeze, a merge's `MergeBegin` or a split
    /// applied between the two. Only a read admitted before that change can
    /// be counted here.
    pub reads_refused_at_serve: AtomicU64,
    /// Read-index rounds this replica has issued and not yet seen
    /// confirmed or forgotten.
    pub read_rounds: AtomicU64,
    /// Row holds this replica has granted and not yet seen given back or
    /// run out, and hold requests waiting for a row (`rowhold.rs`): nonzero
    /// only on a leader.
    pub row_holds: AtomicU64,
    pub row_hold_waiters: AtomicU64,
    /// Raft messages buffered by `hold_raft_in`, and how many of them are
    /// read-index responses.
    pub raft_held: AtomicU64,
    pub read_responses_held: AtomicU64,
    /// The event queue's admission bound (`transport::MAX_QUEUED_REQUESTS`).
    pub admission: Arc<Admission>,
    /// The most writes this replica has held pending at once, and how many
    /// client writes it refused at [`MAX_PENDING_WRITES`].
    pub pending_writes_peak: AtomicU64,
    pub refused_writes: AtomicU64,
    /// The most committed entries one pass applied once its next tick was
    /// due. Bounded applying keeps it at most `APPLY_FLOOR` (1), whatever
    /// the load; applying everything a Ready holds lets it reach the
    /// Ready's size under a burst.
    pub late_applies_peak: AtomicU64,
    /// The most Raft rounds one pass started once its next tick was due:
    /// at most 1 (the pass's first round), whatever the load.
    pub late_rounds_peak: AtomicU64,
    /// The most reads one `serve_reads` call served once the next tick was
    /// due: at most `SERVE_FLOOR` (64), whatever the load.
    pub late_serves_peak: AtomicU64,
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
    chaos: Arc<Chaos>,
    tx: Sender<Event>,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
    accept: Option<JoinHandle<()>>,
}

impl ServerHandle {
    /// Test failpoint (only with chaos enabled; returns whether it was
    /// honoured): while `on`, this replica applies no committed entry, so a
    /// test can hold a replica's applied state behind its log, through an
    /// election it wins, for as long as it needs. Turning it off applies
    /// everything committed meanwhile, in order.
    pub fn hold_apply(&self, on: bool) -> bool {
        if !self.chaos.enabled {
            return false;
        }
        self.chaos.hold_apply.store(on, Ordering::Relaxed);
        true
    }

    /// Test failpoint (only with chaos enabled; returns whether it was
    /// honoured): while `on`, this replica buffers the Raft messages it
    /// receives (`Status::raft_held`) and steps none of them; turning it
    /// off steps them in arrival order. A test can then decide exactly when
    /// a read-index response, a heartbeat or an append reaches the replica.
    pub fn hold_raft_in(&self, on: bool) -> bool {
        if !self.chaos.enabled {
            return false;
        }
        self.chaos.hold_raft_in.store(on, Ordering::Relaxed);
        // Wake the loop so a release is stepped without waiting for traffic.
        let _ = self.tx.send(Event::Wake);
        true
    }

    /// Test failpoint (only with chaos enabled; returns whether it was
    /// honoured): while `on`, this replica's Raft node is not ticked. Held
    /// on every replica of a group whose replicas agree on one leader, it
    /// pins that leader: no replica's election timeout runs, so none
    /// campaigns, and the leader's quorum check does not run, so it does not
    /// step down. Only a message-driven change (`TransferLeader`) moves it.
    pub fn hold_ticks(&self, on: bool) -> bool {
        if !self.chaos.enabled {
            return false;
        }
        self.chaos.hold_ticks.store(on, Ordering::Relaxed);
        true
    }

    /// Stop the server thread and release the listener. Everything the
    /// Raft log acknowledged is on disk; the engine's WAL replays on reopen.
    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.tx.send(Event::Shutdown);
        if let Some(j) = self.join.take() {
            let _ = super::rt::join(j);
        }
        if let Some(a) = self.accept.take() {
            let _ = super::rt::join(a);
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.tx.send(Event::Shutdown);
        if let Some(j) = self.join.take() {
            let _ = super::rt::join(j);
        }
        if let Some(a) = self.accept.take() {
            let _ = super::rt::join(a);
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
    /// When its frame was read off the socket, when we asked Raft for a
    /// read index, and when Raft confirmed it (`ReadStats`).
    received: Instant,
    issued: Instant,
    confirmed: Option<Instant>,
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
    /// When the server loop's next tick is due: serving reads stops there,
    /// as the drain does, so a large batch cannot hold off a heartbeat.
    tick_due: Instant,
    next_req: u64,
    /// Ordered, so timeouts and step-down failures reply in request order
    /// (a `HashMap`'s order differs per process; a simulation must replay).
    writes: BTreeMap<u64, PendingWrite>,
    reads: BTreeMap<u64, PendingRead>,
    /// Reads admitted this pass that still wait for a read index: the pass
    /// asks Raft for one index covering all of them (`issue_reads`).
    unissued: Vec<u64>,
    /// Each read-index round in flight: its context id and its reads.
    read_batches: BTreeMap<u64, Vec<u64>>,
    /// Raft messages received while `Chaos::hold_raft_in` was set.
    held_raft: Vec<(Message, String)>,
    /// The last Ready's applying stopped at the tick (`apply_stops`) with
    /// committed entries left: the loop runs again without waiting for an
    /// event.
    apply_left: bool,
    /// Row holds granted and waited for while this replica leads
    /// (`rowhold`): memory only, emptied when leadership moves.
    holds: RowHolds<(Replier, u64)>,
    /// Milliseconds per tick, to turn a hold's times into ticks.
    tick_ms: u64,
    applied: u64,
    was_leader: bool,
    chaos: Arc<Chaos>,
    shard: u64,
    cluster: u64,
    bases: BTreeMap<NodeId, String>,
    shard_root: Option<PathBuf>,
    on_split: Option<Sender<NodeEvent>>,
    children: Vec<ChildShard>,
    /// Merging into this shard id; writes are refused meanwhile.
    frozen: Option<u64>,
    /// Absorbing the right neighbour: (old end, right shard id).
    merging: Option<(Vec<u8>, u64)>,
    /// Removed from the group; answers nothing but `Status`.
    retired: bool,
    /// The index of an applied entry that removes this node, while it may
    /// still be followed by one that adds it again (see `retire_if_removed`).
    removed_at: Option<u64>,
    /// The highest commit index a leader's append or heartbeat has
    /// reported since this replica started, before it is clamped to our
    /// own log.
    leader_commit: u64,
    /// This incarnation's first request id.
    first_req: u64,
    trace: Option<Trace>,
    /// The one peer whose address came from its own messages
    /// (`learn_peer`) rather than a conf change, and the term it led in.
    learned: Option<(NodeId, u64)>,
    /// Voters that had acknowledged nothing at the last founding probe,
    /// and whether a probe's requests are still being sent.
    silent: Vec<NodeId>,
    probing: Arc<AtomicBool>,
    /// Where served reads spent their time, and Raft message counts.
    read_stats: ReadStats,
    /// The read split's times in nanoseconds (queue, index, apply, serve),
    /// reported in `read_stats` as whole microseconds of the sum: rounding
    /// each read down to a microsecond counted a sub-microsecond serve as 0.
    read_ns: [u64; 4],
}

impl Server {
    /// Open storage, start network threads and the server loop.
    pub fn start(cfg: ServerConfig) -> crate::Result<ServerHandle> {
        std::fs::create_dir_all(&cfg.dir)?;
        let cluster = adopt_cluster_id(&cfg.dir, cfg.cluster_id)?;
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
        // Membership addresses learnt from conf changes override the
        // static start-up list.
        let bases = match db.get(META_NODES)? {
            Some(v) => decode_nodes(&v),
            None => cfg.bases.clone(),
        };
        let peer_addrs: BTreeMap<NodeId, String> = match db.get(META_NODES)? {
            Some(_) => bases
                .iter()
                .filter_map(|(id, b)| shard_addr(b, cfg.shard).map(|a| (*id, a)))
                .collect(),
            None => cfg.peers.clone(),
        };
        let frozen = db
            .get(META_FROZEN)?
            .map(|v| u64::from_le_bytes(v[..8].try_into().unwrap()));
        let merging = db.get(META_MERGING)?.and_then(|v| decode_merging(&v));
        let conf = ConfState {
            voters: if cfg.join {
                vec![]
            } else {
                cfg.peers.keys().copied().collect()
            },
            learners: vec![],
        };
        let storage = FileStorage::open(&cfg.dir.join("raft"), conf.clone(), cfg.sync)
            .map_err(|e| crate::Error::Corruption(format!("raft log: {e:?}")))?;
        if let (Some(path), true) = (&cfg.shared_flush, cfg.sync) {
            storage.set_shared_flush(crate::shared_flush::SharedFlush::open(path)?);
        }
        if !conf.voters.is_empty() && storage.last_index() == 0 && storage.first_index() == 1 {
            bootstrap_log(&storage, &conf)?;
        }
        if cfg.found_term > storage.initial_state().0.term && storage.last_index() == 0 {
            let err = |e| crate::Error::Corruption(format!("raft found term: {e:?}"));
            storage
                .set_hard_state(crate::raft::HardState {
                    term: cfg.found_term,
                    vote: None,
                    commit: 0,
                })
                .map_err(err)?;
            storage.sync().map_err(err)?;
        }
        let mut rcfg = Config::new(cfg.id);
        rcfg.election_tick = cfg.election_tick;
        rcfg.heartbeat_tick = cfg.heartbeat_tick;
        rcfg.check_quorum = cfg.check_quorum;
        // Election jitter must differ per node *and* per start: wall-clock
        // nanoseconds here, and `RawNode::new` mixes in the id (once; see
        // `election_seed`). (`Instant::now().elapsed()` here was ~0, so the
        // jitter was a constant per node id.)
        rcfg.seed = election_seed(cfg.id);
        #[cfg(test)]
        let seeded = (rcfg.seed, storage.initial_state().0.term);
        let floor = cfg
            .shard_root
            .as_ref()
            .map(|r| r.join(format!("incarnation-floor-{}", cfg.shard)));
        rcfg.incarnation = incarnation(&cfg.dir, floor.as_deref(), cfg.sync)?;
        let mut node = RawNode::new(rcfg, storage.clone());
        #[cfg(test)]
        ELECTION_STARTS.lock().unwrap().push(ElectionStart {
            dir: cfg.dir.clone(),
            id: cfg.id,
            seed: seeded.0,
            term: seeded.1,
            state: node.election_rng_seeded(),
        });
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
        // The engine's marker can be behind the log's snapshot: the log
        // records an installed snapshot (and drops the entries before it)
        // before the engine is rebuilt from it, and a crash in between
        // leaves the engine at its old index. `RawNode` starts at the
        // snapshot, so those entries would never be applied; the engine is
        // rebuilt from the stored snapshot below instead.
        let marker = applied;
        node.set_applied(applied);
        let applied = node.applied_index();

        let addr = match &cfg.listener {
            Listener::Tcp(l) => l.local_addr()?.to_string(),
            Listener::Simulated(a) => a.clone(),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel::<Event>();
        let chaos = Arc::new(Chaos {
            enabled: cfg.chaos,
            ..Default::default()
        });
        let hold_chaos = chaos.clone();
        let admission = Arc::new(Admission::default());
        let inbox = Inbox {
            events: tx.clone(),
            chaos: chaos.clone(),
            shard: cfg.shard,
            cluster,
            admission: admission.clone(),
        };
        let accept = match cfg.listener {
            Listener::Tcp(l) => Some(spawn_listener(l, inbox, stop.clone())),
            Listener::Simulated(a) => {
                if !super::rt::listen(&a, inbox) {
                    return Err(crate::Error::InvalidArgument(format!(
                        "{a}: a simulated listener outside a simulation"
                    )));
                }
                None
            }
        };
        let peers = Peers::new(
            cfg.id,
            &peer_addrs,
            stop.clone(),
            chaos.clone(),
            cfg.shard,
            cluster,
        );
        let status = Arc::new(Status {
            admission,
            ..Default::default()
        });
        status.applied.store(applied, Ordering::Relaxed);
        let next_req = initial_req_id(&cfg.dir, cfg.sync)?;
        status.first_req_id.store(next_req, Ordering::Relaxed);
        let trace = if cfg.trace_mb > 0 {
            match Trace::open(&cfg.dir, cfg.trace_mb << 20) {
                Ok(t) => Some(t),
                Err(e) => {
                    eprintln!("rkv-{}: trace: {e}", cfg.id);
                    None
                }
            }
        } else {
            None
        };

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
            tick_due: super::rt::now(),
            next_req,
            writes: BTreeMap::new(),
            reads: BTreeMap::new(),
            unissued: Vec::new(),
            read_batches: BTreeMap::new(),
            held_raft: Vec::new(),
            apply_left: false,
            holds: RowHolds::default(),
            tick_ms: (cfg.tick.as_millis() as u64).max(1),
            applied,
            was_leader: false,
            chaos,
            shard: cfg.shard,
            cluster,
            bases,
            shard_root: cfg.shard_root,
            on_split: cfg.on_split,
            children,
            frozen,
            merging,
            retired: false,
            removed_at: None,
            leader_commit: 0,
            first_req: next_req,
            trace,
            learned: None,
            silent: Vec::new(),
            probing: Arc::new(AtomicBool::new(false)),
            read_stats: ReadStats::default(),
            read_ns: [0; 4],
        };
        // The negative control brings back the bug of PR 19: an install cut
        // short by a crash is neither repaired nor refused.
        let repaired = if broken("install-cut-short") {
            Ok(())
        } else {
            server
                .repair_interrupted_install(marker)
                .and_then(|()| server.check_engine_covers_snapshot())
        };
        if let Err(e) = repaired {
            stop.store(true, Ordering::Relaxed);
            if let Some(a) = accept {
                let _ = super::rt::join(a);
            }
            return Err(e);
        }
        if server.trace.is_some() {
            let (keys, digest) = server.engine_digest();
            tr!(
                server,
                "shard={} start node={} first_req={} applied={} marker={marker} keys={keys} digest={digest:016x}",
                server.shard,
                server.id,
                server.first_req,
                server.applied
            );
            if let Some(t) = server.trace.as_mut() {
                t.flush();
            }
        }
        // Children that exist on disk but whose server never started (a
        // crash between the split and the hosting node noticing).
        for c in server.children.clone() {
            server.announce_child(c.id);
        }
        let tick = cfg.tick;
        let id = cfg.id;
        let join = super::rt::spawn(format!("rkv-{id}"), move || server.run(rx, tick))?;
        Ok(ServerHandle {
            id,
            addr,
            status,
            chaos: hold_chaos,
            tx,
            stop,
            join: Some(join),
            accept,
        })
    }

    fn db(&self) -> &Db {
        self.db.as_ref().expect("db open")
    }

    /// Last applied sequence number of client session `id` (0: none).
    fn session_seq(&self, id: u64) -> u64 {
        let key = session_key(id);
        match self.db().get(&key) {
            Ok(Some(v)) => decode_session_row(&key, &v).map_or(0, |(_, seq, _)| seq),
            _ => 0,
        }
    }

    /// Raise session `id` to `seq` (never lower it), stamped with log
    /// `index`. A new session past [`MAX_SESSIONS`] evicts the one with the
    /// oldest last write; the choice depends only on applied state, so
    /// every replica evicts the same one.
    fn record_session(&self, id: u64, seq: u64, index: u64) -> crate::Result<()> {
        let ops = self.session_ops(id, seq, index)?;
        self.db().write_batch(ops)
    }

    /// The engine writes [`Server::record_session`] makes (none if the
    /// session is already at `seq`), for a caller that writes them in one
    /// batch with its own.
    fn session_ops(&self, id: u64, seq: u64, index: u64) -> crate::Result<Vec<WriteOp>> {
        let key = session_key(id);
        let mut ops = Vec::new();
        match self.db().get(&key)? {
            Some(v) => {
                let old = decode_session_row(&key, &v).map_or(0, |(_, s, _)| s);
                if old >= seq {
                    return Ok(ops);
                }
            }
            None => {
                let mut rows = Vec::new();
                for kv in self.db().scan_exempt(META_SESSION, META_SESSION_END)? {
                    let (k, v) = kv?;
                    if let Some(row) = decode_session_row(&k, &v) {
                        rows.push(row);
                    }
                }
                if let Some(victim) = session_to_evict(&rows, MAX_SESSIONS) {
                    ops.push(WriteOp::Delete(session_key(victim)));
                }
            }
        }
        let mut v = seq.to_le_bytes().to_vec();
        v.extend_from_slice(&index.to_le_bytes());
        ops.push(WriteOp::Put(key, v));
        Ok(ops)
    }

    fn run(&mut self, rx: mpsc::Receiver<Event>, tick: Duration) {
        let mut next_tick = super::rt::now() + tick;
        self.tick_due = next_tick;
        // Whether the last pass ticked too: two in a row means the loop is
        // behind the clock.
        let mut ticked = false;
        loop {
            let now = super::rt::now();
            // A due tick runs first. A pass that ticks after a pass that
            // also ticked reads what is queued as well: if every pass takes
            // longer than a tick, a pass that only ticked would never read a
            // request, a Raft message or its own shutdown again. The chaos
            // disk stall does that (it sleeps in every `process_ready`,
            // heartbeats included); a real log sync does not, since it runs
            // only after a write. A tick after a pass that read leaves the
            // queue to the next pass, as before, so one sync covers its batch.
            let first = if now >= next_tick {
                // Test failpoint (`ServerHandle::hold_ticks`): the server
                // keeps its own tick count; only Raft's timers stop.
                if !(self.chaos.enabled && self.chaos.hold_ticks.load(Ordering::Relaxed)) {
                    self.node.tick();
                }
                self.ticks += 1;
                self.status.ticks.store(self.ticks, Ordering::Relaxed);
                next_tick += tick;
                if next_tick < now {
                    next_tick = now + tick; // fell behind; do not burst
                }
                self.tick_due = next_tick;
                self.expire();
                if self.ticks.is_multiple_of(FOUND_PROBE_TICKS) {
                    self.probe_silent_voters();
                }
                // Reads released by `HoldReads` (test failpoint).
                self.serve_reads();
                let behind = std::mem::replace(&mut ticked, true);
                match behind.then(|| rx.try_recv()) {
                    Some(Ok(ev)) => Some(ev),
                    Some(Err(TryRecvError::Disconnected)) => break,
                    Some(Err(TryRecvError::Empty)) | None => None,
                }
            } else if self.apply_left {
                // Committed entries still to apply: take what is queued,
                // but do not wait for it.
                ticked = false;
                match rx.try_recv() {
                    Ok(ev) => Some(ev),
                    Err(TryRecvError::Disconnected) => break,
                    Err(TryRecvError::Empty) => None,
                }
            } else {
                ticked = false;
                match super::rt::recv_timeout(&rx, next_tick - now) {
                    Ok(ev) => Some(ev),
                    Err(RecvTimeoutError::Disconnected) => break,
                    Err(RecvTimeoutError::Timeout) => None,
                }
            };
            {
                // Drain whatever else is queued so one persist + sync below
                // covers the whole batch instead of one fsync per message.
                let mut shutdown = false;
                let mut n = 0;
                let mut next = first;
                while let Some(ev) = next {
                    match ev {
                        Event::Raft(m, from_addr) => self.receive_raft(m, from_addr),
                        Event::Client(req, replier, at) => {
                            self.status.admission.taken();
                            self.handle_client(req, replier, at)
                        }
                        Event::Wake => {}
                        Event::Shutdown => {
                            shutdown = true;
                            break;
                        }
                    }
                    n += 1;
                    // Bounded by count and by the clock: a deep queue must
                    // not hold off the next tick (a leader's heartbeats).
                    next = if n < 1024 && super::rt::now() < next_tick {
                        rx.try_recv().ok()
                    } else {
                        None
                    };
                }
                if shutdown {
                    break;
                }
            }
            self.release_held_raft();
            self.issue_reads();
            // Up to 4 rounds, but none started once the next tick is due:
            // with applying bounded, a round is short, and the tick (a
            // leader's heartbeats) comes first.
            let mut rounds = 0;
            let mut late_rounds = 0u64;
            while self.node.has_ready()
                && rounds < 4
                && (rounds == 0 || super::rt::now() < self.tick_due)
            {
                if super::rt::now() >= self.tick_due {
                    late_rounds += 1;
                }
                self.process_ready();
                rounds += 1;
            }
            self.status
                .late_rounds_peak
                .fetch_max(late_rounds, Ordering::Relaxed);
            // For the connections' readers (`Admission::pending_writes`).
            self.status
                .admission
                .pending_writes
                .store(self.writes.len() as u64, Ordering::Relaxed);
        }
        // Drop the engine cleanly (threads joined); the log is already synced.
        self.db.take();
    }

    fn handle_client(&mut self, req: Request, replier: Replier, received: Instant) {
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
        if let RequestKind::ClockSkew { .. } | RequestKind::HoldReads { .. } = &req.kind {
            // Only the transport applies a clock step or a read hold (`Inbox::request`,
            // and only with chaos on); it answers the request before it
            // reaches a server. Anything else is refused here, never applied.
            replier.reply(&Response {
                id,
                body: ResponseBody::Error("fault injection is applied by the transport".into()),
            });
            return;
        }
        // The meta group serves the shard map and the admin requests that
        // manage its membership; data shards never serve the map.
        let map_req = matches!(req.kind, RequestKind::MapCas { .. } | RequestKind::MapGet);
        let meta_ok = map_req
            || matches!(
                req.kind,
                RequestKind::Status
                    | RequestKind::ConfChange { .. }
                    | RequestKind::TransferLeader { .. }
                    | RequestKind::Retire
            );
        let refused = if self.shard == META_SHARD && !meta_ok {
            Some("the meta group serves only the shard map")
        } else if self.shard != META_SHARD && map_req {
            Some("not the meta group")
        } else {
            None
        };
        if let Some(why) = refused {
            replier.reply(&Response {
                id,
                body: ResponseBody::Error(why.into()),
            });
            return;
        }
        // No separator inside either: a plain key must not alias a
        // transactional row (see `txn`).
        let bad_key = |k: &[u8]| {
            k.is_empty() || k.starts_with(&META_PREFIX[..2]) || k.windows(2).any(|w| w == txn::SEP)
        };
        let bounds = self.db().bounds();
        let reject = |body: ResponseBody| replier.reply(&Response { id, body });
        // Requests answered locally, whatever the role.
        match &req.kind {
            RequestKind::Status => {
                // A replica never reports an applied index its engine
                // does not hold: that is the shape of "caught up, serving
                // old data".
                let body = match self.engine_behind() {
                    None => ResponseBody::Status(Box::new(self.status_info())),
                    Some(why) => ResponseBody::Error(why),
                };
                reject(body);
                return;
            }
            // Clients rotate to another replica on NotLeader(None).
            _ if self.retired => {
                reject(ResponseBody::NotLeader(None));
                return;
            }
            RequestKind::Describe => {
                reject(ResponseBody::WrongShard {
                    shard: self.shard,
                    start: bounds.start.clone(),
                    end: bounds.end.clone(),
                    addrs: self.shard_addrs(self.shard),
                });
                return;
            }
            RequestKind::HostShard { shard } => {
                let body = match &self.on_split {
                    // Its replicas are not hosted by a node's shard set.
                    Some(_) if *shard == META_SHARD => {
                        ResponseBody::Error("the meta group's id is reserved".into())
                    }
                    Some(tx) => {
                        let _ = tx.send(NodeEvent::Host { shard: *shard });
                        ResponseBody::Ok
                    }
                    None => ResponseBody::Error("sharding disabled on this node".into()),
                };
                reject(body);
                return;
            }
            RequestKind::FoundReplica { shard, term } => {
                match &self.on_split {
                    Some(_) if *shard == META_SHARD => reject(ResponseBody::Error(
                        "the meta group's id is reserved".into(),
                    )),
                    Some(tx) => {
                        // Answered by the node once it has decided.
                        let _ = tx.send(NodeEvent::Found {
                            shard: *shard,
                            term: *term,
                            id,
                            replier: replier.clone(),
                            confirmed: false,
                        });
                    }
                    None => reject(ResponseBody::Error("sharding disabled on this node".into())),
                }
                return;
            }
            RequestKind::Retire => {
                // A live group's leader is never a legitimate target: moves
                // transfer leadership off the source first, and a merged
                // shard is frozen. Guards against a stale admin map.
                if self.frozen.is_none() && self.is_member() && self.node.is_leader() {
                    reject(ResponseBody::Error(
                        "refusing to retire the leader of a live group".into(),
                    ));
                    return;
                }
                self.retire();
                reject(ResponseBody::Ok);
                return;
            }
            RequestKind::TransferLeader { to } => {
                if !self.node.is_leader() {
                    reject(ResponseBody::NotLeader(self.leader_hint()));
                } else {
                    self.node.transfer_leader(*to);
                    reject(ResponseBody::Ok);
                }
                return;
            }
            RequestKind::ConfChange { kind, node, addr } => {
                if !self.node.is_leader() {
                    reject(ResponseBody::NotLeader(self.leader_hint()));
                    return;
                }
                if self.node.has_pending_conf() {
                    reject(ResponseBody::Error("membership change in progress".into()));
                    return;
                }
                // Raft's rule: a new leader proposes no membership change
                // until it has committed an entry of its own term. Here a
                // change takes effect when applied, so wait until the
                // leader has applied its own no-op: before that, a change
                // an earlier leader committed may not be in effect here,
                // and the core's one-at-a-time guard (`has_pending_conf`)
                // starts over at election. "in progress": the admin retries.
                if !self.node.leader_caught_up() {
                    reject(ResponseBody::Error(
                        "new leader has not applied its own no-op: membership change in progress"
                            .into(),
                    ));
                    return;
                }
                let kind = match kind {
                    0 => ConfChangeKind::AddVoter,
                    1 => ConfChangeKind::AddLearner,
                    2 => ConfChangeKind::RemoveNode,
                    _ => {
                        reject(ResponseBody::Error("bad conf change kind".into()));
                        return;
                    }
                };
                if kind != ConfChangeKind::RemoveNode && addr.is_empty() {
                    reject(ResponseBody::Error(
                        "adding a node needs its address".into(),
                    ));
                    return;
                }
                let req_id = self.next_req;
                self.next_req += 1;
                let mut ctx = Vec::new();
                put_varint(&mut ctx, self.id);
                put_varint(&mut ctx, req_id);
                put_bytes(&mut ctx, addr.as_bytes());
                let cc = ConfChange { kind, node: *node };
                if !self.node.propose_conf_change_with_context(cc, ctx) {
                    reject(ResponseBody::NotLeader(self.leader_hint()));
                    return;
                }
                let deadline = self.ticks + self.request_timeout_ticks;
                self.writes.insert(
                    req_id,
                    PendingWrite {
                        replier,
                        client_id: id,
                        deadline,
                    },
                );
                return;
            }
            _ => {}
        }
        // A frozen shard serves reads but no writes; writers retry and, once
        // the merge is done, are sent to the shard that absorbed it.
        // Writes are validated against the leader's state only: a lagging
        // follower must redirect, not reject (it may not have applied the
        // MergeBegin an Ingest depends on, or the split a Split follows).
        let is_write = matches!(
            req.kind,
            RequestKind::Put { .. }
                | RequestKind::Delete { .. }
                | RequestKind::Split { .. }
                | RequestKind::Freeze { .. }
                | RequestKind::MergeBegin { .. }
                | RequestKind::Ingest { .. }
                | RequestKind::MergeEnd { .. }
                | RequestKind::MapCas { .. }
        ) || matches!(&req.kind, RequestKind::Txn(op) if op.is_write());
        if is_write && !self.node.is_leader() {
            replier.reply(&Response {
                id,
                body: ResponseBody::NotLeader(self.leader_hint()),
            });
            return;
        }
        // A new leader decides admission (bounds, freeze and merge state)
        // from its applied state, which may lag entries an earlier leader
        // committed and acknowledged (a MergeBegin, say). Until it has
        // applied its own no-op, ask the client to retry.
        if is_write && !self.node.leader_caught_up() {
            replier.reply(&Response {
                id,
                body: ResponseBody::Timeout,
            });
            return;
        }
        // A frozen shard serves nothing but the admin's export: once the
        // left neighbour starts serving the range, a read here could be
        // stale, and a write here would be lost.
        //
        // An export of a shard that is not frozen is refused in
        // `serve_reads`, not here: this replica may be a follower that has
        // not applied a Freeze the leader already acknowledged. Its read
        // index covers that Freeze, so by serve time it knows.
        //
        // Malformed keys are refused first; then where the request's keys
        // stand on this replica (`placement`: frozen, being absorbed, or
        // outside the bounds), by the same rules `serve_reads` applies
        // again to a read when it is served.
        match &req.kind {
            RequestKind::Put { key, .. }
            | RequestKind::Delete { key }
            | RequestKind::Get { key }
                if bad_key(key) =>
            {
                reject(ResponseBody::Error("invalid key".into()));
                return;
            }
            RequestKind::Txn(TxnOp::Tso { .. }) if self.shard != 0 => {
                reject(ResponseBody::Error("timestamps come from shard 0".into()));
                return;
            }
            RequestKind::Txn(op) if op.keys().into_iter().any(|k| !txn::valid_key(k)) => {
                reject(ResponseBody::Error("invalid transaction key".into()));
                return;
            }
            _ => {}
        }
        if let Some(body) = self.placement(&req.kind, &bounds) {
            reject(body);
            return;
        }
        match &req.kind {
            RequestKind::Split { at, new_shard } => {
                if bad_key(at) {
                    reject(ResponseBody::Error("invalid split key".into()));
                    return;
                }
                if self.shard_root.is_none() {
                    reject(ResponseBody::Error("sharding disabled on this node".into()));
                    return;
                }
                // A resend of a split that already applied (its reply lost
                // to a leader change or a timeout, so the client sent it
                // again) is accepted before the range checks: applying it
                // moved this shard's end to `at`, so `at` now lies in the
                // new shard. Applying it again changes nothing
                // (`apply_split`).
                let already = self
                    .children
                    .iter()
                    .any(|c| c.id == *new_shard && c.start == *at);
                if !already {
                    if !bounds.contains(at) {
                        reject(self.wrong_shard(at, &bounds));
                        return;
                    }
                    if at == &bounds.start {
                        reject(ResponseBody::Error("split key equals shard start".into()));
                        return;
                    }
                    if *new_shard == self.shard || self.children.iter().any(|c| c.id == *new_shard)
                    {
                        reject(ResponseBody::Error("shard id already in use".into()));
                        return;
                    }
                    if *new_shard == META_SHARD {
                        reject(ResponseBody::Error(
                            "the meta group's id is reserved".into(),
                        ));
                        return;
                    }
                }
            }
            RequestKind::Freeze { into } => {
                if *into == self.shard {
                    reject(ResponseBody::Error(
                        "cannot merge a shard into itself".into(),
                    ));
                    return;
                }
                if self.merging.is_some() {
                    reject(ResponseBody::Error("shard is absorbing a neighbour".into()));
                    return;
                }
            }
            RequestKind::MergeBegin { right, end } => {
                if self.frozen.is_some() {
                    reject(ResponseBody::Error("shard is frozen".into()));
                    return;
                }
                // A resend of the merge in progress (its reply lost to a
                // leader change, or a re-run admin) is accepted before the
                // range checks: applying it already widened the bounds, to
                // the end of the key space when the right shard was the last.
                let already = self.merging.as_ref().is_some_and(|(_, r)| r == right);
                if bounds.end.is_empty() && !already {
                    reject(ResponseBody::Error("shard has no right neighbour".into()));
                    return;
                }
                if !already && !(end.is_empty() || end.as_slice() > bounds.end.as_slice()) {
                    reject(ResponseBody::Error(
                        "merge end must lie past this shard".into(),
                    ));
                    return;
                }
                if let Some((_, r)) = &self.merging {
                    if r != right {
                        reject(ResponseBody::Error("another merge is in progress".into()));
                        return;
                    }
                }
            }
            RequestKind::Ingest { kvs } => {
                let Some((old_end, _)) = &self.merging else {
                    reject(ResponseBody::Error("no merge in progress".into()));
                    return;
                };
                // A transaction's own rows hold the separator; they are
                // range-checked like any key (as Export chose them).
                if kvs.iter().any(|(k, v)| {
                    decode_session_row(k, v).is_none()
                        && ((bad_key(k) && !txn::is_row(k))
                            || k.as_slice() < old_end.as_slice()
                            || !bounds.contains(k))
                }) {
                    reject(ResponseBody::Error(
                        "ingest key outside the merged range".into(),
                    ));
                    return;
                }
            }
            RequestKind::MergeEnd { right } => {
                let ok = match &self.merging {
                    Some((_, r)) => r == right,
                    // Already finished: idempotent.
                    None => true,
                };
                if !ok {
                    reject(ResponseBody::Error(
                        "a different merge is in progress".into(),
                    ));
                    return;
                }
            }
            // Checked here, on the leader, so the log only holds a map
            // that decodes and an epoch that is the map's own. Whether it
            // applies is decided at apply time (`map_cas_conflict`).
            RequestKind::MapCas {
                expect_epoch,
                epoch,
                map,
            } => {
                match serde_json::from_slice::<ShardMap>(map) {
                    // A data shard with the meta group's id, or an allocator
                    // that would hand it out next, is never a valid map.
                    Ok(m)
                        if m.shards.iter().any(|d| d.id == META_SHARD)
                            || m.next_id == META_SHARD =>
                    {
                        reject(ResponseBody::Error(
                            "map uses the meta group's reserved shard id".into(),
                        ));
                        return;
                    }
                    Ok(m) if m.epoch == *epoch => {}
                    Ok(m) => {
                        reject(ResponseBody::Error(format!(
                            "map epoch {} differs from the request's {epoch}",
                            m.epoch
                        )));
                        return;
                    }
                    Err(e) => {
                        reject(ResponseBody::Error(format!("map undecodable: {e}")));
                        return;
                    }
                }
                // It could never apply: either the stored epoch is not
                // `expect_epoch`, or it is and the new one does not exceed it.
                if *epoch <= *expect_epoch {
                    reject(ResponseBody::Error(format!(
                        "new map epoch {epoch} must be above the expected epoch {expect_epoch}"
                    )));
                    return;
                }
            }
            // Decided whole by the checks above.
            RequestKind::Put { .. }
            | RequestKind::Delete { .. }
            | RequestKind::Get { .. }
            | RequestKind::Scan { .. }
            | RequestKind::Export { .. }
            | RequestKind::Txn(_) => {}
            RequestKind::MapGet
            | RequestKind::Chaos { .. }
            | RequestKind::ClockSkew { .. }
            | RequestKind::HoldReads { .. }
            | RequestKind::Status
            | RequestKind::Describe
            | RequestKind::HostShard { .. }
            | RequestKind::FoundReplica { .. }
            | RequestKind::Retire
            | RequestKind::TransferLeader { .. }
            | RequestKind::ConfChange { .. } => {}
        }
        let hold = match &req.kind {
            RequestKind::Txn(op) if op.is_hold() => Some(op.clone()),
            _ => None,
        };
        if let Some(op) = hold {
            self.handle_hold(id, op, replier);
            return;
        }
        if !is_write && self.node.soft_state().leader.is_none() {
            replier.reply(&Response {
                id,
                body: ResponseBody::NotLeader(None),
            });
            return;
        }
        // Admission: a leader past its pending-write bound refuses a client
        // write before proposing it. (A follower's propose fails below and
        // answers NotLeader, which routes the client.)
        if is_write
            && req.kind.is_client_write()
            && self.writes.len() >= MAX_PENDING_WRITES
            && self.node.is_leader()
        {
            self.status.refused_writes.fetch_add(1, Ordering::Relaxed);
            replier.reply(&Response {
                id,
                body: ResponseBody::Overloaded,
            });
            return;
        }
        let req_id = self.next_req;
        self.next_req += 1;
        let deadline = self.ticks + self.request_timeout_ticks;
        if is_write {
            let session = match req.kind {
                RequestKind::Put { .. }
                | RequestKind::Delete { .. }
                | RequestKind::MapCas { .. } => req.session,
                _ => None,
            };
            let ops = match req.kind {
                RequestKind::Put { key, value } => vec![Op::Put { key, value }],
                RequestKind::Delete { key } => vec![Op::Delete { key }],
                RequestKind::Split { at, new_shard } => vec![Op::Split { at, new_shard }],
                RequestKind::Freeze { into } => vec![Op::Freeze { into }],
                RequestKind::MergeBegin { right, end } => vec![Op::MergeBegin { right, end }],
                RequestKind::Ingest { kvs } => kvs
                    .into_iter()
                    .map(|(key, value)| match decode_session_row(&key, &value) {
                        Some((id, seq, _)) => Op::SessionMax { id, seq },
                        None => Op::Put { key, value },
                    })
                    .collect(),
                RequestKind::MergeEnd { right } => vec![Op::MergeEnd { right }],
                RequestKind::Txn(TxnOp::Tso { .. }) => {
                    vec![Op::Txn(TxnOp::Tso {
                        now_ms: tso_now_ms(),
                    })]
                }
                RequestKind::Txn(op) => vec![Op::Txn(op)],
                RequestKind::MapCas {
                    expect_epoch,
                    epoch,
                    map,
                } => vec![Op::MapCas {
                    expect_epoch,
                    epoch,
                    map,
                }],
                _ => unreachable!(),
            };
            let cmd = Command {
                proposer: self.id,
                req_id,
                ops,
                session,
            };
            if self.trace.is_some() {
                let what: Vec<String> = cmd.ops.iter().map(trace::op).collect();
                let leader = self.node.is_leader();
                tr!(
                    self,
                    "shard={} propose req={req_id} client={id} leader={leader} {}",
                    self.shard,
                    what.join("; ")
                );
            }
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
            self.status
                .pending_writes_peak
                .fetch_max(self.writes.len() as u64, Ordering::Relaxed);
            self.status
                .admission
                .pending_writes
                .store(self.writes.len() as u64, Ordering::Relaxed);
        } else {
            // Negative control for the linear campaigns: serve from this
            // node's own applied state, with no ReadIndex round, so a
            // lagging follower or a deposed leader answers stale reads.
            let local = crate::broken("local-reads");
            if !local {
                self.status.reads_admitted.fetch_add(1, Ordering::Relaxed);
                self.unissued.push(req_id);
            }
            self.reads.insert(
                req_id,
                PendingRead {
                    replier,
                    request: req,
                    deadline,
                    index: local.then_some(self.applied),
                    received,
                    issued: super::rt::now(),
                    confirmed: local.then(super::rt::now),
                },
            );
            if local {
                // Fired: served without the round the correct path takes.
                crate::broken_fired(if self.node.is_leader() {
                    "local-reads (leader)"
                } else {
                    "local-reads (follower)"
                });
                self.serve_reads();
            }
        }
    }

    /// A row-hold request (`rowhold`). Only the leader keeps holds, and it
    /// answers from memory: nothing is logged and no read index is taken,
    /// because a hold is advice and prewrite still decides.
    fn handle_hold(&mut self, id: u64, op: TxnOp, replier: Replier) {
        if !self.node.is_leader() {
            replier.reply(&Response {
                id,
                body: ResponseBody::NotLeader(self.leader_hint()),
            });
            return;
        }
        let now = self.ticks;
        let settled = match op {
            TxnOp::Hold {
                owner,
                keys,
                ttl_ms,
                wait_ms,
            } => {
                let (ttl, wait) =
                    hold_ticks(ttl_ms, wait_ms, self.tick_ms, self.request_timeout_ticks);
                self.holds
                    .acquire(owner, keys, ttl, now + wait, now, (replier, id))
            }
            TxnOp::Release { owner, keys } => {
                let settled = self.holds.release(owner, &keys, now);
                replier.reply(&Response {
                    id,
                    body: ResponseBody::Txn(TxnReply::Outcome(Outcome::Ok)),
                });
                settled
            }
            _ => return,
        };
        self.answer_holds(settled);
    }

    fn publish_holds(&self) {
        let s = &self.status;
        s.row_holds
            .store(self.holds.holds() as u64, Ordering::Relaxed);
        s.row_hold_waiters
            .store(self.holds.waiters() as u64, Ordering::Relaxed);
    }

    /// Answer the hold requests a step of the table settled.
    fn answer_holds(&self, settled: Settled<(Replier, u64)>) {
        self.publish_holds();
        for (outcome, who) in [
            (Outcome::Ok, settled.granted),
            (Outcome::Aborted, settled.timed_out),
        ] {
            for (replier, id) in who {
                replier.reply(&Response {
                    id,
                    body: ResponseBody::Txn(TxnReply::Outcome(outcome.clone())),
                });
            }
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

    fn status_info(&self) -> StatusInfo {
        let cs = self.node.conf_state();
        let b = self.db.as_ref().map(|d| d.bounds()).unwrap_or_default();
        let progress = if self.node.is_leader() {
            cs.voters
                .iter()
                .chain(cs.learners.iter())
                .filter_map(|n| self.node.progress(*n).map(|(m, _)| (*n, m)))
                .collect()
        } else {
            Vec::new()
        };
        let (approx_bytes, split_key) = match self.db.as_ref() {
            Some(d) => (
                d.approximate_size(),
                // Cut back to the user key, so one key's transactional
                // rows never straddle two shards (empty: no usable key).
                d.approximate_split_key()
                    .ok()
                    .flatten()
                    .map(|k| match k.windows(2).position(|w| w == txn::SEP) {
                        Some(i) => k[..i].to_vec(),
                        None => k,
                    })
                    .unwrap_or_default(),
            ),
            None => (0, Vec::new()),
        };
        StatusInfo {
            shard: self.shard,
            id: self.id,
            term: self.node.term(),
            leader: self.node.soft_state().leader.unwrap_or(0),
            // Only once this leader has applied its own term's first entry:
            // before that its applied state (bounds, freeze and merge state)
            // may lag entries an earlier leader committed and acknowledged
            // (a split, say), and an admin deciding from it would act on a
            // range the group no longer has.
            is_leader: self.node.leader_caught_up(),
            applied: self.applied,
            commit: self.node.committed_index(),
            voters: cs.voters,
            learners: cs.learners,
            progress,
            start: b.start,
            end: b.end,
            approx_bytes,
            split_key,
            frozen: self.frozen.is_some(),
            reads: self.read_stats,
            merging: self.merging.is_some(),
            cluster: self.cluster,
        }
    }

    fn retire(&mut self) {
        if self.retired {
            return;
        }
        // The node's tombstone for this shard, synced before anyone hears
        // of the retire: the node must never found this replica again
        // from nothing (`node::tombstone_path`).
        if let Some(root) = &self.shard_root {
            if let Err(e) = super::node::write_tombstone(root, self.shard, self.node.term()) {
                super::rt::fail_stop(&format!(
                    "rkv-{} shard {}: cannot write the retire tombstone: {e}",
                    self.id, self.shard
                ));
            }
        }
        self.retired = true;
        for (_, w) in std::mem::take(&mut self.writes) {
            w.replier.reply(&Response {
                id: w.client_id,
                body: ResponseBody::Error("replica retired".into()),
            });
        }
        if let Some(tx) = &self.on_split {
            let _ = tx.send(NodeEvent::Retired { shard: self.shard });
        }
    }

    /// Leader only: ask the node of each voter that has acknowledged
    /// nothing at this probe and the one before to found its replica. A
    /// voter whose node is down costs a refused connection; one whose node
    /// hosts the replica, an `Ok`. See `RequestKind::FoundReplica`.
    fn probe_silent_voters(&mut self) {
        let probes = may_probe(
            self.node.leader_caught_up(),
            self.frozen.is_some(),
            self.retired,
            self.on_split.is_some(),
            self.shard,
        );
        let (silent, ask) = if probes {
            silent_voters(
                self.id,
                &self.node.conf_state().voters,
                |v| self.node.progress(v).map(|(m, _)| m),
                &self.silent,
            )
        } else {
            (Vec::new(), Vec::new())
        };
        let targets: Vec<String> = ask
            .iter()
            .filter_map(|v| shard_addr(self.bases.get(v)?, 0))
            .collect();
        self.silent = silent;
        if targets.is_empty() || self.probing.swap(true, Ordering::AcqRel) {
            return;
        }
        let (shard, term, cluster) = (self.shard, self.node.term(), self.cluster);
        let probing = self.probing.clone();
        let spawned = super::rt::spawn(format!("rkv-found-{}-{shard}", self.id), move || {
            for addr in targets {
                let mut c = super::Client::new(vec![addr]);
                c.timeout = Duration::from_secs(1);
                c.rpc_timeout = Duration::from_secs(10);
                c.cluster = cluster;
                let _ = c.call(RequestKind::FoundReplica { shard, term });
            }
            probing.store(false, Ordering::Release);
        });
        if spawned.is_err() {
            self.probing.store(false, Ordering::Release);
        }
    }

    fn persist_nodes(&self) {
        if let Err(e) = self.db().put(META_NODES, &encode_nodes(&self.bases)) {
            eprintln!("rkv-{}: persist members: {e}", self.id);
        }
    }

    /// Apply a membership change; `ctx` is `proposer | req id | address`.
    /// Reach a sender we have no address for at the address its message
    /// named. A replica that joins knowing only some members (`rkv server
    /// --join` with the founders as peers) is sent appends by whoever
    /// leads, but could not answer a leader it had no address for, and the
    /// conf-change entries that carry the address never arrived: the
    /// learner stayed at applied 0 (Dec 4 TPC-C setups, 7 of 8). Addresses
    /// from conf changes still win: this only fills a gap.
    ///
    /// The peer port is unauthenticated, so this is bounded. A replica
    /// that has a membership only learns addresses of its members. A
    /// joiner with none yet (it cannot apply the entries that would give
    /// it one) keeps a single learned address: the current leader's, taken
    /// from a leader message (append, heartbeat, snapshot) at its term or
    /// newer. It never replaces an address it already has, a newer-term
    /// leader replaces the learned one, and a conf change for that peer
    /// supersedes it. So spoofed frames cannot redirect a known peer or
    /// make this replica start more than one extra sender thread.
    fn learn_peer(&mut self, m: &Message, addr: &str) {
        let cs = self.node.conf_state();
        let members: Vec<NodeId> = cs
            .voters
            .iter()
            .chain(&cs.learners)
            .copied()
            .filter(|id| *id != self.id)
            .collect();
        let known = self.peers.addr(m.from).is_some();
        match may_learn(
            m,
            self.id,
            self.node.term(),
            addr,
            known,
            &members,
            self.learned,
        ) {
            Learn::No => return,
            Learn::Replace(old) => {
                self.peers.remove(old);
            }
            Learn::Yes => {}
        }
        tr!(self, "shard={} learn peer {} at {addr}", self.shard, m.from);
        self.peers.set(m.from, addr);
        self.learned = Some((m.from, m.term));
    }

    fn apply_membership(&mut self, cc: ConfChange, ctx: &[u8], index: u64) {
        let mut p = 0;
        let proposer = get_varint(ctx, &mut p).unwrap_or(0);
        let req_id = get_varint(ctx, &mut p).unwrap_or(0);
        let addr = get_bytes(ctx, &mut p)
            .map(|a| String::from_utf8_lossy(a).into_owned())
            .unwrap_or_default();
        self.node.apply_conf_change(cc);
        match cc.kind {
            ConfChangeKind::AddVoter | ConfChangeKind::AddLearner => {
                if self.learned.is_some_and(|(id, _)| id == cc.node) {
                    self.learned = None;
                }
                if !addr.is_empty() {
                    self.bases.insert(cc.node, addr.clone());
                    if let Some(a) = shard_addr(&addr, self.shard) {
                        self.peers.set(cc.node, &a);
                    }
                }
            }
            ConfChangeKind::RemoveNode => {
                if self.learned.is_some_and(|(id, _)| id == cc.node) {
                    self.learned = None;
                }
                self.bases.remove(&cc.node);
                if cc.node != self.id {
                    self.peers.remove(cc.node);
                }
            }
        }
        self.persist_nodes();
        if proposer == self.id {
            if let Some(w) = self.writes.remove(&req_id) {
                w.replier.reply(&Response {
                    id: w.client_id,
                    body: ResponseBody::Ok,
                });
            }
        }
        if cc.kind == ConfChangeKind::RemoveNode && cc.node == self.id {
            self.removed_at = Some(index);
        }
    }

    /// After an apply: retire on this node's own removal once it is sure
    /// no later entry adds the node again. A replica moved back to a node
    /// that once hosted the shard replays the group's log from its start,
    /// its own earlier removal included, often in batches whose commit is
    /// clamped below the entry that adds it again: it waits until it has
    /// applied everything a leader has told it is committed, and retires
    /// only if no add followed. A removal whose commit it never fully
    /// hears is left to the admin's `Retire`.
    fn retire_if_removed(&mut self) {
        let Some(at) = self.removed_at else {
            return;
        };
        if self.added_after(at) {
            self.removed_at = None;
        } else if self.node.committed_index() >= self.leader_commit {
            self.removed_at = None;
            self.retire();
        }
    }

    /// Whether a committed entry after `index` adds this node again.
    fn added_after(&self, index: u64) -> bool {
        let hi = self.node.committed_index();
        let lo = (index + 1).max(self.storage.first_index());
        if hi < lo {
            return false;
        }
        self.storage
            .entries(lo, hi + 1)
            .is_ok_and(|es| adds_node(&es, self.id))
    }

    fn apply_freeze(&mut self, into: u64) -> crate::Result<()> {
        self.frozen = Some(into);
        self.db().put(META_FROZEN, &into.to_le_bytes())
    }

    fn apply_merge_begin(&mut self, right: u64, end: &[u8]) -> crate::Result<()> {
        let marker = self
            .db()
            .get(META_MERGING)?
            .and_then(|v| decode_merging_phase(&v));
        let old_end = match marker {
            Some((old_end, r, true)) if r == right => {
                self.merging = Some((old_end, right));
                return Ok(());
            }
            // A crash between the marker and the end of the purge.
            Some((old_end, r, false)) if r == right => old_end,
            Some(_) => {
                return Err(crate::Error::InvalidArgument(
                    "another merge is in progress".into(),
                ))
            }
            None => {
                let b = self.db().bounds();
                if b.end.is_empty() || (!end.is_empty() && end <= b.end.as_slice()) {
                    // Finished earlier: MergeEnd already cleared the marker.
                    return Ok(());
                }
                let old_end = b.end.clone();
                self.db()
                    .put(META_MERGING, &encode_merging(&old_end, right, false))?;
                old_end
            }
        };
        let b = self.db().bounds();
        if b.end != end {
            self.db().set_bounds(Bounds {
                start: b.start,
                end: end.to_vec(),
            })?;
        }
        // The split left this shard's tables holding the absorbed range as
        // it was at split time; widening the bounds just made those rows
        // visible again. Delete them before the right shard's rows arrive,
        // or anything the right shard deleted since the split comes back.
        self.purge_range(&old_end, end)?;
        self.db()
            .put(META_MERGING, &encode_merging(&old_end, right, true))?;
        self.merging = Some((old_end, right));
        Ok(())
    }

    /// Delete every visible key in `[start, end)` (empty end: unbounded).
    /// Deterministic across replicas: they all hold the same logical data.
    fn purge_range(&self, start: &[u8], end: &[u8]) -> crate::Result<()> {
        const CHUNK: usize = 10_000;
        let end_opt = if end.is_empty() { None } else { Some(end) };
        let mut cursor = start.to_vec();
        loop {
            let mut keys = Vec::new();
            for kv in self.db().scan(Some(&cursor), end_opt)? {
                let (k, _) = kv?;
                if k.starts_with(&META_PREFIX[..2]) {
                    continue;
                }
                keys.push(k);
                if keys.len() == CHUNK {
                    break;
                }
            }
            let n = keys.len();
            if let Some(last) = keys.last() {
                cursor = last.clone();
                cursor.push(0);
            }
            if n > 0 {
                self.db()
                    .write_batch(keys.into_iter().map(WriteOp::Delete).collect())?;
            }
            if n < CHUNK {
                return Ok(());
            }
        }
    }

    fn apply_merge_end(&mut self, right: u64) -> crate::Result<()> {
        if self.merging.as_ref().is_some_and(|(_, r)| *r == right) {
            self.merging = None;
            self.db().delete(META_MERGING)?;
        }
        if self.children.iter().any(|c| c.id == right) {
            self.children.retain(|c| c.id != right);
            self.db()
                .put(META_CHILDREN, &encode_children(&self.children))?;
        }
        Ok(())
    }

    /// Apply a meta-group CAS (`Op::MapCas`), the entry at log `index`,
    /// by [`map_cas_outcome`]. Reads only the stored map row and the
    /// session row, which every replica has the same at this log position
    /// (on a replay, see below).
    ///
    /// The map row and `session`'s row go in one engine batch, map row
    /// first. Entries replay after a crash: the applied marker is written
    /// after the whole batch of entries. The map row names the entry that
    /// installed it, so a replay is never judged against a map it did not
    /// see. The entry that installed it records its session if a torn
    /// write lost it (the batch is one `write(2)` of separately
    /// checksummed WAL records) and changes nothing else; an earlier entry
    /// writes nothing at all, and its caller must not record its session
    /// either.
    fn apply_map_cas(
        &self,
        expect: u64,
        epoch: u64,
        map: &[u8],
        index: u64,
        session: Option<super::command::Session>,
    ) -> crate::Result<MapCasApplied> {
        let (current, installed_at) = match self.db().get(META_MAP)? {
            None => (0, 0),
            Some(v) => decode_map_row(&v)
                .map(|(e, i, _)| (e, i))
                .ok_or_else(|| crate::Error::Corruption("stored shard map row too short".into()))?,
        };
        let mut outcome = map_cas_outcome(current, installed_at, index, expect, epoch);
        // Negative control for the jepsen meta mode's map checks: a meta
        // group that installs a CAS whatever epoch it expected, so an
        // admin that lost a race overwrites the winner's map.
        if matches!(outcome, MapCasApplied::Conflict(_)) && crate::broken("map-cas-overwrites") {
            crate::broken_fired("map-cas-overwrites");
            outcome = MapCasApplied::Installed;
        }
        let mut ops = Vec::new();
        match outcome {
            MapCasApplied::Superseded | MapCasApplied::Conflict(_) => return Ok(outcome),
            MapCasApplied::Installed => ops.push(WriteOp::Put(
                META_MAP.to_vec(),
                encode_map_row(epoch, index, map),
            )),
            MapCasApplied::Replayed => {}
        }
        if let Some(s) = session {
            ops.extend(self.session_ops(s.id, s.seq, index)?);
        }
        self.db().write_batch(ops)?;
        Ok(outcome)
    }

    fn is_member(&self) -> bool {
        let cs = self.node.conf_state();
        cs.voters.contains(&self.id) || cs.learners.contains(&self.id)
    }

    /// Where `kind`'s keys stand on this replica, with `bounds` its applied
    /// bounds: the refusal, or `None` if it may go ahead. Admission
    /// (`handle_client`) and serving a read admitted earlier
    /// (`serve_reads`) both decide by this, so the two cannot drift apart:
    /// once they did, and a read admitted before a split and a merge's
    /// `MergeBegin` read the purged range at serve time.
    ///
    /// In order: a frozen shard serves nothing but the admin's export;
    /// the range a merge is absorbing is not ready until `MergeEnd`
    /// (`Timeout`, so the client asks again); keys outside the bounds are
    /// redirected (`WrongShard`), including a scan that would be clipped
    /// at this shard's end. A split's own range checks stay in admission
    /// (a resent split that already applied is accepted).
    fn placement(&self, kind: &RequestKind, bounds: &Bounds) -> Option<ResponseBody> {
        if let Some(into) = self.frozen {
            if matches!(
                kind,
                RequestKind::Put { .. }
                    | RequestKind::Delete { .. }
                    | RequestKind::Split { .. }
                    | RequestKind::Get { .. }
                    | RequestKind::Scan { .. }
                    | RequestKind::Txn(_)
            ) {
                return Some(ResponseBody::Frozen { into });
            }
        }
        if self.touches_absorbed_range(kind) {
            return Some(ResponseBody::Timeout);
        }
        self.outside_bounds(kind, bounds)
    }

    /// `kind` touches the range this shard is absorbing from its right
    /// neighbour (`MergeBegin` applied, `MergeEnd` not yet). `MergeBegin`
    /// widens the bounds over that range and purges the rows the split
    /// left there before the neighbour's rows arrive, so the bounds alone
    /// say nothing about whether a key there can be read yet.
    fn touches_absorbed_range(&self, kind: &RequestKind) -> bool {
        let Some((old_end, _)) = &self.merging else {
            return false;
        };
        let in_merge = |k: &[u8]| k >= old_end.as_slice();
        match kind {
            RequestKind::Put { key, .. }
            | RequestKind::Delete { key }
            | RequestKind::Get { key } => in_merge(key),
            RequestKind::Scan { end, .. } => end.is_empty() || end.as_slice() > old_end.as_slice(),
            RequestKind::Split { .. } => true,
            RequestKind::Txn(op) => op.keys().into_iter().any(in_merge),
            _ => false,
        }
    }

    /// The redirect for a request whose keys are not all inside `bounds`.
    fn outside_bounds(&self, kind: &RequestKind, bounds: &Bounds) -> Option<ResponseBody> {
        match kind {
            RequestKind::Put { key, .. }
            | RequestKind::Delete { key }
            | RequestKind::Get { key } => {
                (!bounds.contains(key)).then(|| self.wrong_shard(key, bounds))
            }
            // The session table is not a key range.
            RequestKind::Export { start, end, .. }
                if start.as_slice() == META_SESSION && end.as_slice() == META_SESSION_END =>
            {
                None
            }
            RequestKind::Scan { start, end, .. } | RequestKind::Export { start, end, .. } => {
                if !bounds.contains(start) {
                    Some(self.wrong_shard(start, bounds))
                } else if !bounds.end.is_empty() && (end.is_empty() || end > &bounds.end) {
                    Some(self.wrong_shard(&bounds.end, bounds))
                } else {
                    None
                }
            }
            RequestKind::Txn(op) => op
                .keys()
                .into_iter()
                .find(|k| !bounds.contains(k))
                .map(|k| self.wrong_shard(k, bounds)),
            _ => None,
        }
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
                let _ = tx.send(NodeEvent::Child { shard, dir });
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
        let members = {
            let cs = self.node.conf_state();
            let mut m = cs.voters;
            m.extend(cs.learners);
            m.sort_unstable();
            m
        };
        if !self.is_member() {
            // Replaying history before this replica joined: it is not a
            // member of the child group, so keep only its own half.
            if bounds.contains(at) && at != bounds.start.as_slice() {
                self.db().set_bounds(Bounds {
                    start: bounds.start.clone(),
                    end: at.to_vec(),
                })?;
            }
            return self.remember_child(ChildShard {
                id: new_shard,
                start: at.to_vec(),
                end: child_end,
                members,
            });
        }
        let dirs = SHARD_DIRS.lock();
        if new_dir.exists() && bounds.contains(at) && at != bounds.start.as_slice() {
            // The child directory came first: the node founded an empty
            // replica of the child on its leader's request, and it catches
            // up from that leader. Keep only this shard's own half.
            let _ = std::fs::remove_dir_all(&tmp);
            self.db().set_bounds(Bounds {
                start: bounds.start.clone(),
                end: at.to_vec(),
            })?;
        } else if bounds.contains(at) && at != bounds.start.as_slice() {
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
        drop(dirs);
        self.remember_child(ChildShard {
            id: new_shard,
            start: at.to_vec(),
            end: child_end,
            members,
        })?;
        self.announce_child(new_shard);
        Ok(())
    }

    /// Build a real snapshot from the engine, replacing the split placeholder.
    fn materialise_snapshot(&mut self) -> Option<Snapshot> {
        // The payload is the engine; it must hold what `applied` claims.
        if self.engine_behind().is_some() {
            return None;
        }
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
            // The payload is the engine now (applied), under an index that
            // may be older: the trace records both.
            self.trace_snapshot("snap-redata", cur.meta.index, &kvs);
            tr!(
                self,
                "shard={} snap-redata applied={}",
                self.shard,
                self.applied
            );
            return self.storage.set_snapshot_data(data).ok();
        }
        let snap = self
            .storage
            .create_snapshot(self.applied, conf, data)
            .ok()?;
        self.trace_snapshot("snap-create", self.applied, &kvs);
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
        let held = self.chaos.enabled && self.chaos.hold_reads.load(Ordering::Relaxed);
        // A read whose read index has applied is answered by `serve_reads`,
        // which runs right after this on every tick: expiring it here would
        // turn an answer into a `Timeout` and a resend, admitted afresh.
        // A ready read is past its deadline here only if `HoldReads` held
        // it, or a serve pass ran out of time before it (it is next).
        let applied = self.applied;
        let expired: Vec<u64> = self
            .reads
            .iter()
            .filter(|(_, r)| !held && r.deadline <= now)
            .filter(|(_, r)| !r.index.is_some_and(|i| i <= applied))
            .map(|(k, _)| *k)
            .collect();
        for k in expired {
            let r = self.reads.remove(&k).unwrap();
            r.replier.reply(&Response {
                id: r.request.id,
                body: ResponseBody::Timeout,
            });
        }
        // A round Raft dropped (no commit in the leader's term yet, a lost
        // message, a leader change) never confirms: forget it once none of
        // its reads is still pending.
        let reads = &self.reads;
        self.read_batches
            .retain(|_, ids| ids.iter().any(|id| reads.contains_key(id)));
        self.status
            .read_rounds
            .store(self.read_batches.len() as u64, Ordering::Relaxed);
        let settled = self.holds.tick(now);
        self.answer_holds(settled);
    }

    fn process_ready(&mut self) {
        let mut rd = self.node.ready();

        // 1. Persist, in order: snapshot, entries, hard state; then sync.
        if let Some(snap) = &rd.snapshot {
            // The core has moved to the snapshot already: a replica whose
            // log or engine did not follow would serve state older than
            // the index it reports, so a failure here stops it.
            if let Err(e) = self.storage.apply_snapshot(snap.clone()) {
                super::rt::fail_stop(&format!(
                    "rkv-{} shard {}: recording the snapshot at {} failed: {e:?}",
                    self.id, self.shard, snap.meta.index
                ));
            }
            failpoint("install-after-log");
            if let Err(e) = self.restore_engine(snap.meta.index, &snap.data) {
                super::rt::fail_stop(&format!(
                    "rkv-{} shard {}: installing the snapshot at {} failed: {e}",
                    self.id, self.shard, snap.meta.index
                ));
            }
            self.status
                .snapshots_installed
                .fetch_add(1, Ordering::Relaxed);
            if self.trace.is_some() {
                let tso = self.db().get(txn::TSO_KEY).ok().flatten().map_or(0, |v| {
                    u64::from_le_bytes(v[..8].try_into().unwrap_or([0; 8]))
                });
                tr!(
                    self,
                    "shard={} snap-install index={} tso={tso}",
                    self.shard,
                    snap.meta.index
                );
            }
        }
        // A write that failed must not be reported to the core as done
        // (`advance` below): it would count entries or a vote as durable
        // that may not be. Stop instead, as for a snapshot.
        if let Err(e) = self.storage.append(&rd.entries) {
            super::rt::fail_stop(&format!(
                "rkv-{} shard {}: raft log append failed: {e:?}",
                self.id, self.shard
            ));
        }
        if let Some(hs) = rd.hard_state {
            if let Err(e) = self.storage.set_hard_state(hs) {
                super::rt::fail_stop(&format!(
                    "rkv-{} shard {}: raft hard state write failed: {e:?}",
                    self.id, self.shard
                ));
            }
            self.status.term.store(hs.term, Ordering::Relaxed);
        }
        let stall = self.chaos.disk_stall_ms.load(Ordering::Relaxed);
        if stall > 0 {
            super::rt::sleep(Duration::from_millis(stall));
        }
        if let Err(e) = self.storage.sync() {
            super::rt::fail_stop(&format!(
                "rkv-{} shard {}: raft log sync failed: {e:?}",
                self.id, self.shard
            ));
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
            self.read_stats.msgs_out += 1;
        }

        // 3. Role changes.
        if let Some(ss) = rd.soft_state {
            self.status.role.store(ss.role as u8, Ordering::Relaxed);
            self.status
                .leader
                .store(ss.leader.unwrap_or(0), Ordering::Relaxed);
            let is_leader = ss.role == Role::Leader;
            if is_leader != self.was_leader {
                tr!(
                    self,
                    "shard={} role leader={is_leader} term={} applied={}",
                    self.shard,
                    self.status.term.load(Ordering::Relaxed),
                    self.applied
                );
            }
            if self.was_leader && !is_leader {
                let hint = ss.leader.and_then(|l| self.peers.addr(l).cloned());
                for (_, w) in std::mem::take(&mut self.writes) {
                    w.replier.reply(&Response {
                        id: w.client_id,
                        body: ResponseBody::NotLeader(hint.clone()),
                    });
                }
                // Holds stay with the replica that granted them: the new
                // leader starts with none, and the waiters ask it.
                for (replier, id) in self.holds.clear() {
                    replier.reply(&Response {
                        id,
                        body: ResponseBody::NotLeader(hint.clone()),
                    });
                }
                self.publish_holds();
            }
            self.was_leader = is_leader;
        }

        // Test failpoint (`ServerHandle::hold_apply`): apply nothing.
        // `advance` then leaves the applied index where it is, and the next
        // Ready offers the same entries again.
        if self.chaos.enabled && self.chaos.hold_apply.load(Ordering::Relaxed) {
            rd.committed_entries.clear();
            rd.committed_through = 0;
        }
        self.apply_left = false;

        // 4. Apply.
        if !rd.committed_entries.is_empty() {
            // Entries go onto the engine in order with no gap: a batch
            // that starts past the engine's marker would leave the entries
            // in between unapplied while the marker then claims them.
            let first = rd.committed_entries[0].index;
            let marker = match self.engine_marker() {
                Ok(m) => m,
                Err(e) => super::rt::fail_stop(&format!(
                    "rkv-{} shard {}: engine marker unreadable before applying {first}: {e}",
                    self.id, self.shard
                )),
            };
            if marker.saturating_add(1) < first {
                panic!(
                    "rkv-{} shard {}: engine at {marker} would apply from {first}: entries {}..{} were never applied",
                    self.id,
                    self.shard,
                    marker + 1,
                    first - 1
                );
            }
            let mut last = self.applied;
            // The bounds each entry applies under: read again after an
            // entry that moves them.
            let mut bounds = self.db().bounds();
            // Applying stops at the next tick past `APPLY_FLOOR` entries:
            // the rest stay committed and come in the next Ready (as the
            // failpoint above defers all of them).
            let mut stopped_at = None;
            let mut late = 0u64;
            for (i, e) in rd.committed_entries.iter().enumerate() {
                let now = super::rt::now();
                if apply_stops(i, now, self.tick_due) {
                    stopped_at = Some(i);
                    break;
                }
                if now >= self.tick_due {
                    late += 1;
                }
                match e.kind {
                    EntryKind::Normal if !e.data.is_empty() => {
                        if let Some(cmd) = Command::decode(&e.data) {
                            // A write proposed before a freeze can land in
                            // the log after it. It must not apply, or the
                            // merge copy (taken after the freeze) could
                            // miss an acknowledged write. Deterministic:
                            // every replica has the same `frozen` here.
                            let refused = self.frozen.is_some()
                                && cmd.ops.iter().any(|o| {
                                    matches!(
                                        o,
                                        Op::Put { .. }
                                            | Op::Delete { .. }
                                            | Op::Split { .. }
                                            | Op::Txn(_)
                                    )
                                });
                            if refused {
                                tr!(
                                    self,
                                    "shard={} apply idx={} prop={} req={} refused: frozen",
                                    self.shard,
                                    e.index,
                                    cmd.proposer,
                                    cmd.req_id
                                );
                                if cmd.proposer == self.id {
                                    if let Some(w) = self.writes.remove(&cmd.req_id) {
                                        w.replier.reply(&Response {
                                            id: w.client_id,
                                            body: ResponseBody::Frozen {
                                                into: self.frozen.unwrap_or_default(),
                                            },
                                        });
                                    }
                                }
                                last = e.index;
                                continue;
                            }
                            // Exactly-once: a retry of a write this shard
                            // already applied is acknowledged, not reapplied.
                            if let Some(s) = cmd.session {
                                if self.session_seq(s.id) >= s.seq {
                                    tr!(
                                        self,
                                        "shard={} apply idx={} prop={} req={} duplicate session {}/{}",
                                        self.shard,
                                        e.index,
                                        cmd.proposer,
                                        cmd.req_id,
                                        s.id,
                                        s.seq
                                    );
                                    if cmd.proposer == self.id {
                                        if let Some(w) = self.writes.remove(&cmd.req_id) {
                                            w.replier.reply(&Response {
                                                id: w.client_id,
                                                body: ResponseBody::Ok,
                                            });
                                        }
                                    }
                                    last = e.index;
                                    continue;
                                }
                            }
                            // A write admitted before a split can land in
                            // the log behind it, for a key the split gave
                            // to the new shard. The engine refuses a key
                            // outside its bounds, so applying would drop
                            // the write, and `Ok` would acknowledge a
                            // write that is nowhere. Refuse it, and send
                            // the client to the shard that has the key.
                            // Deterministic: every replica has the same
                            // bounds here. (A retry of a write applied
                            // before the split was answered just above.)
                            let outside =
                                |k: &[u8]| !bounds.contains(k) && !k.starts_with(&META_PREFIX[..2]);
                            let moved = cmd.ops.iter().find_map(|o| match o {
                                Op::Put { key, .. } | Op::Delete { key } => {
                                    outside(key).then_some(key.as_slice())
                                }
                                Op::Txn(t) => t.keys().into_iter().find(|k| outside(k)),
                                _ => None,
                            });
                            if let Some(k) = moved {
                                tr!(
                                    self,
                                    "shard={} apply idx={} prop={} req={} refused: key moved by a split",
                                    self.shard,
                                    e.index,
                                    cmd.proposer,
                                    cmd.req_id
                                );
                                if cmd.proposer == self.id {
                                    if let Some(w) = self.writes.remove(&cmd.req_id) {
                                        w.replier.reply(&Response {
                                            id: w.client_id,
                                            body: self.wrong_shard(k, &bounds),
                                        });
                                    }
                                }
                                last = e.index;
                                continue;
                            }
                            let mut body = ResponseBody::Ok;
                            let mut failed: Option<String> = None;
                            // A map CAS that lost, or a replayed one from
                            // before the stored map: nothing applied here,
                            // and its session is not recorded (a retry is
                            // decided again, not acknowledged as done; a
                            // replayed winner's row is on disk already).
                            let mut skip_session = false;
                            for op in &cmd.ops {
                                let r = match op {
                                    Op::Put { key, value } => self.db().put(key, value),
                                    Op::Delete { key } => self.db().delete(key),
                                    Op::Split { at, new_shard } => self.apply_split(at, *new_shard),
                                    Op::Freeze { into } => self.apply_freeze(*into),
                                    Op::MergeBegin { right, end } => {
                                        self.apply_merge_begin(*right, end)
                                    }
                                    Op::MergeEnd { right } => self.apply_merge_end(*right),
                                    Op::SessionMax { id, seq } => {
                                        self.record_session(*id, *seq, e.index)
                                    }
                                    Op::Txn(t) => t.apply(self.db()).map(|r| {
                                        body = ResponseBody::Txn(r);
                                    }),
                                    Op::MapCas {
                                        expect_epoch,
                                        epoch,
                                        map,
                                    } => self
                                        .apply_map_cas(
                                            *expect_epoch,
                                            *epoch,
                                            map,
                                            e.index,
                                            cmd.session,
                                        )
                                        .map(|o| match o {
                                            MapCasApplied::Installed | MapCasApplied::Replayed => {}
                                            MapCasApplied::Conflict(current) => {
                                                skip_session = true;
                                                body = ResponseBody::MapConflict { current };
                                            }
                                            // No client waits on a replay. If
                                            // one did, its outcome is not known
                                            // here: a retry is judged afresh.
                                            MapCasApplied::Superseded => {
                                                skip_session = true;
                                                body = ResponseBody::Timeout;
                                            }
                                        }),
                                };
                                if let Err(err) = r {
                                    let what = match op {
                                        Op::Put { .. } => "put",
                                        Op::Delete { .. } => "delete",
                                        Op::Split { .. } => "split",
                                        Op::Freeze { .. } => "freeze",
                                        Op::MergeBegin { .. } => "merge-begin",
                                        Op::MergeEnd { .. } => "merge-end",
                                        Op::SessionMax { .. } => "session",
                                        Op::Txn(_) => "txn",
                                        Op::MapCas { .. } => "map-cas",
                                    };
                                    // The other replicas applied this entry: an
                                    // engine that failed it (a failed flush stops
                                    // all later writes) no longer matches the log,
                                    // and acknowledging the write would lie.
                                    if engine_failed(&err) && !crate::broken("apply-ignores-errors")
                                    {
                                        super::rt::fail_stop(&format!(
                                            "rkv-{} shard {}: apply {what} at {}: {err}; stopping, the engine no longer matches the log",
                                            self.id, self.shard, e.index
                                        ));
                                    }
                                    if engine_failed(&err) {
                                        // Only the negative control gets here.
                                        eprintln!(
                                            "rkv-{} shard {}: apply {what}: {err}",
                                            self.id, self.shard
                                        );
                                    } else {
                                        // Every replica refuses this entry the
                                        // same way. The client is told so: an
                                        // `Ok` here would acknowledge an op
                                        // that did not happen.
                                        APPLY_ERRORS.fetch_add(1, Ordering::Relaxed);
                                        eprintln!(
                                            "rkv-{} shard {}: {APPLY_ERROR_MARK} {what} at {}: {err}",
                                            self.id, self.shard, e.index
                                        );
                                        failed
                                            .get_or_insert_with(|| format!("apply {what}: {err}"));
                                    }
                                }
                            }
                            if let Some(why) = &failed {
                                body = ResponseBody::Error(why.clone());
                            }
                            if cmd.ops.iter().any(|o| {
                                matches!(
                                    o,
                                    Op::Split { .. } | Op::MergeBegin { .. } | Op::MergeEnd { .. }
                                )
                            }) {
                                bounds = self.db().bounds();
                            }
                            // Recorded after the ops: the engine's WAL is
                            // ordered, so after a crash either both are
                            // there, or the entry replays from the applied
                            // marker without a session row to skip it.
                            // Not for a write that failed: its retry must
                            // be tried again, not acknowledged as done.
                            if let Some(s) =
                                cmd.session.filter(|_| failed.is_none() && !skip_session)
                            {
                                if let Err(err) = self.record_session(s.id, s.seq, e.index) {
                                    if engine_failed(&err) && !crate::broken("apply-ignores-errors")
                                    {
                                        super::rt::fail_stop(&format!(
                                            "rkv-{} shard {}: session row at {}: {err}; stopping, the engine no longer matches the log",
                                            self.id, self.shard, e.index
                                        ));
                                    }
                                    eprintln!("rkv-{}: session: {err}", self.id);
                                }
                            }
                            if self.trace.is_some() {
                                let what: Vec<String> = cmd.ops.iter().map(trace::op).collect();
                                tr!(
                                    self,
                                    "shard={} apply idx={} term={} prop={} req={} {} -> {}",
                                    self.shard,
                                    e.index,
                                    e.term,
                                    cmd.proposer,
                                    cmd.req_id,
                                    what.join("; "),
                                    trace::body(&body)
                                );
                            }
                            if cmd.proposer == self.id {
                                if let Some(w) = self.writes.remove(&cmd.req_id) {
                                    tr!(
                                        self,
                                        "shard={} reply req={} client={} idx={}",
                                        self.shard,
                                        cmd.req_id,
                                        w.client_id,
                                        e.index
                                    );
                                    w.replier.reply(&Response {
                                        id: w.client_id,
                                        body,
                                    });
                                } else {
                                    // Its client was answered already (timeout,
                                    // leadership loss) or belongs to an earlier
                                    // incarnation of this node.
                                    let earlier = cmd.req_id < self.first_req;
                                    tr!(
                                        self,
                                        "shard={} unclaimed req={} idx={} earlier_incarnation={earlier}",
                                        self.shard,
                                        cmd.req_id,
                                        e.index
                                    );
                                }
                            }
                        }
                    }
                    EntryKind::ConfChange => {
                        if let Some((cc, ctx)) = ConfChange::decode_with_context(&e.data) {
                            self.apply_membership(cc, ctx, e.index);
                        }
                    }
                    _ => {}
                }
                last = e.index;
            }
            self.status
                .late_applies_peak
                .fetch_max(late, Ordering::Relaxed);
            if let Some(n) = stopped_at {
                rd.committed_entries.truncate(n);
                rd.committed_through = last;
                self.apply_left = true;
            }
            // The marker must cover what `applied` claims: without it a
            // restart would start past entries the engine never recorded.
            if let Err(err) = self.db().put(META_APPLIED, &last.to_le_bytes()) {
                super::rt::fail_stop(&format!(
                    "rkv-{} shard {}: cannot record the applied marker at {last}: {err}",
                    self.id, self.shard
                ));
            }
            tr!(
                self,
                "shard={} marker applied={last} batch={}..{}",
                self.shard,
                rd.committed_entries.first().map_or(0, |e| e.index),
                rd.committed_entries.last().map_or(0, |e| e.index)
            );
            self.applied = last;
            self.status.applied.store(last, Ordering::Relaxed);
            self.retire_if_removed();
        }

        // 5. Reads whose index is confirmed and applied.
        for ReadState { index, context } in &rd.read_states {
            if context.len() == 8 {
                let batch = u64::from_le_bytes(context[..].try_into().unwrap());
                let now = super::rt::now();
                let ids = self.read_batches.remove(&batch).unwrap_or_default();
                self.status
                    .read_rounds
                    .store(self.read_batches.len() as u64, Ordering::Relaxed);
                for req_id in ids {
                    if let Some(r) = self.reads.get_mut(&req_id) {
                        r.index = Some(*index);
                        r.confirmed = Some(now);
                    }
                }
            }
        }
        self.serve_reads();

        self.node.advance(rd);
        self.maybe_snapshot();
        if let Some(t) = self.trace.as_mut() {
            t.flush();
        }
    }

    /// The engine's applied marker (0 if absent).
    fn engine_marker(&self) -> crate::Result<u64> {
        Ok(match self.db().get(META_APPLIED)? {
            Some(v) if v.len() >= 8 => u64::from_le_bytes(v[..8].try_into().unwrap()),
            _ => 0,
        })
    }

    /// Why this replica must not report, serve or snapshot at
    /// `self.applied`: its engine's own marker is behind it (or
    /// unreadable). One point read of the marker; a refusal is logged, and
    /// the caller answers with an error (or skips the snapshot) instead.
    fn engine_behind(&mut self) -> Option<String> {
        let marker = match self.db.as_ref().map(|d| d.get(META_APPLIED)) {
            Some(Ok(v)) => v.map_or(0, |v| {
                u64::from_le_bytes(v[..8].try_into().unwrap_or([0; 8]))
            }),
            Some(Err(e)) => {
                let why = format!("engine marker unreadable: {e}");
                eprintln!("rkv-{} shard {}: refusing: {why}", self.id, self.shard);
                return Some(why);
            }
            None => return Some("engine closed".into()),
        };
        if marker >= self.applied {
            return None;
        }
        let why = format!(
            "engine at {marker} is behind applied index {}",
            self.applied
        );
        eprintln!("rkv-{} shard {}: refusing: {why}", self.id, self.shard);
        tr!(self, "shard={} refuse {why}", self.shard);
        Some(why)
    }

    /// A Raft message from a peer: stepped now, or buffered while the
    /// `hold_raft_in` failpoint is set (anything already buffered first).
    fn receive_raft(&mut self, m: Message, from_addr: String) {
        if self.chaos.enabled && self.chaos.hold_raft_in.load(Ordering::Relaxed) {
            if m.typ == MsgType::ReadIndexResponse {
                self.status
                    .read_responses_held
                    .fetch_add(1, Ordering::Relaxed);
            }
            self.held_raft.push((m, from_addr));
            self.status
                .raft_held
                .store(self.held_raft.len() as u64, Ordering::Relaxed);
            return;
        }
        self.release_held_raft();
        self.step_raft(m, from_addr);
    }

    /// Steps what `hold_raft_in` buffered, in arrival order, once it clears.
    fn release_held_raft(&mut self) {
        if self.held_raft.is_empty() || self.chaos.hold_raft_in.load(Ordering::Relaxed) {
            return;
        }
        for (m, from_addr) in std::mem::take(&mut self.held_raft) {
            self.step_raft(m, from_addr);
        }
        self.status.raft_held.store(0, Ordering::Relaxed);
        self.status.read_responses_held.store(0, Ordering::Relaxed);
    }

    fn step_raft(&mut self, m: Message, from_addr: String) {
        self.read_stats.msgs_in += 1;
        self.learn_peer(&m, &from_addr);
        // Any leader's commit index is committed in the group, so even a
        // stale one only delays a retire.
        if matches!(m.typ, MsgType::AppendEntries | MsgType::Heartbeat) {
            self.leader_commit = self.leader_commit.max(m.commit);
        }
        self.node.step(m);
    }

    /// One read-index round for every read admitted since the last one.
    /// Called once per pass, before its `process_ready`: each read arrived
    /// before the round starts, so the index Raft confirms covers it, and a
    /// burst of gets costs one heartbeat round per pass instead of one per
    /// get.
    fn issue_reads(&mut self) {
        if self.unissued.is_empty() {
            return;
        }
        let batch = self.next_req;
        self.next_req += 1;
        let now = super::rt::now();
        for id in &self.unissued {
            if let Some(r) = self.reads.get_mut(id) {
                r.issued = now;
            }
        }
        self.node.read_index(batch.to_le_bytes().to_vec());
        self.read_batches
            .insert(batch, std::mem::take(&mut self.unissued));
        self.status
            .read_rounds
            .store(self.read_batches.len() as u64, Ordering::Relaxed);
    }

    fn serve_reads(&mut self) {
        if self.chaos.enabled && self.chaos.hold_reads.load(Ordering::Relaxed) {
            return;
        }
        let ready: Vec<u64> = self
            .reads
            .iter()
            .filter(|(_, r)| r.index.is_some_and(|i| i <= self.applied))
            .map(|(k, _)| *k)
            .collect();
        if ready.is_empty() {
            return;
        }
        let behind = self.engine_behind();
        // Admission checked each read against the bounds applied then; a
        // split may have applied since (the read index covers it), and the
        // engine answers `None` or clips a scan outside its bounds. Check
        // again against the bounds the read is served with.
        let bounds = self.db().bounds();
        let mut late = 0u64;
        for (n, k) in ready.into_iter().enumerate() {
            // Bounded by the clock, past a floor that keeps a loop that is
            // behind serving: what is left stays ready for the next call
            // (each pass, tick passes included, serves again).
            let now = super::rt::now();
            if serve_stops(n, now, self.tick_due) {
                break;
            }
            if now >= self.tick_due {
                late += 1;
            }
            let r = self.reads.remove(&k).unwrap();
            let serving = super::rt::now();
            // The same decision as admission (`placement`), against the
            // state the read is served with: admitted before a freeze, a
            // merge's `MergeBegin` or a split, it is refused like a new one.
            let mut placed = self.placement(&r.request.kind, &bounds);
            // Negative control for the linear-split campaign: serve a read
            // admitted before a split with no second look at the bounds,
            // as before PR 125. The engine answers "absent" outside them.
            if matches!(placed, Some(ResponseBody::WrongShard { .. }))
                && behind.is_none()
                && crate::broken("reads-skip-serve-bounds")
            {
                crate::broken_fired("reads-skip-serve-bounds");
                placed = None;
            }
            if refused_at_serve(&placed, &behind) {
                self.status
                    .reads_refused_at_serve
                    .fetch_add(1, Ordering::Relaxed);
            }
            let body = match &r.request.kind {
                _ if behind.is_some() => ResponseBody::Error(behind.clone().unwrap_or_default()),
                // A frozen shard's export is the one read it serves (a
                // clipped export would have the merge copy a part of the
                // range as the whole, so it is redirected like any read).
                _ if placed.is_some() => placed.clone().unwrap(),
                // Checked after the read index applied, so a follower that
                // lagged the Freeze at admission sees it now.
                RequestKind::Export { .. } if self.frozen.is_none() => {
                    ResponseBody::Error("export needs a frozen shard".into())
                }
                RequestKind::Get { key } => match self.db().get(key) {
                    Ok(v) => ResponseBody::Value(v),
                    Err(e) => ResponseBody::Error(e.to_string()),
                },
                RequestKind::Scan { start, end, limit }
                | RequestKind::Export { start, end, limit } => {
                    let sessions = matches!(r.request.kind, RequestKind::Export { .. })
                        && start.as_slice() == META_SESSION;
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
                    let it = if sessions {
                        self.db().scan_exempt(start, end)
                    } else {
                        self.db().scan(start_opt, end_opt)
                    };
                    match it {
                        Ok(it) => {
                            let mut out = Vec::new();
                            // A limit of 0 asks for no rows (the loop
                            // tests the limit after it adds one).
                            for kv in it.take_while(|_| *limit > 0) {
                                match kv {
                                    Ok((k, v)) => {
                                        if k.starts_with(&META_PREFIX[..2])
                                            && !(sessions && k.starts_with(META_SESSION))
                                        {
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
                RequestKind::Txn(op) => match op.read(self.db()) {
                    Ok(r) => ResponseBody::Txn(r),
                    Err(e) => ResponseBody::Error(e.to_string()),
                },
                RequestKind::MapGet => match self.db().get(META_MAP) {
                    Ok(None) => ResponseBody::Value(None),
                    Ok(Some(v)) => match decode_map_row(&v) {
                        Some((_, _, map)) => ResponseBody::Value(Some(map.to_vec())),
                        None => ResponseBody::Error("stored shard map row too short".into()),
                    },
                    Err(e) => ResponseBody::Error(e.to_string()),
                },
                _ => ResponseBody::Error("not a read".into()),
            };
            let confirmed = r.confirmed.unwrap_or(serving);
            let parts = [
                r.issued.duration_since(r.received),
                confirmed.duration_since(r.issued),
                serving.duration_since(confirmed),
                super::rt::elapsed(serving),
            ];
            for (sum, d) in self.read_ns.iter_mut().zip(parts) {
                *sum += d.as_nanos() as u64;
            }
            let st = &mut self.read_stats;
            st.reads += 1;
            [st.queue_us, st.index_us, st.apply_us, st.serve_us] = self.read_ns.map(|ns| ns / 1000);
            if self.trace.is_some() {
                let what = match &r.request.kind {
                    RequestKind::Txn(op) => trace::txn_op(op),
                    RequestKind::Get { key } => format!("get {}", trace::b(key)),
                    _ => "read".into(),
                };
                tr!(
                    self,
                    "shard={} read req={k} client={} index={} applied={} {what} -> {}",
                    self.shard,
                    r.request.id,
                    r.index.unwrap_or(0),
                    self.applied,
                    trace::body(&body)
                );
            }
            r.replier.reply(&Response {
                id: r.request.id,
                body,
            });
        }
        self.status
            .late_serves_peak
            .fetch_max(late, Ordering::Relaxed);
    }

    /// Count and digest of the engine's user keys (not this replica's own
    /// `\0\0` rows), for comparing replicas and snapshots in the trace.
    fn engine_digest(&self) -> (usize, u64) {
        let mut rows = Vec::new();
        match self.db().scan(None, None) {
            Ok(it) => {
                for kv in it {
                    match kv {
                        Ok(kv) => rows.push(kv),
                        Err(_) => return (usize::MAX, 0),
                    }
                }
            }
            Err(_) => return (usize::MAX, 0),
        }
        user_digest(rows.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))
    }

    fn trace_snapshot(&mut self, what: &str, index: u64, kvs: &[KvPair]) {
        if self.trace.is_none() {
            return;
        }
        let (keys, digest) = user_digest(kvs.iter().map(|(k, v)| (k.as_slice(), v.as_slice())));
        tr!(
            self,
            "shard={} {what} index={index} keys={keys} digest={digest:016x}",
            self.shard
        );
    }

    fn maybe_snapshot(&mut self) {
        let first = self.storage.first_index();
        if self.applied < first || self.applied - first + 1 < self.cfg_snapshot_threshold {
            return;
        }
        if self.engine_behind().is_some() {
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
        self.trace_snapshot("snap-create", self.applied, &kvs);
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
        out.push((META_NODES.to_vec(), encode_nodes(&self.bases)));
        if let Some(into) = self.frozen {
            out.push((META_FROZEN.to_vec(), into.to_le_bytes().to_vec()));
        }
        if let Some((old_end, right)) = &self.merging {
            out.push((META_MERGING.to_vec(), encode_merging(old_end, *right, true)));
        }
        for kv in self.db().scan(None, None)? {
            let (k, v) = kv?;
            if k.starts_with(&META_PREFIX[..2]) {
                continue;
            }
            out.push((k, v));
        }
        // Session rows are replicated state: a replica restored from this
        // snapshot must skip the same retries as the others. (A plain scan
        // clips to the bounds and misses them on all but the first shard.)
        for kv in self.db().scan_exempt(META_SESSION, META_SESSION_END)? {
            out.push(kv?);
        }
        // So is the timestamp oracle's last value (shard 0). Without it a
        // restored replica restarts the oracle from zero: its answer to a
        // timestamp request it proposed in the same millisecond as the
        // previous allocation would repeat a timestamp already handed out.
        if let Some(v) = self.db().get(txn::TSO_KEY)? {
            out.push((txn::TSO_KEY.to_vec(), v));
        }
        // And the meta group's shard map: a replica restored without it
        // would serve "no map" and judge the next CAS against epoch 0.
        if let Some(v) = self.db().get(META_MAP)? {
            out.push((META_MAP.to_vec(), v));
        }
        Ok(out)
    }

    /// Finish a snapshot install that a crash interrupted: the log holds
    /// the snapshot (written first) but the engine's marker is older, so
    /// the engine is rebuilt from the stored payload. Rebuilding wipes the
    /// engine and writes the marker last, so a crash during this repair
    /// leaves the same condition and the next start repeats it.
    fn repair_interrupted_install(&mut self, marker: u64) -> crate::Result<()> {
        let snap = self.storage.snapshot().map_err(|e| {
            crate::Error::Corruption(format!("raft log snapshot unreadable: {e:?}"))
        })?;
        let index = snap.meta.index;
        if index == 0 || marker >= index {
            return Ok(());
        }
        if snap.data == PLACEHOLDER {
            eprintln!(
                "rkv-{} shard {}: engine at {marker} is behind the log's snapshot at {index}, which is a split placeholder",
                self.id, self.shard
            );
            return Ok(());
        }
        eprintln!(
            "rkv-{} shard {}: engine at {marker} is behind the log's snapshot at {index}: rebuilding it from the snapshot",
            self.id, self.shard
        );
        tr!(
            self,
            "shard={} repair engine marker={marker} snapshot={index}",
            self.shard
        );
        self.restore_engine(index, &snap.data)
    }

    /// Start-up check, after the repair: the engine holds at least the
    /// log's snapshot. The core starts at that snapshot, so an engine
    /// behind it would serve older state under a newer applied index.
    /// (A split placeholder carries no data and is filled in later.)
    fn check_engine_covers_snapshot(&self) -> crate::Result<()> {
        let snap = self.storage.snapshot().map_err(|e| {
            crate::Error::Corruption(format!("raft log snapshot unreadable: {e:?}"))
        })?;
        if snap.data == PLACEHOLDER {
            return Ok(());
        }
        let marker = self
            .db()
            .get(META_APPLIED)?
            .map_or(0, |v| u64::from_le_bytes(v[..8].try_into().unwrap()));
        if marker < snap.meta.index {
            return Err(crate::Error::Corruption(format!(
                "shard {}: engine at {marker} is behind the log's snapshot at {} after the start-up repair",
                self.shard, snap.meta.index
            )));
        }
        Ok(())
    }

    /// Replace the engine's contents with a snapshot received from the
    /// leader. An error leaves the engine closed or partial, with its
    /// marker behind `index`: the caller must not serve from it.
    fn restore_engine(&mut self, index: u64, data: &[u8]) -> crate::Result<()> {
        let kvs = decode_kvs(data).ok_or_else(|| {
            crate::Error::Corruption(format!("snapshot payload at {index} undecodable"))
        })?;
        self.db.take();
        failpoint("install-after-close");
        match std::fs::remove_dir_all(&self.db_dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        failpoint("install-after-wipe");
        let db = Db::open(&self.db_dir, self.db_options.clone())?;
        let mut children = Vec::new();
        let half = kvs.len() / 2;
        for (i, (k, v)) in kvs.iter().enumerate() {
            if i == half {
                failpoint("install-mid-data");
            }
            if k == META_BOUNDS {
                let mut p = 0;
                if let (Some(s), Some(e)) = (get_bytes(v, &mut p), get_bytes(v, &mut p)) {
                    let b = Bounds {
                        start: s.to_vec(),
                        end: e.to_vec(),
                    };
                    db.set_bounds(b)?;
                }
                continue;
            }
            if k == META_CHILDREN {
                children = decode_children(v);
            }
            db.put(k, v)?;
        }
        failpoint("install-before-marker");
        db.put(META_APPLIED, &index.to_le_bytes())?;
        failpoint("install-after-marker");
        self.db = Some(db);
        if self.trace.is_some() {
            let want = user_digest(kvs.iter().map(|(k, v)| (k.as_slice(), v.as_slice())));
            let got = self.engine_digest();
            tr!(
                self,
                "shard={} snap-restore index={index} payload keys={} digest={:016x} engine keys={} digest={:016x}{}",
                self.shard,
                want.0,
                want.1,
                got.0,
                got.1,
                if want == got { "" } else { " MISMATCH" }
            );
            if want != got {
                eprintln!(
                    "rkv-{} shard {}: restored engine differs from the snapshot at {index}",
                    self.id, self.shard
                );
            }
            // A kill right after an install must not lose these lines.
            if let Some(t) = self.trace.as_mut() {
                t.flush();
            }
        }
        self.applied = index;
        self.status.applied.store(index, Ordering::Relaxed);
        self.frozen = None;
        self.merging = None;
        for (k, v) in &kvs {
            if k == META_NODES {
                self.bases = decode_nodes(v);
                for (id, b) in self.bases.clone() {
                    if let Some(a) = shard_addr(&b, self.shard) {
                        self.peers.set(id, &a);
                    }
                }
            } else if k == META_FROZEN && v.len() == 8 {
                self.frozen = Some(u64::from_le_bytes(v[..8].try_into().unwrap()));
            } else if k == META_MERGING {
                self.merging = decode_merging(v);
            }
        }
        // Splits this replica never applied: create each child empty, with
        // a fresh log, so the child's leader sends it a snapshot.
        for c in &children {
            // Empty: recorded before members were (always hosted then).
            if !c.members.is_empty() && !c.members.contains(&self.id) {
                // Split before this replica joined: other nodes host it.
                continue;
            }
            if let Some(dir) = self.child_dir(c.id) {
                let _dirs = SHARD_DIRS.lock();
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
        for (_, w) in std::mem::take(&mut self.writes) {
            w.replier.reply(&Response {
                id: w.client_id,
                body: ResponseBody::Timeout,
            });
        }
        Ok(())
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

/// Test only: what each `Server::start` seeded its Raft core's election
/// timer with, so tests can pin the wiring from `election_seed` to
/// `RawNode::new` (tests run in parallel: find yours by `dir`).
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct ElectionStart {
    pub dir: PathBuf,
    pub id: NodeId,
    pub seed: u64,
    /// The stored term at the start: 1 on a first start (the bootstrap
    /// log's), above 1 on a restart after an election.
    pub term: u64,
    pub state: u64,
}

#[cfg(test)]
pub(crate) static ELECTION_STARTS: std::sync::Mutex<Vec<ElectionStart>> =
    std::sync::Mutex::new(Vec::new());

/// The Raft election seed: the wall clock in nanoseconds, so that it
/// differs per start. `RawNode::new` mixes in the node id (with
/// `splitmix64`), so the timer also differs per node when two nodes read
/// the same clock value.
///
/// It used to return `id * 0x9e37_79b9_7f4a_7c15 ^ nanos`, and
/// `RawNode::new` XORed in the same product, which cancelled it: every
/// node's election timer then ran on the clock reading alone. Two
/// processes started together read the same value often enough on a
/// hosted Linux runner (in 2 of 3,200 instrumented runs of the rkv-sidecar
/// step, both times nodes 2 and 3, about 10 us after node 1)
/// that two survivors of a killed leader drew the same timeouts forever,
/// split every vote and never elected (docs/flakes.md, 2026-12-17 row).
fn election_seed(_id: NodeId) -> u64 {
    super::rt::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
}

/// The leader's wall clock in milliseconds, proposed with a TSO request.
fn tso_now_ms() -> u64 {
    super::rt::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// First request id of a server incarnation.
///
/// Request ids match a node's own log entries (`Command::req_id`, with
/// `proposer`) and read-index rounds back to the waiting client. Entries
/// a node proposed or forwarded before a crash can be applied after its
/// restart, and read-index answers addressed to the old process can still
/// arrive; if ids restarted at 1, such a leftover would answer whichever
/// new request reused its id. For a timestamp request that answer is a
/// timestamp issued long before: a commit timestamp below the snapshot of
/// a transaction that already read the key, which breaks snapshot
/// isolation (found by the 50 h transactional campaign, Dec 4 2026).
///
/// So each incarnation starts above every id an earlier incarnation of
/// this replica could have used, whatever the wall clock does: at the
/// larger of the wall clock in nanoseconds and a floor kept in `dir`, and
/// the floor is raised by [`REQ_ID_SPAN`] (written, and synced when `sync`
/// is set) before any id is handed out. The wall clock alone guaranteed
/// that only while it moved forward: after a step back, the new range
/// starts below the old one, and the two collide if the new start lands
/// within the old incarnation's few thousand ids. That window is
/// nanoseconds wide, so no campaign is expected to hit it; the floor
/// closes it rather than leaving it to chance.
fn initial_req_id(dir: &std::path::Path, sync: bool) -> crate::Result<u64> {
    let path = dir.join("req-id-floor");
    let first = wall_ns().max(read_u64(&path)?.unwrap_or(0));
    let next_floor = first.checked_add(REQ_ID_SPAN).ok_or_else(|| {
        crate::Error::Corruption(format!("{}: request ids exhausted", path.display()))
    })?;
    write_u64(dir, "req-id-floor", next_floor, sync)?;
    Ok(first)
}

/// Request ids one incarnation may use before the next one's floor: 2^44,
/// about 200 days of one id per microsecond. From today's wall clock that
/// leaves room for about 900,000 restarts.
const REQ_ID_SPAN: u64 = 1 << 44;

use crate::broken;

/// Crash-test hook: `RKV_FAILPOINT=<name>` aborts the process (no unwinding,
/// no destructors, like `kill -9`) when execution reaches `name`.
/// Apply errors in this process that every replica makes the same way
/// (see `engine_failed`): each was answered to its client as an error and
/// logged with [`APPLY_ERROR_MARK`]. Admission is meant to refuse such a
/// request before it reaches the log, so the fault-injection suites
/// (`jepsen`, the simulator, the cluster tests) fail a run where this is
/// not zero.
static APPLY_ERRORS: AtomicU64 = AtomicU64::new(0);

/// How many apply errors this process has answered; see `APPLY_ERRORS`.
pub fn apply_errors() -> u64 {
    APPLY_ERRORS.load(Ordering::Relaxed)
}

/// The word a replica's log line for such an error carries.
pub const APPLY_ERROR_MARK: &str = "APPLY-ERROR";

/// An apply error that only this replica's engine can have: the entry is
/// valid (the others applied it), so the engine fell behind the log. A
/// rejection that every replica makes the same way is not one.
fn engine_failed(e: &crate::Error) -> bool {
    !matches!(e, crate::Error::InvalidArgument(_) | crate::Error::Conflict)
}

fn failpoint(name: &str) {
    super::rt::failpoint(name);
    static WANT: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    let want = WANT.get_or_init(|| std::env::var("RKV_FAILPOINT").ok());
    if want.as_deref() == Some(name) {
        eprintln!("failpoint {name}: abort");
        std::process::abort();
    }
    // `panic:<name>` panics the thread instead, to show that a panic on
    // any thread still stops the process (see `rkv server`'s hook).
    if want.as_deref().and_then(|w| w.strip_prefix("panic:")) == Some(name) {
        panic!("failpoint {name}: panic");
    }
}

/// FNV-1a over the user rows in order (each key and value length-prefixed),
/// skipping keys under `\0\0` (markers, sessions, the oracle).
fn user_digest<'a>(rows: impl IntoIterator<Item = (&'a [u8], &'a [u8])>) -> (usize, u64) {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut n = 0;
    let mut eat = |b: &[u8]| {
        for x in (b.len() as u64).to_le_bytes().iter().chain(b) {
            h ^= u64::from(*x);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
    };
    for (k, v) in rows {
        if k.starts_with(b"\x00\x00") {
            continue;
        }
        eat(k);
        eat(v);
        n += 1;
    }
    (n, h)
}

#[derive(Debug, PartialEq, Eq)]
enum Learn {
    No,
    Yes,
    /// Yes, in place of this previously learned peer.
    Replace(NodeId),
}

/// Whether `m`, naming `addr` as its sender's address, may teach this
/// replica (`me`, at `term`) that address. `known`: we already have one for
/// the sender. `members`: the other members of our configuration (empty
/// for a joiner that has applied none). `learned`: the address learned
/// earlier, if any, and its leader's term. See `Server::learn_peer`.
fn may_learn(
    m: &Message,
    me: NodeId,
    term: u64,
    addr: &str,
    known: bool,
    members: &[NodeId],
    learned: Option<(NodeId, u64)>,
) -> Learn {
    let from_leader = matches!(
        m.typ,
        MsgType::AppendEntries | MsgType::Heartbeat | MsgType::InstallSnapshot
    );
    if m.from == me || addr.is_empty() || known || !from_leader || m.term < term {
        return Learn::No;
    }
    if !members.is_empty() && !members.contains(&m.from) {
        return Learn::No;
    }
    match learned {
        None => Learn::Yes,
        Some((old, t)) if old != m.from && m.term > t => Learn::Replace(old),
        Some(_) => Learn::No,
    }
}

fn session_key(id: u64) -> Vec<u8> {
    let mut k = META_SESSION.to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// `(id, seq, index)` of a session-table row, or `None` for any other key.
fn decode_session_row(k: &[u8], v: &[u8]) -> Option<(u64, u64, u64)> {
    let id = k.strip_prefix(META_SESSION)?;
    if id.len() != 8 || v.len() != 16 {
        return None;
    }
    Some((
        u64::from_be_bytes(id.try_into().ok()?),
        u64::from_le_bytes(v[..8].try_into().ok()?),
        u64::from_le_bytes(v[8..].try_into().ok()?),
    ))
}

/// The session to forget before adding one to `rows` (id, seq, index), if
/// the table is full: the oldest last write, ties broken by id.
fn session_to_evict(rows: &[(u64, u64, u64)], max: usize) -> Option<u64> {
    if rows.len() < max {
        return None;
    }
    rows.iter()
        .min_by_key(|(id, _, index)| (*index, *id))
        .map(|(id, _, _)| *id)
}

#[cfg(test)]
mod session_tests {
    use super::*;

    /// A read counts as refused at serve time only when the serve-time
    /// refusal answers it: not when the engine is behind (it is answered
    /// `Error(behind)`), and not when nothing refuses it.
    #[test]
    fn a_read_counts_as_refused_at_serve_only_when_the_refusal_answers_it() {
        let behind = Some("engine behind its log".to_string());
        for refusal in [
            ResponseBody::Timeout,
            ResponseBody::Frozen { into: 0 },
            ResponseBody::WrongShard {
                shard: 1,
                start: b"m".to_vec(),
                end: Vec::new(),
                addrs: Vec::new(),
            },
        ] {
            let placed = Some(refusal);
            assert!(refused_at_serve(&placed, &None), "{placed:?}");
            assert!(!refused_at_serve(&placed, &behind), "{placed:?}, behind");
        }
        assert!(!refused_at_serve(&None, &None));
        assert!(!refused_at_serve(&None, &behind));
    }

    /// `Server::start` is the one production path from `election_seed` to
    /// `RawNode::new`: each start seeds the timer with this start's clock
    /// reading mixed with its own id, on a first start and on a restart
    /// after an election (stored term above 1) alike.
    #[test]
    fn server_start_seeds_each_replica_timer_from_the_clock_and_its_id() {
        use crate::raft::node::election_rng;
        let now = || {
            super::super::rt::system_time()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
        };
        let starts_in = |dir: &Path| -> Vec<ElectionStart> {
            let all = ELECTION_STARTS.lock().unwrap();
            all.iter().filter(|s| s.dir == dir).cloned().collect()
        };
        let check = |s: &ElectionStart, before: u64, after: u64| {
            assert!(
                (before..=after).contains(&s.seed),
                "node {}: seed {} is not this start's clock ({before}..={after})",
                s.id,
                s.seed
            );
            assert_eq!(s.state, election_rng(s.seed, s.id), "node {}", s.id);
        };

        // Three replicas of one group, started back to back.
        let root = tempfile::tempdir().unwrap();
        let ls: Vec<TcpListener> = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let peers: BTreeMap<NodeId, String> = ls
            .iter()
            .enumerate()
            .map(|(i, l)| (i as NodeId + 1, l.local_addr().unwrap().to_string()))
            .collect();
        let mut states = Vec::new();
        for (i, l) in ls.into_iter().enumerate() {
            let id = i as NodeId + 1;
            let dir = root.path().join(format!("n{id}"));
            std::fs::create_dir(&dir).unwrap();
            let before = now();
            let h = Server::start(ServerConfig::new(id, dir.clone(), l, peers.clone())).unwrap();
            let after = now();
            h.stop();
            let s = starts_in(&dir);
            assert_eq!(s.len(), 1, "{s:?}");
            check(&s[0], before, after);
            assert!(
                !states.contains(&s[0].state),
                "node {id} repeats a timer state"
            );
            states.push(s[0].state);
        }

        // One replica: a first start (at the bootstrap's term 1), kept up
        // until it has elected itself, then a restart, which must find a
        // stored term above 1. (Waiting on the election, not a fixed time:
        // hosted macOS runs ticks several times slower than nominal.)
        let dir = root.path().join("n7");
        std::fs::create_dir(&dir).unwrap();
        for start in 0..2 {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            let peers = [(7, l.local_addr().unwrap().to_string())].into();
            let before = now();
            let h = Server::start(ServerConfig::new(7, dir.clone(), l, peers)).unwrap();
            let after = now();
            if start == 0 {
                let deadline = Instant::now() + Duration::from_secs(20);
                while !h.status.is_leader() {
                    assert!(Instant::now() < deadline, "node 7 never elected itself");
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            h.stop();
            let s = starts_in(&dir);
            assert_eq!(s.len(), start + 1, "{s:?}");
            let last = s.last().unwrap();
            check(last, before, after);
            if start == 0 {
                assert_eq!(last.term, 1, "a first start: {last:?}");
            } else {
                assert!(last.term > 1, "a restart after an election: {last:?}");
            }
        }
    }

    /// Replicas seeded as `Server::start` seeds them, with the wall clock
    /// pinned so that every one reads the same value: each id must get its
    /// own timer state and its own run of timeouts. This catches any
    /// cancellation of the id between `election_seed` and `RawNode::new`,
    /// not only the XOR of 2026-12-24.
    #[test]
    fn replicas_that_read_the_same_clock_get_distinct_election_timers() {
        use crate::raft::{MemStorage, RawNode};
        const N: u64 = 64;
        const K: usize = 12;
        // Per start too: one id's state at each clock value.
        let mut per_start = BTreeMap::new();
        for wall in [WALL_NS, WALL_NS + 1, 0, 1_798_081_932_982_474_000] {
            let seeds: Vec<u64> = super::super::rt::WallClock::run(wall as i64, |_| {
                (1..=N).map(election_seed).collect()
            });
            let mut states = std::collections::BTreeSet::new();
            let mut runs = std::collections::BTreeSet::new();
            for id in 1..=N {
                let s = MemStorage::new_with_conf(ConfState {
                    voters: (1..=N).collect(),
                    learners: vec![],
                });
                let mut cfg = Config::new(id);
                cfg.election_tick = 15;
                cfg.seed = seeds[id as usize - 1];
                let mut n = RawNode::new(cfg, s);
                let (state, draws) = n.election_draws(K);
                assert!(draws.iter().all(|t| (15..30).contains(t)), "{draws:?}");
                assert!(
                    states.insert(state),
                    "clock {wall}: node {id} repeats a timer state"
                );
                per_start
                    .entry(id)
                    .or_insert_with(std::collections::BTreeSet::new)
                    .insert(state);
                assert!(
                    runs.insert(draws),
                    "clock {wall}: node {id} repeats a run of {K} timeouts"
                );
            }
        }
        for (id, s) in per_start {
            assert_eq!(
                s.len(),
                4,
                "node {id} gets one timer state at two clock values"
            );
        }
    }

    /// Three replicas seeded exactly as `Server::start` seeds them, all
    /// reading the same wall-clock value (two processes started together on
    /// a hosted Linux runner did, 2 of 3,200 times). The leader dies; the two
    /// survivors must elect one of themselves. With the id cancelled out of
    /// the seed they drew the same election timeout every round, became
    /// candidates together, split each vote and never elected (the
    /// rkv-sidecar failures of 2026-12-17 and 2026-12-24).
    #[test]
    fn two_nodes_that_read_the_same_clock_still_elect_a_leader() {
        use crate::raft::{MemStorage, RawNode};
        // A few clock values. Node 1 reads it `early` ns before nodes 2 and
        // 3, as in both captured failures (about 10 us); with `early` 0 all
        // three read the same value.
        let walls = [
            WALL_NS,
            WALL_NS + 1,
            WALL_NS + 123_456_789,
            1_798_081_932_982_474_000,
        ];
        for (wall, early) in walls.iter().flat_map(|w| [(*w, 10_000u64), (*w, 0)]) {
            let read = |ns: u64, id: u64| {
                super::super::rt::WallClock::run(ns as i64, move |_| election_seed(id))
            };
            let seeds = [read(wall - early, 1), read(wall, 2), read(wall, 3)];
            let mut st = BTreeMap::new();
            let mut nodes = BTreeMap::new();
            for id in 1..=3u64 {
                let s = MemStorage::new_with_conf(ConfState {
                    voters: vec![1, 2, 3],
                    learners: vec![],
                });
                let mut cfg = Config::new(id);
                cfg.election_tick = 15; // `rkv server`'s default
                cfg.seed = seeds[id as usize - 1];
                nodes.insert(id, RawNode::new(cfg, s.clone()));
                st.insert(id, s);
            }
            let mut dead = None;
            let mut since = 0;
            let mut elected = None;
            for tick in 0..3_000 {
                for (id, n) in nodes.iter_mut() {
                    if Some(*id) != dead {
                        n.tick();
                    }
                }
                // Deliver until quiet; a dead node neither sends nor receives.
                loop {
                    let mut msgs = Vec::new();
                    for (id, n) in nodes.iter_mut() {
                        if Some(*id) == dead || !n.has_ready() {
                            continue;
                        }
                        let rd = n.ready();
                        let s: &MemStorage = &st[id];
                        s.append(&rd.entries).unwrap();
                        if let Some(hs) = rd.hard_state {
                            s.set_hard_state(hs);
                        }
                        msgs.extend(rd.messages.iter().cloned());
                        n.advance(rd);
                    }
                    let live: Vec<Message> =
                        msgs.into_iter().filter(|m| Some(m.to) != dead).collect();
                    if live.is_empty() {
                        break;
                    }
                    for m in live {
                        nodes.get_mut(&m.to).unwrap().step(m);
                    }
                }
                let leader = nodes
                    .iter()
                    .find(|(id, n)| Some(**id) != dead && n.is_leader())
                    .map(|(id, _)| *id);
                match (dead, leader) {
                    (None, Some(l)) => {
                        dead = Some(l);
                        since = tick;
                    }
                    (Some(_), Some(l)) => {
                        elected = Some((l, tick - since));
                        break;
                    }
                    _ => {}
                }
            }
            let (l, ticks) = elected.unwrap_or_else(|| match dead {
                None => panic!("clock {wall} (node 1 {early} ns early): no first leader"),
                Some(d) => panic!(
                    "clock {wall} (node 1 {early} ns early): no leader among the survivors after node {d} died"
                ),
            });
            // Elections take one to a few randomized timeouts of 15 to 29 ticks.
            assert!(
                ticks <= 300,
                "clock {wall}: node {l} elected after {ticks} ticks"
            );
        }
    }

    #[test]
    fn applying_stops_at_the_tick_only_past_the_floor() {
        let t0 = Instant::now();
        let due = t0 + Duration::from_millis(5);
        // Before the tick: never.
        assert!(!apply_stops(0, t0, due));
        assert!(!apply_stops(10_000, t0, due));
        // At or past it: only once the floor is applied.
        assert!(!apply_stops(APPLY_FLOOR - 1, due, due));
        assert!(apply_stops(APPLY_FLOOR, due, due));
        assert!(apply_stops(
            APPLY_FLOOR,
            due + Duration::from_millis(1),
            due
        ));
    }

    #[test]
    fn serving_stops_at_the_tick_only_past_the_floor() {
        let due = Instant::now();
        let late = due + Duration::from_millis(1);
        let early = due - Duration::from_millis(1);
        // A loop that is behind still serves the floor each call.
        assert!(!serve_stops(0, late, due));
        assert!(!serve_stops(SERVE_FLOOR - 1, late, due));
        assert!(serve_stops(SERVE_FLOOR, late, due));
        assert!(serve_stops(SERVE_FLOOR, due, due));
        // Before the tick, any number.
        assert!(!serve_stops(SERVE_FLOOR * 100, early, due));
    }

    #[test]
    fn a_hold_lasts_the_cap_at_most_and_its_request_waits_no_longer_than_any_other() {
        // 10 ms ticks; a request times out after 500 of them.
        assert_eq!(hold_ticks(3_000, 1_000, 10, 500), (300, 100));
        // Asked for an hour, and to wait a minute for it.
        assert_eq!(
            hold_ticks(3_600_000, 60_000, 10, 500),
            (MAX_HOLD_MS / 10, 500)
        );
        // A hold is never zero ticks, and part of a tick is a whole one.
        assert_eq!(hold_ticks(0, 0, 10, 500), (1, 0));
        assert_eq!(hold_ticks(11, 11, 10, 500), (2, 2));
    }

    /// The list of child shards is read from our own replicated state,
    /// but a count in it still must not size an allocation.
    #[test]
    fn a_child_shard_with_an_absurd_member_count_does_not_allocate_for_it() {
        for count in [1u64 << 40, u64::MAX] {
            let mut b = Vec::new();
            put_varint(&mut b, 3);
            put_bytes(&mut b, b"a");
            put_bytes(&mut b, b"m");
            put_varint(&mut b, count);
            put_varint(&mut b, 9);
            let got = decode_children(&b);
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].members, vec![9]);
        }
    }

    /// A rejection every replica makes alike (a bad key, a write conflict)
    /// keeps the replica in step with the log; an I/O or corruption error is
    /// this replica's alone and stops it.
    #[test]
    fn only_a_replica_local_error_counts_as_an_engine_failure() {
        assert!(!engine_failed(&crate::Error::InvalidArgument(
            "empty key".into()
        )));
        assert!(!engine_failed(&crate::Error::Conflict));
        assert!(engine_failed(&crate::Error::Io(std::io::Error::other(
            "disk"
        ))));
        assert!(engine_failed(&crate::Error::Corruption(
            "background error".into()
        )));
    }

    /// 2026-01-01T00:00:00.123456789Z in nanoseconds since the epoch.
    const WALL_NS: u64 = 1_767_225_600_123_456_789;

    #[test]
    fn each_wall_clock_reading_keeps_its_unit() {
        super::super::rt::WallClock::run(WALL_NS as i64, |_| {
            let d = tempfile::tempdir().unwrap();
            // Incarnation and the first request id: nanoseconds.
            assert_eq!(incarnation(d.path(), None, false).unwrap(), WALL_NS);
            assert_eq!(initial_req_id(d.path(), false).unwrap(), WALL_NS);
            // The TSO's clock: milliseconds.
            assert_eq!(tso_now_ms(), 1_767_225_600_123);
            // The election seed: the clock in nanoseconds (the node id is
            // mixed in by `RawNode::new`, see
            // `two_nodes_that_read_the_same_clock_still_elect_a_leader`).
            assert_eq!(election_seed(3), WALL_NS);
        });
    }

    #[test]
    fn a_later_start_reads_a_later_clock_in_the_same_units() {
        super::super::rt::WallClock::run(WALL_NS as i64, |clock| {
            let d = tempfile::tempdir().unwrap();
            let inc = incarnation(d.path(), None, false).unwrap();
            let req = initial_req_id(d.path(), false).unwrap();
            let tso = tso_now_ms();
            let seed = election_seed(3);
            // Restart 1 ms later.
            clock.set(WALL_NS as i64 + 1_000_000);
            // The replica keeps its incarnation; a re-created one is later
            // by exactly the elapsed nanoseconds.
            assert_eq!(incarnation(d.path(), None, false).unwrap(), inc);
            let d2 = tempfile::tempdir().unwrap();
            assert_eq!(
                incarnation(d2.path(), None, false).unwrap(),
                inc + 1_000_000
            );
            // A fresh replica's request ids start 1 ms of nanoseconds
            // higher; the same replica's start above its last span.
            assert_eq!(initial_req_id(d2.path(), false).unwrap(), req + 1_000_000);
            assert_eq!(initial_req_id(d.path(), false).unwrap(), req + REQ_ID_SPAN);
            // The TSO clock moved by one millisecond.
            assert_eq!(tso_now_ms(), tso + 1);
            // The election seed differs per start.
            assert_ne!(election_seed(3), seed);
        });
    }

    /// After a host clock is stepped back, the next incarnation still
    /// starts above every id the last one could have used. From the wall
    /// clock alone it started 600 s of nanoseconds below the last one's
    /// first id, with nothing but distance keeping the ranges apart.
    #[test]
    fn a_clock_stepped_back_does_not_reuse_an_earlier_incarnations_ids() {
        super::super::rt::WallClock::run(WALL_NS as i64, |clock| {
            let d = tempfile::tempdir().unwrap();
            let first = initial_req_id(d.path(), false).unwrap();
            // The incarnation hands out five million ids, then the clock is
            // stepped back ten minutes and the replica restarts, twice.
            let last_used = first + 5_000_000;
            clock.set(WALL_NS as i64 - 600_000_000_000);
            let second = initial_req_id(d.path(), false).unwrap();
            assert!(second > last_used, "{second} is not above {last_used}");
            assert_eq!(second, first + REQ_ID_SPAN);
            let third = initial_req_id(d.path(), false).unwrap();
            assert_eq!(third, second + REQ_ID_SPAN);
            // Once the clock is ahead of the floor again, it leads.
            clock.set(WALL_NS as i64 + 3 * REQ_ID_SPAN as i64);
            assert_eq!(
                initial_req_id(d.path(), false).unwrap(),
                WALL_NS + 3 * REQ_ID_SPAN
            );
        });
    }

    /// A floor file of the wrong size is corruption, not a fresh start.
    #[test]
    fn a_damaged_request_id_floor_is_refused() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("req-id-floor"), [1, 2, 3]).unwrap();
        match initial_req_id(d.path(), false) {
            Err(crate::Error::Corruption(m)) => assert!(m.contains("3 bytes"), "{m}"),
            r => panic!("expected corruption, got {r:?}"),
        }
    }

    /// A node-hosted replica (one with a shard root) takes its
    /// incarnation through the shard's floor: the floor is left one above
    /// it, and a replica re-created below a raised floor (as after its
    /// node's clock stepped back) starts above it.
    #[test]
    fn a_node_hosted_replica_keeps_and_honours_its_incarnation_floor() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("shard-0");
        let floor = root.path().join("incarnation-floor-0");
        let start = || {
            std::fs::create_dir_all(&dir).unwrap();
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap().to_string();
            let mut cfg = ServerConfig::new(1, dir.clone(), l, [(1, addr)].into());
            cfg.shard_root = Some(root.path().to_path_buf());
            Server::start(cfg).unwrap().stop();
            read_u64(&dir.join("incarnation")).unwrap().unwrap()
        };
        let first = start();
        assert_eq!(read_u64(&floor).unwrap(), Some(first + 1));

        // Retired, and the floor raised past anything the clock can read.
        std::fs::remove_dir_all(&dir).unwrap();
        let raised = first + 1_000_000_000_000_000;
        write_u64(root.path(), "incarnation-floor-0", raised, false).unwrap();
        let second = start();
        assert_eq!(second, raised);
        assert_eq!(read_u64(&floor).unwrap(), Some(raised + 1));
    }

    /// The floor is raised before the incarnation is written: when writing
    /// the incarnation fails, the floor already stands above it.
    #[test]
    fn the_floor_is_raised_before_the_incarnation_is_written() {
        super::super::rt::WallClock::run(WALL_NS as i64, |_| {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("shard-5");
            std::fs::create_dir(&dir).unwrap();
            // A directory where the temporary file must go: the write fails.
            std::fs::create_dir(dir.join("incarnation.tmp")).unwrap();
            let floor = root.path().join("incarnation-floor-5");
            assert!(incarnation(&dir, Some(&floor), false).is_err());
            assert_eq!(read_u64(&floor).unwrap(), Some(WALL_NS + 1));
            assert!(!dir.join("incarnation").exists());
        });
    }

    #[test]
    fn a_simulated_listener_outside_a_simulation_is_refused_and_harmless() {
        let d = tempfile::tempdir().unwrap();
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let peers: BTreeMap<NodeId, String> = [(1, addr.clone())].into();
        let cfg = ServerConfig::new(
            1,
            d.path().to_path_buf(),
            Listener::Simulated(addr.clone()),
            peers.clone(),
        );
        match Server::start(cfg) {
            Err(crate::Error::InvalidArgument(m)) => {
                assert!(
                    m.contains("a simulated listener outside a simulation"),
                    "{m}"
                )
            }
            Err(e) => panic!("unexpected error {e}"),
            Ok(_) => panic!("a simulated listener started outside a simulation"),
        }
        // What that start left behind does not stop a real one.
        let h = Server::start(ServerConfig::new(1, d.path().to_path_buf(), l, peers)).unwrap();
        h.stop();
    }

    #[test]
    fn a_wall_clock_at_or_before_the_epoch_falls_back_as_before() {
        super::super::rt::WallClock::run(0, |clock| {
            // At the epoch: a reading of 0, raised to 1 where 0 is reserved.
            let d = tempfile::tempdir().unwrap();
            assert_eq!(incarnation(d.path(), None, false).unwrap(), 1);
            assert_eq!(initial_req_id(d.path(), false).unwrap(), 1);
            assert_eq!(tso_now_ms(), 0);
            assert_eq!(election_seed(3), 0);
            // A second before it: the clock read fails, and each caller
            // takes its fallback.
            clock.set(-1_000_000_000);
            let d2 = tempfile::tempdir().unwrap();
            assert_eq!(incarnation(d2.path(), None, false).unwrap(), 1);
            assert_eq!(initial_req_id(d2.path(), false).unwrap(), 1);
            assert_eq!(tso_now_ms(), 0);
            assert_eq!(election_seed(3), 0);
        });
    }

    /// A replica retired and re-created after its node's clock stepped back
    /// still gets a larger incarnation than its old self, so its peers do
    /// not drop its messages. Without the floor it would get a smaller one.
    #[test]
    fn a_replica_re_created_after_a_clock_step_back_gets_a_larger_incarnation() {
        super::super::rt::WallClock::run(WALL_NS as i64, |clock| {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("shard-3");
            let floor = root.path().join("incarnation-floor-3");
            std::fs::create_dir(&dir).unwrap();
            let old = incarnation(&dir, Some(&floor), false).unwrap();
            assert_eq!(old, WALL_NS);

            // Retired (its directory goes), the clock steps back 600 s, and
            // the shard is hosted here again.
            std::fs::remove_dir_all(&dir).unwrap();
            clock.set(WALL_NS as i64 - 600_000_000_000);
            std::fs::create_dir(&dir).unwrap();
            let new = incarnation(&dir, Some(&floor), false).unwrap();
            assert_eq!(new, old + 1);
            // And it keeps that one across restarts.
            assert_eq!(incarnation(&dir, Some(&floor), false).unwrap(), new);

            // Without a floor the same steps give a smaller incarnation:
            // what the floor closes.
            let bare = tempfile::tempdir().unwrap();
            assert!(incarnation(bare.path(), None, false).unwrap() < old);

            // Another shard's floor is its own: it gets the clock.
            let dir4 = root.path().join("shard-4");
            std::fs::create_dir(&dir4).unwrap();
            let floor4 = root.path().join("incarnation-floor-4");
            assert_eq!(
                incarnation(&dir4, Some(&floor4), false).unwrap(),
                WALL_NS - 600_000_000_000
            );
        });
    }

    /// The floor is raised before the incarnation is written, so a crash
    /// between the two leaves a floor the next start honours; a damaged
    /// floor is refused rather than read as none.
    #[test]
    fn an_incarnation_floor_is_honoured_and_a_damaged_one_refused() {
        super::super::rt::WallClock::run(WALL_NS as i64, |_| {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("shard-1");
            std::fs::create_dir(&dir).unwrap();
            let floor = root.path().join("incarnation-floor-1");
            write_u64(root.path(), "incarnation-floor-1", WALL_NS + 50, true).unwrap();
            assert_eq!(incarnation(&dir, Some(&floor), true).unwrap(), WALL_NS + 50);
            assert_eq!(read_u64(&floor).unwrap(), Some(WALL_NS + 51));

            let dir2 = root.path().join("shard-2");
            std::fs::create_dir(&dir2).unwrap();
            let floor2 = root.path().join("incarnation-floor-2");
            std::fs::write(&floor2, [1, 2, 3]).unwrap();
            assert!(matches!(
                incarnation(&dir2, Some(&floor2), false),
                Err(crate::Error::Corruption(_))
            ));
            assert!(!dir2.join("incarnation").exists());
        });
    }

    #[test]
    fn a_replica_keeps_its_incarnation_across_restarts() {
        let d = tempfile::tempdir().unwrap();
        let first = incarnation(d.path(), None, true).unwrap();
        assert!(first > 0);
        // A restart reads the same value back, however much later.
        std::thread::sleep(std::time::Duration::from_millis(2));
        assert_eq!(incarnation(d.path(), None, true).unwrap(), first);
        assert_eq!(incarnation(d.path(), None, false).unwrap(), first);
        // A re-created replica, in a fresh directory, gets a later one.
        let d2 = tempfile::tempdir().unwrap();
        assert!(incarnation(d2.path(), None, false).unwrap() > first);
        // A torn file is corruption, not a new incarnation.
        std::fs::write(d.path().join("incarnation"), [1, 2, 3]).unwrap();
        assert!(matches!(
            incarnation(d.path(), None, true),
            Err(crate::Error::Corruption(_))
        ));
    }

    #[test]
    fn the_user_digest_skips_replica_rows_and_sees_every_user_byte() {
        let rows = |r: &[(&[u8], &[u8])]| user_digest(r.iter().copied());
        let base = rows(&[(b"a", b"1"), (b"b", b"2")]);
        assert_eq!(base.0, 2);
        assert_eq!(
            rows(&[(b"a", b"1"), (META_APPLIED, b"x"), (b"b", b"2")]),
            base,
            "a replica row changed the digest"
        );
        assert_ne!(rows(&[(b"a", b"1"), (b"b", b"3")]).1, base.1);
        assert_ne!(rows(&[(b"a", b"1")]), base);
        // Length prefixes: moving a byte from key to value is a change.
        assert_ne!(rows(&[(b"ab", b"")]).1, rows(&[(b"a", b"b")]).1);
    }

    #[test]
    fn a_peer_address_is_learned_only_from_a_current_leader_one_at_a_time() {
        let msg = |typ, from, term| Message::new(typ, from, 5, term);
        let a = "127.0.0.1:7400";
        let hb = msg(MsgType::Heartbeat, 4, 3);
        let none: &[NodeId] = &[];
        // A joiner (no members yet) learns the leader's address.
        assert_eq!(may_learn(&hb, 5, 3, a, false, none, None), Learn::Yes);
        for typ in [MsgType::AppendEntries, MsgType::InstallSnapshot] {
            assert_eq!(
                may_learn(&msg(typ, 4, 3), 5, 3, a, false, none, None),
                Learn::Yes
            );
        }
        // Never overrides an address we already have.
        assert_eq!(may_learn(&hb, 5, 3, a, true, none, None), Learn::No);
        // Nothing to learn, or it is us.
        assert_eq!(may_learn(&hb, 5, 3, "", false, none, None), Learn::No);
        let me = msg(MsgType::Heartbeat, 5, 3);
        assert_eq!(may_learn(&me, 5, 3, a, false, none, None), Learn::No);
        // Only a leader's messages, and not from an older term.
        assert_eq!(may_learn(&hb, 5, 4, a, false, none, None), Learn::No);
        for typ in [
            MsgType::RequestVote,
            MsgType::RequestPreVote,
            MsgType::AppendResponse,
            MsgType::HeartbeatResponse,
            MsgType::ReadIndex,
            MsgType::TimeoutNow,
        ] {
            let m = msg(typ, 4, 3);
            assert_eq!(
                may_learn(&m, 5, 3, a, false, none, None),
                Learn::No,
                "{typ:?}"
            );
        }
        // With a membership, only members.
        assert_eq!(may_learn(&hb, 5, 3, a, false, &[1, 4], None), Learn::Yes);
        assert_eq!(may_learn(&hb, 5, 3, a, false, &[1, 2], None), Learn::No);
        // One at a time: a second sender is refused unless it leads a newer
        // term, and then it replaces the first.
        let other = msg(MsgType::Heartbeat, 6, 3);
        assert_eq!(
            may_learn(&other, 5, 3, a, false, none, Some((4, 3))),
            Learn::No
        );
        let newer = msg(MsgType::Heartbeat, 6, 4);
        assert_eq!(
            may_learn(&newer, 5, 3, a, false, none, Some((4, 3))),
            Learn::Replace(4)
        );
    }

    #[test]
    fn a_map_cas_applies_only_from_the_expected_epoch_to_a_higher_one() {
        // From no map (epoch 0).
        assert_eq!(map_cas_conflict(0, 0, 1), None);
        assert_eq!(map_cas_conflict(0, 0, 0), Some(0));
        assert_eq!(map_cas_conflict(0, 1, 2), Some(0));
        // A stale or a future expectation conflicts and reports the stored epoch.
        assert_eq!(map_cas_conflict(5, 4, 6), Some(5));
        assert_eq!(map_cas_conflict(5, 6, 7), Some(5));
        // The epoch must rise, not just differ.
        assert_eq!(map_cas_conflict(5, 5, 5), Some(5));
        assert_eq!(map_cas_conflict(5, 5, 4), Some(5));
        assert_eq!(map_cas_conflict(5, 5, 9), None);
        // A replay is never judged against a later map. Stored: epoch 3,
        // installed by the entry at index 10.
        use MapCasApplied::*;
        // Below: entry 9 expected 3 (it lost to epoch 1 when it ran) and
        // would install 4 if judged now. It writes nothing.
        assert_eq!(map_cas_outcome(3, 10, 9, 3, 4), Superseded);
        assert_eq!(map_cas_outcome(3, 10, 1, 0, 1), Superseded);
        // Equal: the entry that installed it.
        assert_eq!(map_cas_outcome(3, 10, 10, 1, 3), Replayed);
        // Above: judged on the stored map.
        assert_eq!(map_cas_outcome(3, 10, 11, 3, 4), Installed);
        assert_eq!(map_cas_outcome(3, 10, 11, 2, 4), Conflict(3));
        // No map stored (installed at 0): every entry is above.
        assert_eq!(map_cas_outcome(0, 0, 1, 0, 1), Installed);
        assert_eq!(map_cas_outcome(0, 0, 1, 1, 2), Conflict(0));
        // The row: epoch, installing index, then the map's bytes; a row
        // too short for the two numbers is no row.
        let row = encode_map_row(7, 12, b"{}");
        assert_eq!(decode_map_row(&row), Some((7, 12, &b"{}"[..])));
        assert_eq!(decode_map_row(&row[..16]), Some((7, 12, &b""[..])));
        assert_eq!(decode_map_row(&row[..15]), None);
        assert!(META_MAP.starts_with(META_PREFIX) && !META_MAP.starts_with(META_SESSION));
    }

    #[test]
    fn session_rows_round_trip_and_reject_other_keys() {
        let k = session_key(0x0102_0304_0506_0708);
        let mut v = 9u64.to_le_bytes().to_vec();
        v.extend_from_slice(&77u64.to_le_bytes());
        assert_eq!(
            decode_session_row(&k, &v),
            Some((0x0102_0304_0506_0708, 9, 77))
        );
        assert_eq!(decode_session_row(META_APPLIED, &v), None);
        assert_eq!(decode_session_row(&k, &v[..8]), None);
        assert_eq!(decode_session_row(b"k0001", &v), None);
        // Every session key sorts inside the exported range.
        assert!(k.as_slice() >= META_SESSION && k.as_slice() < META_SESSION_END);
        assert!(session_key(u64::MAX).as_slice() < META_SESSION_END);
    }

    #[test]
    fn eviction_only_when_full_and_picks_the_oldest_write() {
        let rows = [(5, 1, 30), (6, 9, 10), (7, 2, 10), (8, 4, 50)];
        assert_eq!(session_to_evict(&rows, 5), None);
        // Oldest index 10 twice: the lower id goes, independent of order.
        assert_eq!(session_to_evict(&rows, 4), Some(6));
        let mut rev = rows;
        rev.reverse();
        assert_eq!(session_to_evict(&rev, 4), Some(6));
    }

    #[test]
    fn a_directory_keeps_the_cluster_it_was_first_started_in() {
        let d = tempfile::tempdir().unwrap();
        // Unnamed stays unnamed, and records nothing.
        assert_eq!(adopt_cluster_id(d.path(), 0).unwrap(), 0);
        assert!(!d.path().join(CLUSTER_FILE).exists());
        // The first named start records the id; the same id starts again,
        // and a start with none takes the recorded one.
        assert_eq!(adopt_cluster_id(d.path(), 0xabc).unwrap(), 0xabc);
        assert_eq!(adopt_cluster_id(d.path(), 0xabc).unwrap(), 0xabc);
        assert_eq!(adopt_cluster_id(d.path(), 0).unwrap(), 0xabc);
        // Another cluster's start is refused and changes nothing.
        let e = adopt_cluster_id(d.path(), 0xdef).unwrap_err();
        assert!(
            e.to_string().contains("belongs to cluster abc, not def"),
            "{e}"
        );
        assert_eq!(adopt_cluster_id(d.path(), 0).unwrap(), 0xabc);
    }

    /// The probe runs on a caught-up leader of a node-hosted, live,
    /// non-meta group only; each condition alone stops it.
    #[test]
    fn only_a_caught_up_live_leader_of_a_hosted_data_shard_probes() {
        assert!(may_probe(true, false, false, true, 7));
        assert!(!may_probe(false, false, false, true, 7), "not caught up");
        assert!(!may_probe(true, true, false, true, 7), "frozen");
        assert!(!may_probe(true, false, true, true, 7), "retired");
        assert!(!may_probe(true, false, false, false, 7), "not node-hosted");
        assert!(
            !may_probe(true, false, false, true, META_SHARD),
            "meta group"
        );
    }

    /// Only voters that acknowledged nothing at this probe and the one
    /// before are asked; the leader itself and a voter it has no progress
    /// for never are.
    #[test]
    fn a_voter_is_asked_only_when_silent_at_two_probes_in_a_row() {
        let voters = [1, 2, 3, 4];
        let matched = |v: NodeId| match v {
            1 => Some(0),
            2 => Some(5),
            3 => Some(0),
            _ => None,
        };
        // First probe: 3 is silent, nobody is asked yet.
        let (silent, ask) = silent_voters(1, &voters, matched, &[]);
        assert_eq!((silent.clone(), ask), (vec![3], vec![]));
        // Second probe: 3 still silent, asked.
        assert_eq!(
            silent_voters(1, &voters, matched, &silent),
            (vec![3], vec![3])
        );
        // 2 was silent before but has acknowledged since: not asked.
        assert_eq!(
            silent_voters(1, &voters, matched, &[2, 3]),
            (vec![3], vec![3])
        );
        // 1 is the leader, 4 has no progress entry.
        assert_eq!(
            silent_voters(1, &voters, matched, &[1, 4]),
            (vec![3], vec![])
        );
    }

    /// Only a conf change adding this very node counts as its re-add: not
    /// one adding another node, not its own removal, not a data entry.
    #[test]
    fn only_an_entry_that_adds_this_node_counts_as_its_re_add() {
        let cc = |kind, node| crate::raft::Entry {
            term: 1,
            index: 1,
            kind: EntryKind::ConfChange,
            data: ConfChange { kind, node }.encode(),
        };
        let data = crate::raft::Entry {
            term: 1,
            index: 1,
            kind: EntryKind::Normal,
            data: vec![0; 16],
        };
        let others = [
            cc(ConfChangeKind::AddLearner, 4),
            cc(ConfChangeKind::AddVoter, 4),
            cc(ConfChangeKind::RemoveNode, 3),
            data,
        ];
        assert!(!adds_node(&others, 3));
        for kind in [ConfChangeKind::AddLearner, ConfChangeKind::AddVoter] {
            let mut es = others.to_vec();
            es.push(cc(kind, 3));
            assert!(adds_node(&es, 3), "{kind:?}");
        }
    }

    /// A found term is written only over an empty log: a replica that
    /// already has entries (here a snapshot at index 10, term 1) keeps its
    /// own term, so a stale request can never raise it past its log.
    #[test]
    fn a_found_term_is_not_written_over_a_log_that_has_entries() {
        let tmp = tempfile::tempdir().unwrap();
        let payload = encode_kvs(&[(b"k".to_vec(), b"new".to_vec())]);
        // Voter 2 never starts: no election moves the term either.
        let h = start_behind_a_snapshot_cfg(tmp.path(), payload, vec![1, 2], 50).unwrap();
        let mut c = crate::replicated::Client::new(vec![h.addr.clone()]);
        c.timeout = Duration::from_secs(20);
        let s = match c.call(RequestKind::Status).unwrap() {
            ResponseBody::Status(s) => s,
            other => panic!("{other:?}"),
        };
        assert!(s.term < 50, "{s:?}");
        h.stop();
    }

    /// A node whose log holds a snapshot its engine never received (a
    /// crash between the two), with `payload` as that snapshot's data and
    /// an older value of `k` in the engine. Returns the start's result.
    fn start_behind_a_snapshot(
        dir: &std::path::Path,
        payload: Vec<u8>,
    ) -> crate::Result<ServerHandle> {
        start_behind_a_snapshot_with(dir, payload, vec![1])
    }

    /// The same, as one of `voters` (1 is this node; the others never
    /// start, so with any of them it cannot elect a leader).
    fn start_behind_a_snapshot_with(
        dir: &std::path::Path,
        payload: Vec<u8>,
        voters: Vec<NodeId>,
    ) -> crate::Result<ServerHandle> {
        start_behind_a_snapshot_cfg(dir, payload, voters, 0)
    }

    /// The same, started with `found_term` (see [`ServerConfig::found_term`]).
    fn start_behind_a_snapshot_cfg(
        dir: &std::path::Path,
        payload: Vec<u8>,
        voters: Vec<NodeId>,
        found_term: u64,
    ) -> crate::Result<ServerHandle> {
        {
            let db = Db::open(dir.join("db"), Options::default()).unwrap();
            db.put(META_APPLIED, &3u64.to_le_bytes()).unwrap();
            db.put(b"k", b"old").unwrap();
        }
        let conf = ConfState {
            voters: voters.clone(),
            learners: vec![],
        };
        let st = FileStorage::open(&dir.join("raft"), conf.clone(), true).unwrap();
        st.apply_snapshot(Snapshot {
            meta: SnapshotMeta {
                index: 10,
                term: 1,
                conf,
            },
            data: payload,
        })
        .unwrap();
        st.sync().unwrap();
        drop(st);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut peers = BTreeMap::from([(1, addr)]);
        for v in voters.into_iter().filter(|v| *v != 1) {
            peers.insert(v, "127.0.0.1:1".to_string());
        }
        let mut cfg = ServerConfig::new(1, dir.to_path_buf(), listener, peers);
        cfg.found_term = found_term;
        Server::start(cfg)
    }

    #[test]
    fn a_start_rebuilds_an_engine_behind_the_logs_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let payload = encode_kvs(&[(b"k".to_vec(), b"new".to_vec())]);
        let h = start_behind_a_snapshot(tmp.path(), payload).unwrap();
        let mut c = crate::replicated::Client::new(vec![h.addr.clone()]);
        c.timeout = Duration::from_secs(20);
        assert_eq!(c.get(b"k").unwrap().as_deref(), Some(&b"new"[..]));
        assert!(h.status.applied.load(Ordering::Relaxed) >= 10);
    }

    /// A snapshot the engine cannot be rebuilt from stops the start: the
    /// core would begin at its index over the old engine.
    #[test]
    fn a_start_over_an_unusable_snapshot_fails_instead_of_serving() {
        let tmp = tempfile::tempdir().unwrap();
        let err = match start_behind_a_snapshot(tmp.path(), b"not a payload".to_vec()) {
            Ok(_) => panic!("started over an engine behind its log"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("undecodable"), "{err}");
    }

    /// The run-time guard behind the start-up check: a replica whose
    /// engine marker is behind its applied index does not report that
    /// index. A split placeholder is the one snapshot the start-up check
    /// lets through, so it builds that state here; with a second voter
    /// that never starts, nothing is elected or applied, so the state
    /// stays.
    #[test]
    fn a_replica_whose_engine_is_behind_applied_refuses_status() {
        let tmp = tempfile::tempdir().unwrap();
        let h = start_behind_a_snapshot_with(tmp.path(), PLACEHOLDER.to_vec(), vec![1, 2]).unwrap();
        let mut c = crate::replicated::Client::new(vec![h.addr.clone()]);
        c.timeout = Duration::from_secs(5);
        for _ in 0..3 {
            match c.call(RequestKind::Status) {
                Err(crate::replicated::ClientError::Rejected(e)) => {
                    assert!(e.contains("engine at 3 is behind applied index 10"), "{e}")
                }
                other => panic!("status answered: {other:?}"),
            }
        }
    }

    /// The same replica alone in its group elects itself and applies its
    /// no-op at 11, which would leave 4..10 unapplied under a marker of 11:
    /// the apply stops the shard instead, and nothing is served.
    #[test]
    fn an_apply_that_would_skip_entries_stops_the_replica() {
        let tmp = tempfile::tempdir().unwrap();
        let h = start_behind_a_snapshot(tmp.path(), PLACEHOLDER.to_vec()).unwrap();
        let mut c = crate::replicated::Client::new(vec![h.addr.clone()]);
        c.timeout = Duration::from_secs(5);
        for _ in 0..3 {
            if let Ok(v) = c.get(b"k") {
                panic!("served {v:?} from an engine behind applied");
            }
            if let Ok(ResponseBody::Status(s)) = c.call(RequestKind::Status) {
                panic!("reported applied {}", s.applied);
            }
        }
        assert!(h.status.applied.load(Ordering::Relaxed) <= 10);
    }

    /// A snapshot that arrives while the replica runs and cannot be
    /// installed stops the replica. Its log already records the snapshot,
    /// so going on would serve the old engine as the snapshot's state.
    #[test]
    fn a_live_install_that_fails_stops_the_replica() {
        let tmp = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        // Two voters and no second node: node 1 never leads, so the only
        // thing that moves it is the snapshot below.
        let peers = BTreeMap::from([(1, addr), (2, "127.0.0.1:1".to_string())]);
        let h = Server::start(ServerConfig::new(
            1,
            tmp.path().to_path_buf(),
            listener,
            peers,
        ))
        .unwrap();
        let mut m = Message::new(MsgType::InstallSnapshot, 2, 1, 5);
        m.snapshot = Some(Snapshot {
            meta: SnapshotMeta {
                index: 20,
                term: 5,
                conf: ConfState {
                    voters: vec![1, 2],
                    learners: vec![],
                },
            },
            data: b"not a snapshot payload".to_vec(),
        });
        h.tx.send(Event::Raft(m, "127.0.0.1:1".into())).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !h.join.as_ref().unwrap().is_finished() {
            assert!(
                Instant::now() < deadline,
                "the replica kept running after a failed install (applied {})",
                h.status.applied.load(Ordering::Relaxed)
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(h.status.applied.load(Ordering::Relaxed) < 20);
        h.stop();
    }
}
