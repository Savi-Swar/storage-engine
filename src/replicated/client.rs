//! Blocking client: one connection at a time, follows `NotLeader` hints,
//! retries on `Timeout` and connection errors until its deadline.

use super::command::{Request, RequestKind, Response, ResponseBody, Session};
use super::meta::MetaClient;
use super::transport::{hello, read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
use super::txn::{self, KeyStatus, Lock, Mutation, Outcome, Read, TxnOp, TxnReply};
use super::KvPair;
use std::io;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub enum ClientError {
    /// No node answered within the client's timeout.
    Unavailable(String),
    /// The server rejected the request (bad key, engine error).
    Rejected(String),
    /// Every answer came from a node of another cluster (or of none),
    /// so nothing was sent; see [`Client::cluster`].
    WrongCluster(String),
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Unavailable(s) => write!(f, "unavailable: {s}"),
            ClientError::Rejected(s) => write!(f, "rejected: {s}"),
            ClientError::WrongCluster(s) => write!(f, "wrong cluster: {s}"),
        }
    }
}

impl std::error::Error for ClientError {}

pub struct Client {
    addrs: Vec<String>,
    cur: usize,
    conn: Option<TcpStream>,
    next_id: u64,
    /// Exactly-once writes: a random session id and the number of the last
    /// write sent. A retried write keeps its number, so a replica that
    /// already applied it acknowledges without applying it again.
    session_id: u64,
    seq: u64,
    /// Total time one call may spend retrying.
    pub timeout: Duration,
    /// Per-attempt socket read timeout.
    pub rpc_timeout: Duration,
    /// The cluster this client means to talk to (0: any, unchecked). When
    /// set, each connection first checks the node's id and is dropped on
    /// a mismatch, so a port taken over by another cluster's node is never
    /// asked anything.
    pub cluster: u64,
    /// The last connection refused for its cluster id, if the most recent
    /// connect was one.
    foreign: Option<String>,
}

impl Client {
    pub fn new(addrs: Vec<String>) -> Client {
        assert!(!addrs.is_empty(), "client needs at least one address");
        Client {
            addrs,
            cur: 0,
            conn: None,
            next_id: 1,
            session_id: super::rt::random_u64(),
            seq: 0,
            timeout: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(2),
            cluster: 0,
            foreign: None,
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        match self.call(RequestKind::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        })? {
            ResponseBody::Ok => Ok(()),
            other => Err(ClientError::Rejected(format!("{other:?}"))),
        }
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<(), ClientError> {
        match self.call(RequestKind::Delete { key: key.to_vec() })? {
            ResponseBody::Ok => Ok(()),
            other => Err(ClientError::Rejected(format!("{other:?}"))),
        }
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        match self.call(RequestKind::Get { key: key.to_vec() })? {
            ResponseBody::Value(v) => Ok(v),
            other => Err(ClientError::Rejected(format!("{other:?}"))),
        }
    }

    /// Keys in `[start, end)`; `None` end is unbounded.
    pub fn scan(
        &mut self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: u64,
    ) -> Result<Vec<KvPair>, ClientError> {
        match self.call(RequestKind::Scan {
            start: start.to_vec(),
            end: end.map(|e| e.to_vec()).unwrap_or_default(),
            limit,
        })? {
            ResponseBody::Kvs(k) => Ok(k),
            other => Err(ClientError::Rejected(format!("{other:?}"))),
        }
    }

    /// Test failpoint on the node this client is connected to (the server
    /// must run with chaos enabled): while `on`, it admits reads but holds
    /// them unserved; see `RequestKind::HoldReads`. Does not follow leader
    /// hints.
    pub fn hold_reads(&mut self, on: bool) -> Result<(), ClientError> {
        let req = Request {
            id: self.next_id,
            kind: RequestKind::HoldReads { on },
            session: None,
        };
        self.next_id += 1;
        match self.attempt(&req) {
            Ok(Response {
                body: ResponseBody::Ok,
                ..
            }) => Ok(()),
            Ok(r) => Err(ClientError::Rejected(format!("{:?}", r.body))),
            Err(e) => {
                self.conn = None;
                Err(ClientError::Unavailable(e.to_string()))
            }
        }
    }

    /// Step the wall clock of the node this client is connected to by `ns`
    /// nanoseconds from its host's (the server must run with chaos
    /// enabled), replacing any earlier step. Does not follow leader hints.
    pub fn clock_skew(&mut self, ns: i64) -> Result<(), ClientError> {
        let req = Request {
            id: self.next_id,
            kind: RequestKind::ClockSkew { ns },
            session: None,
        };
        self.next_id += 1;
        match self.attempt(&req) {
            Ok(Response {
                body: ResponseBody::Ok,
                ..
            }) => Ok(()),
            Ok(r) => Err(ClientError::Rejected(format!("{:?}", r.body))),
            Err(e) => {
                self.conn = None;
                match self.foreign.take() {
                    Some(why) => Err(ClientError::WrongCluster(why)),
                    None => Err(ClientError::Unavailable(e.to_string())),
                }
            }
        }
    }

    /// Fault injection on the node this client is connected to (the server
    /// must run with chaos enabled). Does not follow leader hints.
    pub fn chaos(
        &mut self,
        partition_from: Vec<u64>,
        disk_stall_ms: u64,
    ) -> Result<(), ClientError> {
        let req = Request {
            id: self.next_id,
            kind: RequestKind::Chaos {
                partition_from,
                disk_stall_ms,
            },
            session: None,
        };
        self.next_id += 1;
        match self.attempt(&req) {
            Ok(Response {
                body: ResponseBody::Ok,
                ..
            }) => Ok(()),
            Ok(r) => Err(ClientError::Rejected(format!("{:?}", r.body))),
            Err(e) => {
                self.conn = None;
                match self.foreign.take() {
                    Some(why) => Err(ClientError::WrongCluster(why)),
                    None => Err(ClientError::Unavailable(e.to_string())),
                }
            }
        }
    }

    /// The address this client is currently talking to.
    pub fn current_addr(&self) -> &str {
        &self.addrs[self.cur]
    }

    fn rotate(&mut self) {
        self.conn = None;
        self.cur = (self.cur + 1) % self.addrs.len();
    }

    fn switch_to(&mut self, addr: &str) {
        self.conn = None;
        if let Some(i) = self.addrs.iter().position(|a| a == addr) {
            self.cur = i;
        } else {
            self.addrs.push(addr.to_string());
            self.cur = self.addrs.len() - 1;
        }
    }

    fn ensure_conn(&mut self) -> io::Result<()> {
        if self.conn.is_some() {
            return Ok(());
        }
        let sa: SocketAddr = self.addrs[self.cur]
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "bad addr"))?;
        let s = TcpStream::connect_timeout(&sa, Duration::from_millis(300))?;
        s.set_nodelay(true)?;
        s.set_read_timeout(Some(self.rpc_timeout))?;
        s.set_write_timeout(Some(self.rpc_timeout))?;
        let mut s = s;
        if self.cluster != 0 {
            let theirs = hello(&mut s, self.cluster)?;
            if theirs != self.cluster {
                let why = format!(
                    "{} is in cluster {theirs:x}, not {:x}",
                    self.addrs[self.cur], self.cluster
                );
                self.foreign = Some(why.clone());
                return Err(io::Error::new(io::ErrorKind::ConnectionRefused, why));
            }
        }
        self.conn = Some(s);
        Ok(())
    }

    fn attempt(&mut self, req: &Request) -> io::Result<Response> {
        if let Some(r) = super::rt::call(&self.addrs[self.cur], req, self.rpc_timeout) {
            return r;
        }
        self.ensure_conn()?;
        let s = self.conn.as_mut().unwrap();
        write_frame(s, TAG_REQUEST, &req.encode())?;
        loop {
            let (tag, payload) = read_frame(s)?;
            if tag != TAG_RESPONSE {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "bad tag"));
            }
            match Response::decode(&payload) {
                Some(r) if r.id == req.id => return Ok(r),
                Some(_) => continue, // stale response to an earlier attempt
                None => return Err(io::Error::new(io::ErrorKind::InvalidData, "bad response")),
            }
        }
    }

    /// Send `kind`, following leader hints and retrying until the timeout.
    /// Send `kind`, retrying on timeouts and redirects. Puts, deletes and
    /// shard-map CASes carry this client's session, so a retry is applied
    /// at most once.
    pub fn call(&mut self, kind: RequestKind) -> Result<ResponseBody, ClientError> {
        let session = match kind {
            RequestKind::Put { .. } | RequestKind::Delete { .. } | RequestKind::MapCas { .. } => {
                self.seq += 1;
                Some(Session {
                    id: self.session_id,
                    seq: self.seq,
                })
            }
            _ => None,
        };
        self.call_session(kind, session)
    }

    /// [`Client::call`] with an explicit session (or none). Every attempt
    /// carries the same one; a caller sharing a session across clients
    /// must keep at most one write in flight per session and number them
    /// in increasing order.
    pub fn call_session(
        &mut self,
        kind: RequestKind,
        session: Option<Session>,
    ) -> Result<ResponseBody, ClientError> {
        let deadline = super::rt::now() + self.timeout;
        let mut last = String::from("no attempt");
        let mut backoff = Duration::from_millis(10);
        while super::rt::now() < deadline {
            let req = Request {
                id: self.next_id,
                kind: kind.clone(),
                session,
            };
            self.next_id += 1;
            self.foreign = None;
            match self.attempt(&req) {
                Ok(resp) => match resp.body {
                    ResponseBody::NotLeader(Some(hint)) => {
                        last = format!("redirected to {hint}");
                        self.switch_to(&hint);
                        super::rt::sleep(Duration::from_millis(5));
                    }
                    ResponseBody::NotLeader(None) => {
                        last = format!("{} has no leader", self.current_addr());
                        self.rotate();
                        super::rt::sleep(backoff);
                        backoff = (backoff * 2).min(Duration::from_millis(200));
                    }
                    ResponseBody::Timeout => {
                        last = format!("{} timed out", self.current_addr());
                        super::rt::sleep(backoff);
                        backoff = (backoff * 2).min(Duration::from_millis(200));
                    }
                    // Refused before any work: the same replica, after a
                    // backoff (the leader is still the leader).
                    ResponseBody::Overloaded => {
                        last = format!("{} overloaded", self.current_addr());
                        super::rt::sleep(backoff);
                        backoff = (backoff * 2).min(Duration::from_millis(200));
                    }
                    ResponseBody::Error(e) => return Err(ClientError::Rejected(e)),
                    body => return Ok(body),
                },
                Err(e) => {
                    last = format!("{}: {e}", self.current_addr());
                    self.rotate();
                    super::rt::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_millis(200));
                }
            }
        }
        match self.foreign.take() {
            Some(why) => Err(ClientError::WrongCluster(why)),
            None => Err(ClientError::Unavailable(last)),
        }
    }
}

/// Deadline for re-routing loops. A change in the shard map is progress:
/// it pushes the deadline out (a bounded number of times), because learning
/// that a shard was merged away can itself cost a full per-shard timeout.
struct Settle {
    deadline: Instant,
    timeout: Duration,
    epoch: u64,
    extensions: u32,
    backoff: Duration,
}

impl Settle {
    fn new(timeout: Duration, epoch: u64) -> Settle {
        Settle {
            deadline: super::rt::now() + timeout,
            timeout,
            epoch,
            extensions: 0,
            backoff: Duration::from_millis(2),
        }
    }

    /// Sleep before retrying a shard that said "not now" (frozen, merging,
    /// or no answer in time), so writers do not spin on it.
    fn pause(&mut self) {
        super::rt::sleep(self.backoff);
        self.backoff = (self.backoff * 2).min(Duration::from_millis(100));
    }

    fn check(&mut self, epoch: u64) -> Result<(), ClientError> {
        let now = super::rt::now();
        if epoch != self.epoch && self.extensions < 8 {
            self.epoch = epoch;
            self.extensions += 1;
            self.deadline = self.deadline.max(now + self.timeout);
        }
        if now > self.deadline {
            return Err(ClientError::Unavailable("shard map did not settle".into()));
        }
        Ok(())
    }
}

/// Where a [`ShardedClient`]'s transactional wall time went, measured on
/// the client. The phases do not overlap: `read` includes `lock_wait`, and
/// a timestamp taken while resolving a lock counts as `lock_wait`, not `tso`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TxnStats {
    /// Timestamps from the oracle for `begin` and for the commit timestamp.
    pub tso: Duration,
    pub tso_calls: u64,
    /// Snapshot reads sent to a shard (not those served from the
    /// transaction's own writes), including any lock waits.
    pub read: Duration,
    pub reads: u64,
    /// Requests those reads took: one per `txn_get`, one per shard for a
    /// `txn_get_many` (more when a batch falls back to single reads).
    pub read_rounds: u64,
    /// Inside reads: settling or waiting on another transaction's lock.
    pub lock_wait: Duration,
    pub lock_waits: u64,
    /// Phase 1, one prewrite per shard the transaction writes.
    pub prewrite: Duration,
    pub prewrite_groups: u64,
    /// Phase 2 after the commit timestamp: the primary, then secondaries
    /// (and the rare rollback of secondaries after a lost primary).
    pub commit: Duration,
    /// Commit requests of phase 2: one for the primary's shard (with every
    /// key of the transaction there), one per other shard, and one more if
    /// the primary's shard had to be committed key by key.
    pub commit_requests: u64,
    /// Rolling back what a failed prewrite had locked.
    pub rollback: Duration,
    /// Asking for row holds, waiting for them and giving them back
    /// ([`ShardedClient::hold_rows`]); outside the transaction itself.
    pub hold: Duration,
    /// Hold requests that were granted, and those that were not (the wait
    /// ran out, or the leader could not be asked).
    pub holds: u64,
    pub holds_missed: u64,
}

impl TxnStats {
    /// The difference `self - before`, for attributing one transaction.
    pub fn since(&self, before: &TxnStats) -> TxnStats {
        TxnStats {
            tso: self.tso - before.tso,
            tso_calls: self.tso_calls - before.tso_calls,
            read: self.read - before.read,
            reads: self.reads - before.reads,
            read_rounds: self.read_rounds - before.read_rounds,
            lock_wait: self.lock_wait - before.lock_wait,
            lock_waits: self.lock_waits - before.lock_waits,
            prewrite: self.prewrite - before.prewrite,
            prewrite_groups: self.prewrite_groups - before.prewrite_groups,
            commit: self.commit - before.commit,
            commit_requests: self.commit_requests - before.commit_requests,
            rollback: self.rollback - before.rollback,
            hold: self.hold - before.hold,
            holds: self.holds - before.holds,
            holds_missed: self.holds_missed - before.holds_missed,
        }
    }

    pub fn add(&mut self, o: &TxnStats) {
        self.tso += o.tso;
        self.tso_calls += o.tso_calls;
        self.read += o.read;
        self.reads += o.reads;
        self.read_rounds += o.read_rounds;
        self.lock_wait += o.lock_wait;
        self.lock_waits += o.lock_waits;
        self.prewrite += o.prewrite;
        self.prewrite_groups += o.prewrite_groups;
        self.commit += o.commit;
        self.commit_requests += o.commit_requests;
        self.rollback += o.rollback;
        self.hold += o.hold;
        self.holds += o.holds;
        self.holds_missed += o.holds_missed;
    }
}

/// What a [`ShardedClient`] built with [`ShardedClient::connect`] has asked
/// the meta group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MapStats {
    /// Requests for the map sent to the meta group, answered or not (the
    /// one `connect` makes included).
    pub fetches: u64,
    /// Fetches that replaced the client's map (a higher epoch).
    pub adopted: u64,
    /// Fetches the meta group did not answer in `meta_timeout`.
    pub failed: u64,
    /// `WrongShard` replies naming a shard this client knows was retired
    /// (merged away), refused rather than learned.
    pub retired_hints: u64,
}

/// `map`'s `next_id` and the ids it lists or a pending split creates.
fn adopted_ids(map: &super::ShardMap) -> (u64, Vec<u64>) {
    let mut live: Vec<u64> = map.shards.iter().map(|s| s.id).collect();
    if let Some(super::MapOp::Split { new_shard, .. }) = &map.pending {
        live.push(*new_shard);
    }
    (map.next_id, live)
}

/// The meta group a [`ShardedClient`] fetches its map from.
struct MetaSource {
    client: MetaClient,
    /// No fetch before this time: set by a fetch that brought no newer map
    /// or got no answer, cleared by one that did bring a newer map.
    not_before: Option<Instant>,
}

/// Routes by key over a [`ShardMap`], following `WrongShard` replies to
/// learn splits as they happen. One [`Client`] per shard, created lazily.
///
/// The map is either handed over ([`ShardedClient::new`]: a map file's
/// client, which learns only from the shards' replies) or fetched from the
/// meta group ([`ShardedClient::connect`]). A client of the meta group
/// fetches the map again when a reply says its own is stale. The rule, in
/// full (`docs/sharding.md`, "Meta group, PR 3"):
///
/// 1. `connect` fetches the map and fails without one.
/// 2. A fetch is made when a shard answers `WrongShard` or `Frozen`, or
///    when no address the map lists for a shard answers within `probe`.
/// 3. A fetched map replaces the client's only if its epoch is higher, so
///    the epoch of [`ShardedClient::map`] never goes down. A hint taken
///    from a reply changes ranges and addresses, never the epoch.
/// 4. After a `WrongShard` the reply's descriptor is applied on top of the
///    map as before, unless the map now lists that shard with that range.
///    A map with a `pending` change lists ranges from before the change, so
///    the reply is the newer of the two, and the request goes on from it.
/// 5. A fetch that brought no newer map is not repeated for `meta_pause`,
///    and one that got no answer not for `meta_down_pause`. Requests never
///    wait for the meta group beyond one fetch of `meta_timeout`: with the
///    meta group down they are routed by the map held and by the shards'
///    replies, as a map file's client routes.
pub struct ShardedClient {
    map: super::ShardMap,
    /// The last map fetched from the meta group: its `next_id` and the ids
    /// it lists or a pending split is creating. An id below that `next_id`
    /// and not among them was retired, for good: ids are never reused.
    /// `None` for a client built from a map (`new`): a map file may have
    /// been edited by an earlier client's hints (`rkv --map` writes the
    /// client's map back), and such a map can lack a live shard below its
    /// `next_id`; so can `map` itself, once hints have edited it.
    adopted: Option<(u64, Vec<u64>)>,
    /// The meta group, for a client that fetches its map (`connect`).
    meta: Option<MetaSource>,
    /// Counts every change to `map` (a hint applied, a fetched map
    /// adopted): what a re-routing loop takes as progress.
    changes: u64,
    clients: std::collections::HashMap<u64, Client>, // rt-ok: only looked up
    /// One session across all shards: a write retried on another shard
    /// after a split or merge keeps its number, and the split copy (or the
    /// merge's session copy) lets that shard recognise it.
    session_id: u64,
    seq: u64,
    pub timeout: Duration,
    /// Passed to every per-shard [`Client`]; see [`Client::cluster`].
    pub cluster: u64,
    /// Running totals of transactional time, by phase.
    pub stats: TxnStats,
    /// What refused the last prewrite that ended in
    /// [`TxnError::Conflict`]: a newer commit on a key, or another
    /// transaction's lock on it. For harnesses that count conflicts by row.
    pub last_conflict: Option<Outcome>,
    /// How long a row hold of this client lasts if it is never given back,
    /// and how long a request for one waits ([`ShardedClient::hold_rows`]).
    /// The wait must stay under a per-shard client's reply timeout.
    pub hold_ttl_ms: u64,
    pub hold_wait_ms: u64,
    /// How long this client's transactions' locks live before readers may
    /// roll them back ([`TXN_LOCK_TTL_MS`] unless a harness shortens it).
    pub lock_ttl_ms: u64,
    /// The fields below matter only to a client of the meta group
    /// ([`ShardedClient::connect`]).
    ///
    /// How long a shard may give no answer at any listed address before the
    /// client asks the meta group whether it moved. If the map is no newer
    /// the same shard is tried again, until `timeout`.
    pub probe: Duration,
    /// How long one fetch of the map may take.
    pub meta_timeout: Duration,
    /// No second fetch this soon after one that brought no newer map.
    pub meta_pause: Duration,
    /// No second fetch this soon after one the meta group did not answer.
    pub meta_down_pause: Duration,
    /// Fetches made, adopted and unanswered.
    pub map_stats: MapStats,
    /// For tests: called as each fetch of the map starts, so a test can
    /// act once the client has asked instead of sleeping and hoping.
    #[doc(hidden)]
    pub on_fetch: Option<fn()>,
}

/// How long [`ShardedClient::connect`] waits for the meta group's map.
pub const META_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

impl ShardedClient {
    pub fn new(map: super::ShardMap) -> ShardedClient {
        ShardedClient {
            adopted: None,
            map,
            meta: None,
            changes: 0,
            probe: Duration::from_secs(2),
            meta_timeout: Duration::from_secs(2),
            meta_pause: Duration::from_secs(1),
            meta_down_pause: Duration::from_secs(10),
            map_stats: MapStats::default(),
            on_fetch: None,
            clients: std::collections::HashMap::new(), // rt-ok: only looked up
            session_id: super::rt::random_u64(),
            seq: 0,
            timeout: Duration::from_secs(10),
            cluster: 0,
            stats: TxnStats::default(),
            last_conflict: None,
            hold_ttl_ms: ROW_HOLD_TTL_MS,
            hold_wait_ms: ROW_HOLD_WAIT_MS,
            lock_ttl_ms: TXN_LOCK_TTL_MS,
        }
    }

    /// A client that takes its map from the meta group whose replicas
    /// listen at `meta`, and fetches it again when it looks stale (the rule
    /// is on [`ShardedClient`]). `cluster` is the cluster id every node,
    /// the meta group's included, is checked against (0: unchecked).
    ///
    /// Fails if the meta group gives no map within
    /// [`META_CONNECT_TIMEOUT`], or holds none yet.
    pub fn connect(meta: Vec<String>, cluster: u64) -> Result<ShardedClient, ClientError> {
        let mut source = MetaSource {
            client: MetaClient::new(meta),
            not_before: None,
        };
        source.client.client.cluster = cluster;
        source.client.client.timeout = META_CONNECT_TIMEOUT;
        let map = source.client.get()?.ok_or_else(|| {
            ClientError::Rejected(
                "the meta group holds no shard map yet: run `rkv init-map --meta ...`".into(),
            )
        })?;
        let mut c = ShardedClient::new(map);
        c.adopted = Some(adopted_ids(&c.map));
        c.cluster = cluster;
        c.meta = Some(source);
        c.map_stats.fetches = 1;
        c.map_stats.adopted = 1;
        Ok(c)
    }

    /// A client for one shard's replicas, with this client's settings.
    fn shard_client(&self, addrs: Vec<String>, timeout: Duration) -> Client {
        let mut c = Client::new(addrs);
        c.timeout = timeout;
        c.cluster = self.cluster;
        c
    }

    /// How long one shard is tried before it counts as unreachable: the
    /// whole `timeout` for a map file's client, which has nobody to ask;
    /// `probe` for a client of the meta group.
    fn shard_timeout(&self) -> Duration {
        match self.meta {
            Some(_) => self.timeout.min(self.probe),
            None => self.timeout,
        }
    }

    /// The map requests are routed by. For a client of the meta group: the
    /// newest map fetched, with the ranges and addresses learned from
    /// shards' replies since, and that fetched map's epoch.
    pub fn map(&self) -> &super::ShardMap {
        &self.map
    }

    /// Ask the meta group for its map, unless a recent fetch says not yet,
    /// and take it if its epoch is above this client's. Returns whether the
    /// map was replaced. Never for a map file's client.
    fn refetch(&mut self) -> bool {
        let Some(meta) = self.meta.as_mut() else {
            return false;
        };
        if meta.not_before.is_some_and(|t| super::rt::now() < t) {
            return false;
        }
        meta.client.client.cluster = self.cluster;
        meta.client.client.timeout = self.meta_timeout;
        self.map_stats.fetches += 1;
        if let Some(f) = self.on_fetch {
            f();
        }
        match meta.client.get() {
            Ok(Some(m)) if m.epoch > self.map.epoch => {
                meta.not_before = None;
                self.adopted = Some(adopted_ids(&m));
                self.map = m;
                // Addresses may have changed for any shard.
                self.clients.clear();
                self.changes += 1;
                self.map_stats.adopted += 1;
                true
            }
            Ok(_) => {
                meta.not_before = Some(super::rt::now() + self.meta_pause);
                false
            }
            Err(_) => {
                self.map_stats.failed += 1;
                meta.not_before = Some(super::rt::now() + self.meta_down_pause);
                false
            }
        }
    }

    fn client_for(&mut self, shard: u64) -> &mut Client {
        if !self.clients.contains_key(&shard) {
            let d = self.map.get(shard).expect("shard in map");
            let addrs = self.map.shard_addrs(d);
            let c = self.shard_client(addrs, self.shard_timeout());
            self.clients.insert(shard, c);
        }
        self.clients.get_mut(&shard).unwrap()
    }

    /// `shard` was retired: see [`ShardedClient::adopted`].
    fn retired(&self, shard: u64) -> bool {
        self.adopted
            .as_ref()
            .is_some_and(|(next_id, live)| shard < *next_id && !live.contains(&shard))
    }

    /// A shard answered `WrongShard`: this client's map is stale. A client
    /// of the meta group asks it for the map first. The reply's descriptor
    /// is then applied on top, unless the map now lists that shard with
    /// that range: the map's replica list is the shard's own, while the
    /// reply's addresses are the answering shard's members.
    ///
    /// A reply naming a shard this client knows was retired is refused
    /// (an id below the `next_id` of the last map it fetched from the meta
    /// group and not listed there): ids are never reused, so that shard was
    /// merged away. A client built from a map knows of no retired shard. Only a replica that has not applied the merge still
    /// names it (a split's parent describing its old child), and learning
    /// it would send requests to a shard nobody serves. The answering
    /// shard (`from`) is asked again at its next replica.
    fn hint(&mut self, from: u64, shard: u64, start: Vec<u8>, end: Vec<u8>, addrs: Vec<String>) {
        if self.retired(shard) {
            self.map_stats.retired_hints += 1;
            if let Some(c) = self.clients.get_mut(&from) {
                c.rotate();
            }
            return;
        }
        if self.meta.is_some() {
            self.refetch();
            if self
                .map
                .get(shard)
                .is_some_and(|d| d.start == start && d.end == end)
            {
                return;
            }
        }
        self.learn(shard, start, end, addrs);
    }

    fn learn(&mut self, shard: u64, start: Vec<u8>, end: Vec<u8>, addrs: Vec<String>) {
        let replicas = self
            .map
            .locate(&start)
            .map(|d| d.replicas.clone())
            .unwrap_or_else(|| self.map.nodes.keys().copied().collect());
        let epoch = self.map.epoch;
        self.map.learn(super::ShardDesc {
            id: shard,
            start,
            end,
            replicas,
        });
        if self.meta.is_some() {
            // The epoch names the map the meta group gave; a hint is not one.
            self.map.epoch = epoch;
        }
        self.changes += 1;
        let c = self.shard_client(addrs, self.shard_timeout());
        self.clients.insert(shard, c);
    }

    /// The shard to send a request for `key` to: its owner in the map, or,
    /// for a key in a hole of the map, the nearest shard to its left that
    /// this request has not asked yet (pushed onto `asked`).
    ///
    /// A hole opens when a `WrongShard` reply shrinks a shard to the range
    /// it now serves and the rest of its old range is not known yet (a
    /// client two splits behind). A shard to the left is either the owner
    /// now (it absorbed the range) or an ancestor of the owner, and a
    /// shard's reply to a key past its end names the child its own split
    /// gave that key. Every shard checks a key against its bounds before
    /// serving it, so a wrong guess costs a redirect, never a wrong answer.
    fn route(&self, key: &[u8], asked: &mut Vec<u64>) -> Option<u64> {
        if let Some(d) = self.map.locate(key) {
            return Some(d.id);
        }
        let id = self
            .map
            .shards
            .iter()
            .filter(|s| s.start.as_slice() <= key && !asked.contains(&s.id))
            .max_by(|a, b| a.start.cmp(&b.start))?
            .id;
        asked.push(id);
        Some(id)
    }

    /// The shard owning `shard`'s range was merged away (its replicas no
    /// longer answer): ask the left neighbour, which absorbed it, for its
    /// descriptor. Returns whether the map changed.
    fn refresh_from_left(&mut self, shard: u64) -> bool {
        let Some(d) = self.map.get(shard).cloned() else {
            return false;
        };
        if d.start.is_empty() {
            return false;
        }
        let Some(left) = self.map.shards.iter().find(|s| s.end == d.start).cloned() else {
            return false;
        };
        let addrs = self.map.shard_addrs(&left);
        if addrs.is_empty() {
            return false;
        }
        let mut c = self.shard_client(addrs, Duration::from_secs(2));
        if let Ok(ResponseBody::WrongShard {
            shard: id,
            start,
            end,
            addrs,
        }) = c.call(RequestKind::Describe)
        {
            if id == left.id && (end.is_empty() || end > d.start) {
                self.learn(id, start, end, addrs);
                return true;
            }
        }
        false
    }

    /// One request to `shard`; if its replicas are gone, try to learn who
    /// absorbed the range and report `Timeout` so the caller re-routes.
    fn call_shard(
        &mut self,
        shard: u64,
        kind: RequestKind,
        session: Option<Session>,
    ) -> Result<ResponseBody, ClientError> {
        let deadline = super::rt::now() + self.timeout;
        // Only a client of the meta group goes round this loop again, so
        // only it copies the request.
        let again = self.meta.is_some();
        let mut kind = Some(kind);
        loop {
            // Not in the map any more (a fetched map or a reply dropped it
            // since the caller chose it): the caller routes again.
            if self.map.get(shard).is_none() && !self.clients.contains_key(&shard) {
                return Ok(ResponseBody::Timeout);
            }
            let kind = if again { kind.clone() } else { kind.take() }
                .expect("a map file's client makes one pass");
            match self.client_for(shard).call_session(kind, session) {
                // Merged (or being merged) into its left neighbour: take the
                // meta group's map if it is newer, else learn the
                // neighbour's range if it already covers ours; re-route.
                Ok(ResponseBody::Frozen { .. }) => {
                    if !self.refetch() {
                        self.refresh_from_left(shard);
                    }
                    return Ok(ResponseBody::Timeout);
                }
                Err(ClientError::Unavailable(e)) => {
                    if self.refetch() || self.refresh_from_left(shard) {
                        return Ok(ResponseBody::Timeout);
                    }
                    // A map file's client has waited out `timeout` already.
                    // The meta group's client waited `probe`, and nothing
                    // says the shard moved: keep trying it.
                    if self.meta.is_none() || super::rt::now() >= deadline {
                        return Err(ClientError::Unavailable(e));
                    }
                }
                r => return r,
            }
        }
    }

    /// Run `kind` against the shard owning `key`, re-routing on `WrongShard`.
    fn routed(&mut self, key: &[u8], kind: RequestKind) -> Result<ResponseBody, ClientError> {
        let session = match kind {
            RequestKind::Put { .. } | RequestKind::Delete { .. } => {
                self.seq += 1;
                Some(Session {
                    id: self.session_id,
                    seq: self.seq,
                })
            }
            _ => None,
        };
        // Several keys in one request: only transactional batches.
        let batch = matches!(&kind, RequestKind::Txn(op) if op.keys().len() > 1);
        let mut settle = Settle::new(self.timeout, self.changes);
        let mut asked = Vec::new();
        loop {
            let shard = self
                .route(key, &mut asked)
                .ok_or_else(|| ClientError::Rejected("key not covered by the shard map".into()))?;
            match self.call_shard(shard, kind.clone(), session)? {
                ResponseBody::Timeout => {
                    settle.check(self.changes)?;
                    settle.pause();
                }
                ResponseBody::WrongShard {
                    shard: s,
                    start,
                    end,
                    addrs,
                } => {
                    self.hint(shard, s, start, end, addrs);
                    // The reply was about another key of the request: a
                    // batch whose keys a split has parted. This shard still
                    // owns `key` and would answer the same again, so the
                    // batch is given up and the caller sends its keys one
                    // by one. (A reply about `key` itself moves it out of
                    // the answering shard's range in the map; a request
                    // for one key is retried as before in any case. A
                    // refused reply naming a retired shard changes no map:
                    // a batch then also falls back to single keys, which
                    // the next replica serves.)
                    if batch && self.map.locate(key).is_some_and(|d| d.id == shard) {
                        return Err(ClientError::Rejected(
                            "the request's keys are no longer in one shard".into(),
                        ));
                    }
                    settle.check(self.changes)?;
                }
                body => return Ok(body),
            }
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        match self.routed(
            key,
            RequestKind::Put {
                key: key.to_vec(),
                value: value.to_vec(),
            },
        )? {
            ResponseBody::Ok => Ok(()),
            other => Err(ClientError::Rejected(format!("{other:?}"))),
        }
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<(), ClientError> {
        match self.routed(key, RequestKind::Delete { key: key.to_vec() })? {
            ResponseBody::Ok => Ok(()),
            other => Err(ClientError::Rejected(format!("{other:?}"))),
        }
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        match self.routed(key, RequestKind::Get { key: key.to_vec() })? {
            ResponseBody::Value(v) => Ok(v),
            other => Err(ClientError::Rejected(format!("{other:?}"))),
        }
    }

    /// Ask the shard owning `at` to split there. The new shard's id comes
    /// from this client's map (the admin is the id authority; see
    /// `docs/sharding.md`). Returns the new shard id once the split is
    /// committed and applied on the leader.
    ///
    /// Refused for a client of the meta group: its map is not the id
    /// authority, and the split would not be recorded there. Split with
    /// [`super::MetaAdmin::split`] (`rkv split --meta`).
    pub fn split(&mut self, at: &[u8]) -> Result<u64, ClientError> {
        if self.meta.is_some() {
            return Err(ClientError::Rejected(
                "this client's map comes from the meta group: split with `rkv split --meta`".into(),
            ));
        }
        let new_shard = self.map.next_shard_id();
        let deadline = super::rt::now() + self.timeout;
        let mut asked = Vec::new();
        loop {
            // A retry after a lost reply: the split already applied, and the
            // map has since learned the child it created (this client picked
            // its id). Asking again would reach the child and be refused.
            if let Some(d) = self.map.get(new_shard) {
                if d.start.as_slice() == at {
                    if !self.clients.contains_key(&new_shard) {
                        let addrs = self.map.shard_addrs(d);
                        let c = self.shard_client(addrs, self.timeout);
                        self.clients.insert(new_shard, c);
                    }
                    return Ok(new_shard);
                }
            }
            let shard = self
                .route(at, &mut asked)
                .ok_or_else(|| ClientError::Rejected("key not covered by the shard map".into()))?;
            let kind = RequestKind::Split {
                at: at.to_vec(),
                new_shard,
            };
            match self.client_for(shard).call(kind)? {
                ResponseBody::Ok => {
                    self.map.apply_split(shard, at, new_shard);
                    let addrs = self.map.shard_addrs(self.map.get(new_shard).unwrap());
                    let c = self.shard_client(addrs, self.timeout);
                    self.clients.insert(new_shard, c);
                    return Ok(new_shard);
                }
                ResponseBody::WrongShard {
                    shard: s,
                    start,
                    end,
                    addrs,
                } => {
                    self.learn(s, start, end, addrs);
                    if super::rt::now() > deadline {
                        return Err(ClientError::Unavailable("shard map did not settle".into()));
                    }
                }
                other => return Err(ClientError::Rejected(format!("{other:?}"))),
            }
        }
    }

    /// Ordered scan over `[start, end)` across shards, at most `limit` rows.
    pub fn scan(
        &mut self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: u64,
    ) -> Result<Vec<KvPair>, ClientError> {
        let mut out = Vec::new();
        let mut cursor = start.to_vec();
        let mut settle = Settle::new(self.timeout, self.changes);
        let mut asked = Vec::new();
        loop {
            if let Some(e) = end {
                if cursor.as_slice() >= e {
                    break;
                }
            }
            // A hole in the map is not the end of the key space: ask the
            // shards to its left (`route`) with the rest of the range, and
            // let the replies fill the map in.
            let d = match self.map.locate(&cursor) {
                Some(d) => d.clone(),
                None => {
                    let id = self.route(&cursor, &mut asked).ok_or_else(|| {
                        ClientError::Rejected("key not covered by the shard map".into())
                    })?;
                    super::ShardDesc {
                        id,
                        start: cursor.clone(),
                        end: Vec::new(),
                        replicas: Vec::new(),
                    }
                }
            };
            let shard_end: Option<Vec<u8>> = match (end, d.end.is_empty()) {
                (None, true) => None,
                (None, false) => Some(d.end.clone()),
                (Some(e), true) => Some(e.to_vec()),
                (Some(e), false) => Some(if e < d.end.as_slice() {
                    e.to_vec()
                } else {
                    d.end.clone()
                }),
            };
            let want = limit - out.len() as u64;
            let resp = self.call_shard(
                d.id,
                RequestKind::Scan {
                    start: cursor.clone(),
                    end: shard_end.clone().unwrap_or_default(),
                    limit: want,
                },
                None,
            )?;
            match resp {
                ResponseBody::Kvs(kvs) => {
                    out.extend(kvs);
                    if out.len() as u64 >= limit {
                        break;
                    }
                }
                ResponseBody::Timeout => {
                    settle.check(self.changes)?;
                    settle.pause();
                    continue;
                }
                ResponseBody::WrongShard {
                    shard,
                    start,
                    end,
                    addrs,
                } => {
                    self.hint(d.id, shard, start, end, addrs);
                    settle.check(self.changes)?;
                    continue;
                }
                other => return Err(ClientError::Rejected(format!("{other:?}"))),
            }
            match shard_end {
                Some(e) => cursor = e,
                None => break,
            }
            asked.clear();
            if d.end.is_empty() {
                break;
            }
        }
        Ok(out)
    }
}

/// Why a transaction did not commit.
#[derive(Debug)]
pub enum TxnError {
    /// Another transaction won (write conflict or a lock that did not
    /// clear in time); nothing of this one is visible. Retry from `begin`.
    Conflict(String),
    Client(ClientError),
}

impl From<ClientError> for TxnError {
    fn from(e: ClientError) -> TxnError {
        TxnError::Client(e)
    }
}

impl std::fmt::Display for TxnError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TxnError::Conflict(s) => write!(f, "transaction conflict: {s}"),
            TxnError::Client(e) => write!(f, "{e}"),
        }
    }
}

/// A cross-shard snapshot-isolation transaction: reads at `start_ts`,
/// writes buffered until [`ShardedClient::commit`]. See `docs/txn-2pc.md`.
pub struct Transaction {
    pub start_ts: u64,
    writes: std::collections::BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

impl Transaction {
    pub fn put(&mut self, key: &[u8], value: &[u8]) {
        self.writes.insert(key.to_vec(), Some(value.to_vec()));
    }

    pub fn delete(&mut self, key: &[u8]) {
        self.writes.insert(key.to_vec(), None);
    }

    /// This transaction's own buffered write to `key`, if it made one
    /// (`Some(None)` is a delete).
    pub fn written(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        self.writes.get(key)
    }

    /// This transaction's buffered writes to keys in `[start, end)`, in key
    /// order (`None` is a delete). For range reads that must see them.
    pub fn written_range<'a>(
        &'a self,
        start: &[u8],
        end: &[u8],
    ) -> impl Iterator<Item = (&'a [u8], &'a Option<Vec<u8>>)> + 'a {
        use std::ops::Bound;
        // `[start, start)` is empty; BTreeMap::range panics on start > end.
        let end = if start < end { end } else { start };
        let range = (
            Bound::Included(start.to_vec()),
            Bound::Excluded(end.to_vec()),
        );
        self.writes.range(range).map(|(k, v)| (k.as_slice(), v))
    }

    /// The key whose commit entry decides the transaction (the smallest
    /// written key), if it writes anything.
    pub fn primary(&self) -> Option<&[u8]> {
        self.writes.keys().next().map(|k| k.as_slice())
    }
}

/// Lock lifetime before readers may roll its transaction back.
pub const TXN_LOCK_TTL_MS: u64 = 3_000;

/// How long a row hold lasts if its owner never gives it back.
pub const ROW_HOLD_TTL_MS: u64 = 3_000;
/// How long a request waits for a row another transaction holds before it
/// goes ahead without the hold.
pub const ROW_HOLD_WAIT_MS: u64 = 1_000;

/// Rows held for one transaction: see [`ShardedClient::hold_rows`].
#[must_use = "give the rows back with release_rows"]
pub struct RowHold {
    owner: u64,
    /// The keys granted, grouped by the shard that granted them.
    groups: Vec<Vec<Vec<u8>>>,
}

impl RowHold {
    /// The rows actually held (fewer than asked if a wait ran out).
    pub fn len(&self) -> usize {
        self.groups.iter().map(Vec::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl ShardedClient {
    fn txn_call(&mut self, key: &[u8], op: TxnOp) -> Result<TxnReply, ClientError> {
        match self.routed(key, RequestKind::Txn(op))? {
            ResponseBody::Txn(r) => Ok(r),
            other => Err(ClientError::Rejected(format!("{other:?}"))),
        }
    }

    /// A fresh timestamp from the oracle on shard 0.
    pub fn timestamp(&mut self) -> Result<u64, ClientError> {
        let mut settle = Settle::new(self.timeout, self.changes);
        loop {
            match self.call_shard(0, RequestKind::Txn(TxnOp::Tso { now_ms: 0 }), None)? {
                ResponseBody::Txn(TxnReply::Ts(ts)) => return Ok(ts),
                ResponseBody::Timeout => {
                    settle.check(self.changes)?;
                    settle.pause();
                }
                other => return Err(ClientError::Rejected(format!("timestamp: {other:?}"))),
            }
        }
    }

    /// A timestamp counted under `stats.tso`.
    fn timed_timestamp(&mut self) -> Result<u64, ClientError> {
        let t0 = super::rt::now();
        let r = self.timestamp();
        self.stats.tso += super::rt::elapsed(t0);
        self.stats.tso_calls += 1;
        r
    }

    /// Queue behind the other transactions that will overwrite `keys`.
    ///
    /// Call it before [`ShardedClient::begin`] with the contended rows the
    /// transaction is going to overwrite, and give the rows back with
    /// [`ShardedClient::release_rows`] once it has committed or rolled
    /// back. Holders of a row run one after another: each takes its start
    /// timestamp after the previous one committed, so its prewrite does not
    /// find a newer commit there and the transaction is not thrown away.
    ///
    /// A hold is advice (`rowhold`): it never fails the caller, and nothing
    /// depends on it for isolation. If a row cannot be had within
    /// `hold_wait_ms`, or its shard's leader cannot be asked, the
    /// transaction goes ahead without it and prewrite decides as usual.
    /// Shards are asked in key order, so two callers cannot each hold a
    /// row the other is waiting for.
    pub fn hold_rows(&mut self, keys: &[Vec<u8>]) -> RowHold {
        let t0 = super::rt::now();
        let owner = super::rt::random_u64();
        let mut keys = keys.to_vec();
        keys.sort();
        keys.dedup();
        let mut groups: Vec<(Option<u64>, Vec<Vec<u8>>)> = Vec::new();
        for k in keys {
            let shard = self.map.locate(&k).map(|d| d.id);
            match groups.last_mut() {
                Some((s, g)) if *s == shard && shard.is_some() => g.push(k),
                _ => groups.push((shard, vec![k])),
            }
        }
        let mut hold = RowHold {
            owner,
            groups: Vec::new(),
        };
        for (_, group) in groups {
            let op = TxnOp::Hold {
                owner,
                keys: group.clone(),
                ttl_ms: self.hold_ttl_ms,
                wait_ms: self.hold_wait_ms,
            };
            if !self.hold_call(&group[0], op) {
                // Keep the order: nothing further is asked for once a
                // shard said no.
                self.stats.holds_missed += 1;
                break;
            }
            self.stats.holds += 1;
            hold.groups.push(group);
        }
        self.stats.hold += super::rt::elapsed(t0);
        hold
    }

    /// Give back the rows of [`ShardedClient::hold_rows`], so the next
    /// transaction waiting for them starts. A release that does not arrive
    /// costs the waiters the rest of `hold_ttl_ms`, nothing else.
    pub fn release_rows(&mut self, hold: RowHold) {
        let t0 = super::rt::now();
        let owner = hold.owner;
        for group in hold.groups.into_iter().rev() {
            let key = group[0].clone();
            self.hold_call(&key, TxnOp::Release { owner, keys: group });
        }
        self.stats.hold += super::rt::elapsed(t0);
    }

    /// One hold request to the shard that owns `key`; true if it answered
    /// `Ok`. A shard that moved is asked once more; anything else is a no.
    fn hold_call(&mut self, key: &[u8], op: TxnOp) -> bool {
        for _ in 0..2 {
            let Some(shard) = self.map.locate(key).map(|d| d.id) else {
                return false;
            };
            match self.call_shard(shard, RequestKind::Txn(op.clone()), None) {
                Ok(ResponseBody::Txn(TxnReply::Outcome(Outcome::Ok))) => return true,
                Ok(ResponseBody::WrongShard {
                    shard: s,
                    start,
                    end,
                    addrs,
                }) => self.hint(shard, s, start, end, addrs),
                _ => return false,
            }
        }
        false
    }

    pub fn begin(&mut self) -> Result<Transaction, ClientError> {
        Ok(Transaction {
            start_ts: self.timed_timestamp()?,
            writes: Default::default(),
        })
    }

    /// Snapshot read inside `t` (sees `t`'s own buffered writes). A lock
    /// from another transaction is resolved first: rolled forward if its
    /// primary committed, rolled back if it expired, waited for otherwise.
    pub fn txn_get(&mut self, t: &Transaction, key: &[u8]) -> Result<Option<Vec<u8>>, TxnError> {
        if let Some(v) = t.writes.get(key) {
            return Ok(v.clone());
        }
        let t0 = super::rt::now();
        let r = self.txn_get_remote(t, key);
        self.stats.read += super::rt::elapsed(t0);
        self.stats.reads += 1;
        self.stats.read_rounds += 1;
        r
    }

    /// Snapshot reads of `keys` inside `t`, in the order asked: the same
    /// answers as [`ShardedClient::txn_get`] on each key, in one request
    /// per shard instead of one per key. A key another transaction holds
    /// locked, and a batch its shard would not answer whole (the map
    /// changed under it, or no answer in time), go through the single-key
    /// path, which resolves locks and re-routes.
    pub fn txn_get_many(
        &mut self,
        t: &Transaction,
        keys: &[Vec<u8>],
    ) -> Result<Vec<Option<Vec<u8>>>, TxnError> {
        let mut out: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
        // Positions still to read, grouped by owning shard.
        let mut groups: Vec<(u64, Vec<usize>)> = Vec::new();
        let mut single: Vec<usize> = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            if let Some(v) = t.writes.get(k) {
                out[i] = v.clone();
                continue;
            }
            match self.map.locate(k).map(|d| d.id) {
                Some(shard) => match groups.iter_mut().find(|(s, _)| *s == shard) {
                    Some((_, g)) => g.push(i),
                    None => groups.push((shard, vec![i])),
                },
                None => single.push(i),
            }
        }
        let t0 = super::rt::now();
        let r = self.txn_get_groups(t, keys, groups, single, &mut out);
        self.stats.read += super::rt::elapsed(t0);
        r.map(|()| out)
    }

    fn txn_get_groups(
        &mut self,
        t: &Transaction,
        keys: &[Vec<u8>],
        groups: Vec<(u64, Vec<usize>)>,
        mut single: Vec<usize>,
        out: &mut [Option<Vec<u8>>],
    ) -> Result<(), TxnError> {
        for (shard, at) in groups {
            if at.len() == 1 {
                single.push(at[0]);
                continue;
            }
            let op = TxnOp::MultiGet {
                keys: at.iter().map(|&i| keys[i].clone()).collect(),
                ts: t.start_ts,
            };
            self.stats.read_rounds += 1;
            match self.call_shard(shard, RequestKind::Txn(op), None) {
                Ok(ResponseBody::Txn(TxnReply::Reads(reads))) if reads.len() == at.len() => {
                    for (&i, r) in at.iter().zip(reads) {
                        match r {
                            Read::Value(v) => {
                                out[i] = v;
                                self.stats.reads += 1;
                            }
                            Read::Locked(_) => single.push(i),
                        }
                    }
                }
                Ok(ResponseBody::WrongShard {
                    shard: s,
                    start,
                    end,
                    addrs,
                }) => {
                    self.hint(shard, s, start, end, addrs);
                    single.extend(at);
                }
                // Anything else: let the single-key path retry or report it.
                _ => single.extend(at),
            }
        }
        for i in single {
            out[i] = self.txn_get_remote(t, &keys[i])?;
            self.stats.reads += 1;
            self.stats.read_rounds += 1;
        }
        Ok(())
    }

    fn txn_get_remote(&mut self, t: &Transaction, key: &[u8]) -> Result<Option<Vec<u8>>, TxnError> {
        let deadline = super::rt::now() + self.timeout;
        loop {
            let op = TxnOp::Get {
                key: key.to_vec(),
                ts: t.start_ts,
            };
            match self.txn_call(key, op)? {
                TxnReply::Read(Read::Value(v)) => return Ok(v),
                TxnReply::Read(Read::Locked(l)) => {
                    let w0 = super::rt::now();
                    self.stats.lock_waits += 1;
                    let settled = self.resolve(key, &l);
                    let settled = match settled {
                        Ok(s) => s,
                        Err(e) => {
                            self.stats.lock_wait += super::rt::elapsed(w0);
                            return Err(e.into());
                        }
                    };
                    if !settled {
                        if super::rt::now() > deadline {
                            self.stats.lock_wait += super::rt::elapsed(w0);
                            return Err(TxnError::Conflict(format!(
                                "key locked by transaction {}",
                                l.start_ts
                            )));
                        }
                        super::rt::sleep(Duration::from_millis(5));
                    }
                    self.stats.lock_wait += super::rt::elapsed(w0);
                }
                other => return Err(ClientError::Rejected(format!("{other:?}")).into()),
            }
        }
    }

    /// Group `muts` by the shard that owns each key, keeping key order; the
    /// group holding the smallest key (the primary) comes first.
    fn by_shard(&self, muts: Vec<Mutation>) -> Vec<Vec<Mutation>> {
        let mut groups: Vec<(Option<u64>, Vec<Mutation>)> = Vec::new();
        for m in muts {
            let shard = self.map.locate(&m.0).map(|d| d.id);
            match groups
                .iter_mut()
                .find(|(s, _)| *s == shard && shard.is_some())
            {
                Some((_, g)) => g.push(m),
                None => groups.push((shard, vec![m])),
            }
        }
        groups.into_iter().map(|(_, g)| g).collect()
    }

    /// Prewrite one shard's mutations in one log entry (all or nothing on
    /// the server). A lock held by a finished or expired transaction is
    /// resolved and the batch retried; a live one is returned. If the batch
    /// cannot be routed as a unit (the map changed under it), fall back to
    /// one key per request.
    fn prewrite_group(
        &mut self,
        start_ts: u64,
        primary: &[u8],
        ttl: u64,
        group: &[Mutation],
    ) -> Result<TxnReply, ClientError> {
        let op = TxnOp::Prewrite {
            start_ts,
            primary: primary.to_vec(),
            ttl,
            muts: group.to_vec(),
        };
        loop {
            let reply = match self.txn_call(&group[0].0, op.clone()) {
                Ok(r) => r,
                Err(e) if group.len() == 1 => return Err(e),
                Err(_) => {
                    for m in group {
                        match self.prewrite_group(
                            start_ts,
                            primary,
                            ttl,
                            std::slice::from_ref(m),
                        )? {
                            TxnReply::Outcome(Outcome::Ok) => {}
                            other => return Ok(other),
                        }
                    }
                    return Ok(TxnReply::Outcome(Outcome::Ok));
                }
            };
            match reply {
                TxnReply::Outcome(Outcome::Locked { key, lock }) => {
                    // Clears expired or finished transactions; a live one
                    // makes us abort rather than wait (no deadlock).
                    if !self.resolve(&key, &lock)? {
                        return Ok(TxnReply::Outcome(Outcome::Locked { key, lock }));
                    }
                }
                r => return Ok(r),
            }
        }
    }

    /// Commit or roll back `keys` (one shard's), one request per shard
    /// when the map allows, else one per key.
    fn finish_group(
        &mut self,
        keys: &[Vec<u8>],
        op: impl Fn(Vec<Vec<u8>>) -> TxnOp,
    ) -> Result<TxnReply, ClientError> {
        match self.txn_call(&keys[0], op(keys.to_vec())) {
            Ok(r) => Ok(r),
            Err(e) if keys.len() == 1 => Err(e),
            Err(_) => {
                let mut last = TxnReply::Outcome(Outcome::Ok);
                for k in keys {
                    last = self.txn_call(k, op(vec![k.clone()]))?;
                    if !matches!(last, TxnReply::Outcome(Outcome::Ok)) {
                        return Ok(last);
                    }
                }
                Ok(last)
            }
        }
    }

    /// Two-phase commit. Returns the commit timestamp. On `Conflict`
    /// nothing is visible and every lock taken has been removed.
    ///
    /// Mutations are batched per shard: phase 1 is one prewrite entry per
    /// shard (the primary's shard first, so a secondary's lock always points
    /// at a primary that was locked before it), the commit point is the
    /// commit entry for the primary's shard (which carries the primary), and
    /// the other shards' commits follow.
    pub fn commit(&mut self, t: Transaction) -> Result<u64, TxnError> {
        let muts: Vec<Mutation> = t.writes.into_iter().collect();
        let Some((primary, _)) = muts.first().cloned() else {
            return Ok(t.start_ts);
        };
        let start_ts = t.start_ts;
        let ttl = txn::ms(self.lock_ttl_ms);
        let groups = self.by_shard(muts);
        let mut locked: Vec<Vec<Vec<u8>>> = Vec::new();
        for g in &groups {
            let keys: Vec<Vec<u8>> = g.iter().map(|m| m.0.clone()).collect();
            let p0 = super::rt::now();
            let reply = self.prewrite_group(start_ts, &primary, ttl, g);
            self.stats.prewrite += super::rt::elapsed(p0);
            self.stats.prewrite_groups += 1;
            match reply? {
                TxnReply::Outcome(Outcome::Ok) => locked.push(keys),
                other => {
                    // Roll back what we locked, primary's group last: until
                    // the primary is rolled back, readers wait on our locks.
                    // The failed group may be half done after a per-key
                    // fallback; roll it back too.
                    locked.push(keys);
                    let r0 = super::rt::now();
                    for ks in locked.iter().rev() {
                        let r = self.finish_group(ks, |keys| TxnOp::Rollback { keys, start_ts });
                        if let Err(e) = r {
                            self.stats.rollback += super::rt::elapsed(r0);
                            return Err(e.into());
                        }
                    }
                    self.stats.rollback += super::rt::elapsed(r0);
                    if let TxnReply::Outcome(o) = &other {
                        self.last_conflict = Some(o.clone());
                    }
                    return Err(TxnError::Conflict(format!("{other:?}")));
                }
            }
        }
        // Phase 2. The primary's commit entry is the commit point.
        let commit_ts = self.timed_timestamp()?;
        let c0 = super::rt::now();
        let r = self.commit_phase2(&primary, &locked, start_ts, commit_ts);
        self.stats.commit += super::rt::elapsed(c0);
        r
    }

    fn commit_phase2(
        &mut self,
        primary: &[u8],
        locked: &[Vec<Vec<u8>>],
        start_ts: u64,
        commit_ts: u64,
    ) -> Result<u64, TxnError> {
        let primary = primary.to_vec();
        let commit = |keys| TxnOp::Commit {
            keys,
            start_ts,
            commit_ts,
        };
        let first = &locked[0];
        debug_assert_eq!(first[0], primary);
        // The primary alone first: if a per-key fallback were needed, the
        // commit point must still be the primary's own entry.
        // `whole`: the reply is for the primary's whole group, not for the
        // primary alone.
        self.stats.commit_requests += 1;
        let (primary_reply, whole) = if first.len() == 1 {
            (self.txn_call(&primary, commit(first.clone()))?, true)
        } else {
            match self.txn_call(&primary, commit(first.clone())) {
                Ok(r) => (r, true),
                Err(_) => (
                    self.txn_call(&primary, commit(vec![primary.clone()]))?,
                    false,
                ),
            }
        };
        match primary_reply {
            TxnReply::Outcome(Outcome::Ok) => {}
            other => {
                // A reader rolled us back after our lock expired.
                for ks in locked.iter().skip(1) {
                    self.finish_group(ks, |keys| TxnOp::Rollback { keys, start_ts })?;
                }
                return Err(TxnError::Conflict(format!("primary: {other:?}")));
            }
        }
        // Committed. Secondaries (including any of the primary's group a
        // fallback left behind): a failure here is repaired by readers.
        // A group that committed whole has nothing left behind: committing
        // its other keys again would be one more Raft round for nothing.
        if !whole {
            self.stats.commit_requests += 1;
            let _ = self.finish_group(&first[1..], commit);
        }
        for ks in locked.iter().skip(1) {
            self.stats.commit_requests += 1;
            let _ = self.finish_group(ks, commit);
        }
        Ok(commit_ts)
    }

    /// Final outcome of the transaction that started at `start_ts` with
    /// primary key `primary`: its commit timestamp, or `None` if it did not
    /// commit. One still in flight is waited for until its lock expires and
    /// is then rolled back; one whose prewrite never reached the primary
    /// gets a rollback marker, so a delayed prewrite cannot commit it later.
    /// For harnesses settling commits that returned no answer.
    pub fn txn_outcome(&mut self, primary: &[u8], start_ts: u64) -> Result<Option<u64>, TxnError> {
        let deadline = super::rt::now() + self.timeout;
        loop {
            let check = TxnOp::Check {
                key: primary.to_vec(),
                start_ts,
            };
            match self.txn_call(primary, check)? {
                TxnReply::Status(KeyStatus::Committed { commit_ts }) => return Ok(Some(commit_ts)),
                TxnReply::Status(KeyStatus::RolledBack) => return Ok(None),
                TxnReply::Status(KeyStatus::Missing) => {
                    let rb = TxnOp::Rollback {
                        keys: vec![primary.to_vec()],
                        start_ts,
                    };
                    self.txn_call(primary, rb)?;
                }
                TxnReply::Status(KeyStatus::Locked(l)) => {
                    if !self.resolve(primary, &l)? {
                        if super::rt::now() > deadline {
                            return Err(TxnError::Conflict(format!(
                                "transaction {start_ts} still locked"
                            )));
                        }
                        super::rt::sleep(Duration::from_millis(20));
                    }
                }
                other => return Err(ClientError::Rejected(format!("{other:?}")).into()),
            }
        }
    }

    /// Settle the transaction holding `lock` on `key`. Returns false if it
    /// is still running (lock alive), true once `key` is unlocked.
    fn resolve(&mut self, key: &[u8], lock: &Lock) -> Result<bool, ClientError> {
        let check = TxnOp::Check {
            key: lock.primary.clone(),
            start_ts: lock.start_ts,
        };
        let decided = match self.txn_call(&lock.primary.clone(), check)? {
            TxnReply::Status(KeyStatus::Committed { commit_ts }) => Some(Some(commit_ts)),
            TxnReply::Status(KeyStatus::RolledBack) => Some(None),
            TxnReply::Status(KeyStatus::Locked(l)) if !l.expired_at(self.timestamp()?) => None,
            // Expired or missing: roll the primary back. Exactly one of
            // this and the owner's commit of the primary applies.
            TxnReply::Status(_) => {
                let rb = TxnOp::Rollback {
                    keys: vec![lock.primary.clone()],
                    start_ts: lock.start_ts,
                };
                match self.txn_call(&lock.primary.clone(), rb)? {
                    TxnReply::Outcome(Outcome::Committed { commit_ts }) => Some(Some(commit_ts)),
                    _ => Some(None),
                }
            }
            other => return Err(ClientError::Rejected(format!("{other:?}"))),
        };
        let Some(outcome) = decided else {
            return Ok(false);
        };
        if key != lock.primary.as_slice() {
            let op = match outcome {
                Some(commit_ts) => TxnOp::Commit {
                    keys: vec![key.to_vec()],
                    start_ts: lock.start_ts,
                    commit_ts,
                },
                None => TxnOp::Rollback {
                    keys: vec![key.to_vec()],
                    start_ts: lock.start_ts,
                },
            };
            self.txn_call(key, op)?;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replicated::{MapOp, ShardDesc, ShardMap};
    use std::collections::BTreeMap;

    #[test]
    fn retired_means_below_a_fetched_maps_next_id_and_neither_listed_nor_pending() {
        let nodes: BTreeMap<u64, String> = [(1, "127.0.0.1:1".to_string())].into();
        let mut m = ShardMap::single(nodes);
        // Shards 0 and 2 live, 1 merged away; 3 is a pending split's new
        // shard below `next_id` (the admin picks it at or above today, so
        // this pins the exclusion for an admin that raises `next_id`).
        m.shards = vec![
            ShardDesc {
                id: 0,
                start: vec![],
                end: b"m".to_vec(),
                replicas: vec![1],
            },
            ShardDesc {
                id: 2,
                start: b"m".to_vec(),
                end: vec![],
                replicas: vec![1],
            },
        ];
        m.next_id = 4;
        m.pending = Some(MapOp::Split {
            shard: 2,
            at: b"t".to_vec(),
            new_shard: 3,
        });
        // Built from a map (it may be a hint-edited file): nothing counts
        // as retired.
        let mut c = ShardedClient::new(m.clone());
        assert!(!c.retired(1));
        // Fetched from the meta group.
        c.adopted = Some(adopted_ids(&m));
        assert!(c.retired(1));
        assert!(!c.retired(0) && !c.retired(2));
        assert!(!c.retired(3), "a pending split's new shard");
        assert!(!c.retired(4) && !c.retired(9), "not handed out yet");
        // A hint that edits the map (here dropping shard 2) changes
        // nothing: only an adopted map decides.
        c.map.learn(ShardDesc {
            id: 7,
            start: b"m".to_vec(),
            end: vec![],
            replicas: vec![1],
        });
        assert!(!c.retired(2) && !c.retired(5) && !c.retired(7));
    }

    /// `[start, end)`: a write at `start` is in, one at `end` is out, the
    /// keys just inside each bound are in, and an empty or reversed range
    /// returns nothing (a unique index's `range` has entry keys equal to
    /// both bounds).
    #[test]
    fn written_range_includes_start_and_excludes_end() {
        let mut t = Transaction {
            start_ts: 1,
            writes: BTreeMap::new(),
        };
        for k in [&b"a"[..], b"b", b"b\x00", b"c", b"c\x00", b"d"] {
            t.put(k, k);
        }
        t.delete(b"bz");
        let keys = |s: &[u8], e: &[u8]| -> Vec<Vec<u8>> {
            t.written_range(s, e).map(|(k, _)| k.to_vec()).collect()
        };
        // Exactly `start` is returned, exactly `end` is not; "b\0" is just
        // above start and "bz" (a delete, returned as one) just below end.
        assert_eq!(keys(b"b", b"c"), [&b"b"[..], b"b\x00", b"bz"]);
        let deleted: Vec<_> = t.written_range(b"bz", b"c").collect();
        assert_eq!(deleted, [(&b"bz"[..], &None)]);
        // The key just above `end` is out, and so is `end`'s own write.
        assert_eq!(keys(b"c", b"c\x00"), [&b"c"[..]]);
        assert!(keys(b"b\x00\x00", b"bz").is_empty());
        // Empty and reversed ranges.
        assert!(keys(b"b", b"b").is_empty());
        assert!(keys(b"c", b"b").is_empty());
        assert!(keys(b"z", b"a").is_empty());
        // Unbounded-looking extremes still respect the bounds.
        assert_eq!(keys(b"", b"b"), [&b"a"[..]]);
        assert_eq!(keys(b"d", b"\xff"), [&b"d"[..]]);
    }
}
