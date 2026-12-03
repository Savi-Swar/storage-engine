//! Blocking client: one connection at a time, follows `NotLeader` hints,
//! retries on `Timeout` and connection errors until its deadline.

use super::command::{Request, RequestKind, Response, ResponseBody};
use super::transport::{read_frame, write_frame, TAG_REQUEST, TAG_RESPONSE};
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
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::Unavailable(s) => write!(f, "unavailable: {s}"),
            ClientError::Rejected(s) => write!(f, "rejected: {s}"),
        }
    }
}

impl std::error::Error for ClientError {}

pub struct Client {
    addrs: Vec<String>,
    cur: usize,
    conn: Option<TcpStream>,
    next_id: u64,
    /// Total time one call may spend retrying.
    pub timeout: Duration,
    /// Per-attempt socket read timeout.
    pub rpc_timeout: Duration,
}

impl Client {
    pub fn new(addrs: Vec<String>) -> Client {
        assert!(!addrs.is_empty(), "client needs at least one address");
        Client {
            addrs,
            cur: 0,
            conn: None,
            next_id: 1,
            timeout: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(2),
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
        self.conn = Some(s);
        Ok(())
    }

    fn attempt(&mut self, req: &Request) -> io::Result<Response> {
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
    pub fn call(&mut self, kind: RequestKind) -> Result<ResponseBody, ClientError> {
        let deadline = Instant::now() + self.timeout;
        let mut last = String::from("no attempt");
        let mut backoff = Duration::from_millis(10);
        while Instant::now() < deadline {
            let req = Request {
                id: self.next_id,
                kind: kind.clone(),
            };
            self.next_id += 1;
            match self.attempt(&req) {
                Ok(resp) => match resp.body {
                    ResponseBody::NotLeader(Some(hint)) => {
                        last = format!("redirected to {hint}");
                        self.switch_to(&hint);
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    ResponseBody::NotLeader(None) => {
                        last = format!("{} has no leader", self.current_addr());
                        self.rotate();
                        std::thread::sleep(backoff);
                        backoff = (backoff * 2).min(Duration::from_millis(200));
                    }
                    ResponseBody::Timeout => {
                        last = format!("{} timed out", self.current_addr());
                        std::thread::sleep(backoff);
                        backoff = (backoff * 2).min(Duration::from_millis(200));
                    }
                    ResponseBody::Error(e) => return Err(ClientError::Rejected(e)),
                    body => return Ok(body),
                },
                Err(e) => {
                    last = format!("{}: {e}", self.current_addr());
                    self.rotate();
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_millis(200));
                }
            }
        }
        Err(ClientError::Unavailable(last))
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
            deadline: Instant::now() + timeout,
            timeout,
            epoch,
            extensions: 0,
            backoff: Duration::from_millis(2),
        }
    }

    /// Sleep before retrying a shard that said "not now" (frozen, merging,
    /// or no answer in time), so writers do not spin on it.
    fn pause(&mut self) {
        std::thread::sleep(self.backoff);
        self.backoff = (self.backoff * 2).min(Duration::from_millis(100));
    }

    fn check(&mut self, epoch: u64) -> Result<(), ClientError> {
        let now = Instant::now();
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

/// Routes by key over a [`ShardMap`], following `WrongShard` replies to
/// learn splits as they happen. One [`Client`] per shard, created lazily.
pub struct ShardedClient {
    map: super::ShardMap,
    clients: std::collections::HashMap<u64, Client>,
    pub timeout: Duration,
}

impl ShardedClient {
    pub fn new(map: super::ShardMap) -> ShardedClient {
        ShardedClient {
            map,
            clients: std::collections::HashMap::new(),
            timeout: Duration::from_secs(10),
        }
    }

    pub fn map(&self) -> &super::ShardMap {
        &self.map
    }

    fn client_for(&mut self, shard: u64) -> &mut Client {
        if !self.clients.contains_key(&shard) {
            let d = self.map.get(shard).expect("shard in map");
            let addrs = self.map.shard_addrs(d);
            let mut c = Client::new(addrs);
            c.timeout = self.timeout;
            self.clients.insert(shard, c);
        }
        self.clients.get_mut(&shard).unwrap()
    }

    fn learn(&mut self, shard: u64, start: Vec<u8>, end: Vec<u8>, addrs: Vec<String>) {
        let replicas = self
            .map
            .locate(&start)
            .map(|d| d.replicas.clone())
            .unwrap_or_else(|| self.map.nodes.keys().copied().collect());
        self.map.learn(super::ShardDesc {
            id: shard,
            start,
            end,
            replicas,
        });
        let mut c = Client::new(addrs);
        c.timeout = self.timeout;
        self.clients.insert(shard, c);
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
        let mut c = Client::new(addrs);
        c.timeout = Duration::from_secs(2);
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
    fn call_shard(&mut self, shard: u64, kind: RequestKind) -> Result<ResponseBody, ClientError> {
        match self.client_for(shard).call(kind) {
            // Merged (or being merged) into its left neighbour: learn the
            // neighbour's range if it already covers ours, then re-route.
            Ok(ResponseBody::Frozen { .. }) => {
                self.refresh_from_left(shard);
                Ok(ResponseBody::Timeout)
            }
            Err(ClientError::Unavailable(e)) => {
                if self.refresh_from_left(shard) {
                    Ok(ResponseBody::Timeout)
                } else {
                    Err(ClientError::Unavailable(e))
                }
            }
            r => r,
        }
    }

    /// Run `kind` against the shard owning `key`, re-routing on `WrongShard`.
    fn routed(&mut self, key: &[u8], kind: RequestKind) -> Result<ResponseBody, ClientError> {
        let mut settle = Settle::new(self.timeout, self.map.epoch);
        loop {
            let shard =
                self.map.locate(key).map(|d| d.id).ok_or_else(|| {
                    ClientError::Rejected("key not covered by the shard map".into())
                })?;
            match self.call_shard(shard, kind.clone())? {
                ResponseBody::Timeout => {
                    settle.check(self.map.epoch)?;
                    settle.pause();
                }
                ResponseBody::WrongShard {
                    shard: s,
                    start,
                    end,
                    addrs,
                } => {
                    self.learn(s, start, end, addrs);
                    settle.check(self.map.epoch)?;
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
    pub fn split(&mut self, at: &[u8]) -> Result<u64, ClientError> {
        let new_shard = self.map.next_shard_id();
        let deadline = Instant::now() + self.timeout;
        loop {
            let shard =
                self.map.locate(at).map(|d| d.id).ok_or_else(|| {
                    ClientError::Rejected("key not covered by the shard map".into())
                })?;
            let kind = RequestKind::Split {
                at: at.to_vec(),
                new_shard,
            };
            match self.client_for(shard).call(kind)? {
                ResponseBody::Ok => {
                    self.map.apply_split(shard, at, new_shard);
                    let addrs = self.map.shard_addrs(self.map.get(new_shard).unwrap());
                    let mut c = Client::new(addrs);
                    c.timeout = self.timeout;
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
                    if Instant::now() > deadline {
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
        let mut settle = Settle::new(self.timeout, self.map.epoch);
        loop {
            if let Some(e) = end {
                if cursor.as_slice() >= e {
                    break;
                }
            }
            let Some(d) = self.map.locate(&cursor).cloned() else {
                break;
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
            )?;
            match resp {
                ResponseBody::Kvs(kvs) => {
                    out.extend(kvs);
                    if out.len() as u64 >= limit {
                        break;
                    }
                }
                ResponseBody::Timeout => {
                    settle.check(self.map.epoch)?;
                    settle.pause();
                    continue;
                }
                ResponseBody::WrongShard {
                    shard,
                    start,
                    end,
                    addrs,
                } => {
                    self.learn(shard, start, end, addrs);
                    settle.check(self.map.epoch)?;
                    continue;
                }
                other => return Err(ClientError::Rejected(format!("{other:?}"))),
            }
            match shard_end {
                Some(e) => cursor = e,
                None => break,
            }
            if d.end.is_empty() {
                break;
            }
        }
        Ok(out)
    }
}
