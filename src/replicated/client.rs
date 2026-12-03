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

    fn call(&mut self, kind: RequestKind) -> Result<ResponseBody, ClientError> {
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
