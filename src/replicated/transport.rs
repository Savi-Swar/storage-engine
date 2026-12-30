//! Length-prefixed frames over TCP.
//!
//! ```text
//! frame = len u32 (of what follows) | tag u8 | payload
//!   tag 1  Raft message        (peer -> peer): varint shard | message;
//!          a frame for another shard is dropped, so a misconfigured
//!          address cannot feed one group's log into another's
//!   tag 2  client Request      (client -> server)
//!   tag 3  client Response     (server -> client)
//!   tag 4  Hello               (either way): varint cluster id
//! ```
//!
//! A cluster id (random, the same on every member; 0 for none) keeps one
//! cluster's traffic out of another's. A connection that opens with a
//! Hello gets the listener's id back and is closed if the two differ, so
//! a client or peer pointed at the wrong cluster's port (a port reused
//! after a restart, a stale map) is refused instead of served. A listener
//! with an id takes Raft frames only after a matching Hello; clients may
//! skip the Hello and go unchecked.
//!
//! Peers get one outbound connection each, owned by a sender thread with a
//! bounded queue; when the queue is full or the peer is down, messages are
//! dropped (Raft retries). Inbound connections get a reader thread that
//! turns frames into [`Event`]s for the server loop.

use super::command::{Request, Response};
use crate::coding::{get_varint, put_varint};
use crate::raft::codec::{decode_message, encode_message, get_bytes, put_bytes};
use crate::raft::{Message, NodeId};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::collections::HashSet; // rt-ok: only looked up
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TrySendError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

pub const TAG_RAFT: u8 = 1;
pub const TAG_REQUEST: u8 = 2;
pub const TAG_RESPONSE: u8 = 3;
pub const TAG_HELLO: u8 = 4;
const MAX_FRAME: usize = 256 << 20;

pub fn write_frame(w: &mut impl Write, tag: u8, payload: &[u8]) -> io::Result<()> {
    let len = (payload.len() + 1) as u32;
    let mut buf = Vec::with_capacity(payload.len() + 5);
    buf.extend_from_slice(&len.to_le_bytes());
    buf.push(tag);
    buf.extend_from_slice(payload);
    w.write_all(&buf)
}

pub fn read_frame(r: &mut impl Read) -> io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    r.read_exact(&mut hdr)?;
    let len = u32::from_le_bytes(hdr) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad frame length",
        ));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body)?;
    let tag = body[0];
    body.drain(..1);
    Ok((tag, body))
}

/// Open a connection's identity check: send our cluster id and read the
/// other side's. `Ok(theirs)`; the caller decides what a mismatch means.
/// Uses the stream's read timeout.
pub fn hello(s: &mut TcpStream, cluster: u64) -> io::Result<u64> {
    let mut b = Vec::new();
    put_varint(&mut b, cluster);
    write_frame(s, TAG_HELLO, &b)?;
    match read_frame(s)? {
        (TAG_HELLO, payload) => get_varint(&payload, &mut 0)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad hello")),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a hello",
        )),
    }
}

/// Writes responses back on the connection a request came in on, or (in a
/// simulation) hands them to whoever sent the request.
#[derive(Clone)]
pub struct Replier {
    to: ReplyTo,
}

impl std::fmt::Debug for Replier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Replier")
    }
}

#[derive(Clone)]
enum ReplyTo {
    Tcp(Arc<Mutex<TcpStream>>),
    Fn(Arc<dyn Fn(&Response) + Send + Sync>),
}

impl Replier {
    /// A replier that calls `f` with each response.
    pub fn from_fn(f: impl Fn(&Response) + Send + Sync + 'static) -> Replier {
        Replier {
            to: ReplyTo::Fn(Arc::new(f)),
        }
    }

    pub fn reply(&self, resp: &Response) {
        match &self.to {
            ReplyTo::Tcp(stream) => {
                let mut s = stream.lock();
                let _ = write_frame(&mut *s, TAG_RESPONSE, &resp.encode());
            }
            ReplyTo::Fn(f) => f(resp),
        }
    }
}

/// The most client requests a replica keeps waiting in its server loop's
/// queue. Past it, a connection's reader answers a new request
/// [`ResponseBody::Overloaded`](super::command::ResponseBody::Overloaded)
/// itself, so a burst cannot queue without bound, and a status request
/// (never refused) waits behind at most this many requests.
pub const MAX_QUEUED_REQUESTS: u64 = 4096;

/// Admission control's counts for one replica's queue, shared by its
/// connections' readers (which add) and its server loop (which takes).
#[derive(Default)]
pub struct Admission {
    /// Client requests in the queue now.
    pub queued: AtomicU64,
    /// The most there have been at once.
    pub queued_peak: AtomicU64,
    /// Requests answered `Overloaded` here: at [`MAX_QUEUED_REQUESTS`], or
    /// a client write while `pending_writes` is at the leader's bound.
    pub refused: AtomicU64,
    /// The writes the server loop held pending when it last looked (set
    /// by the loop): a client write that arrives while this is at
    /// [`MAX_PENDING_WRITES`](super::server::MAX_PENDING_WRITES) is refused
    /// here, so a burst's refusals do not take the loop's time. The loop
    /// still checks its own count before proposing.
    pub pending_writes: AtomicU64,
}

impl Admission {
    /// One client request taken off the queue by the server loop.
    pub fn taken(&self) {
        self.queued.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Where one replica's inbound traffic goes: its server loop's events,
/// filtered by shard, cluster and fault injection the same way for a TCP
/// connection and for a simulated network.
#[derive(Clone)]
pub struct Inbox {
    pub events: Sender<Event>,
    pub chaos: Arc<Chaos>,
    pub shard: u64,
    pub cluster: u64,
    /// The queue's admission bound; each `Event::Client` sent counts here
    /// until the server loop takes it.
    pub admission: Arc<Admission>,
}

impl Inbox {
    /// A Raft frame's payload (`varint shard | bytes from_addr | message`).
    /// Frames for another shard, undecodable ones and ones from a peer the
    /// chaos partition blocks are dropped. False if the server is gone.
    pub fn raft(&self, payload: &[u8]) -> bool {
        let mut p = 0;
        if get_varint(payload, &mut p) != Some(self.shard) {
            return true;
        }
        let Some(from_addr) = get_bytes(payload, &mut p) else {
            return true;
        };
        let from_addr = String::from_utf8_lossy(from_addr).into_owned();
        if let Some(m) = decode_message(&payload[p..]) {
            if self.chaos.blocks(m.from) {
                return true;
            }
            return self.events.send(Event::Raft(m, from_addr)).is_ok();
        }
        true
    }

    /// A client request. Fault injection is applied here, off the server
    /// loop, so a heal gets through even when that loop is buried under the
    /// backlog the fault itself created (a stalled disk at 10 ms heartbeats
    /// queues thousands of messages). False if the server is gone.
    pub fn request(&self, r: Request, replier: Replier) -> bool {
        match r {
            Request {
                id,
                session: _,
                kind:
                    super::command::RequestKind::Chaos {
                        partition_from,
                        disk_stall_ms,
                    },
            } => {
                let body = if self.chaos.enabled {
                    *self.chaos.partition.lock() = partition_from.into_iter().collect();
                    self.chaos
                        .disk_stall_ms
                        .store(disk_stall_ms, Ordering::Relaxed);
                    super::command::ResponseBody::Ok
                } else {
                    super::command::ResponseBody::Error("chaos disabled".into())
                };
                replier.reply(&Response { id, body });
                true
            }
            Request {
                id,
                session: _,
                kind: super::command::RequestKind::ClockSkew { ns },
            } => {
                let body = if self.chaos.enabled {
                    super::rt::set_wall_skew(ns);
                    super::command::ResponseBody::Ok
                } else {
                    super::command::ResponseBody::Error("chaos disabled".into())
                };
                replier.reply(&Response { id, body });
                true
            }
            Request {
                id,
                session: _,
                kind: super::command::RequestKind::HoldReads { on },
            } => {
                let body = if self.chaos.enabled {
                    // Released reads are served on the server's next tick.
                    self.chaos.hold_reads.store(on, Ordering::Relaxed);
                    super::command::ResponseBody::Ok
                } else {
                    super::command::ResponseBody::Error("chaos disabled".into())
                };
                replier.reply(&Response { id, body });
                true
            }
            r => {
                if r.kind.is_client_write()
                    && self.admission.pending_writes.load(Ordering::Relaxed)
                        >= super::server::MAX_PENDING_WRITES as u64
                {
                    self.admission.refused.fetch_add(1, Ordering::Relaxed);
                    replier.reply(&Response {
                        id: r.id,
                        body: super::command::ResponseBody::Overloaded,
                    });
                    return true;
                }
                let ahead = self.admission.queued.fetch_add(1, Ordering::Relaxed);
                // A status request is always queued: it is how an operator
                // sees the overload.
                if ahead >= MAX_QUEUED_REQUESTS
                    && !matches!(r.kind, super::command::RequestKind::Status)
                {
                    self.admission.queued.fetch_sub(1, Ordering::Relaxed);
                    self.admission.refused.fetch_add(1, Ordering::Relaxed);
                    replier.reply(&Response {
                        id: r.id,
                        body: super::command::ResponseBody::Overloaded,
                    });
                    return true;
                }
                self.admission
                    .queued_peak
                    .fetch_max(ahead + 1, Ordering::Relaxed);
                let sent = self
                    .events
                    .send(Event::Client(r, replier, super::rt::now()))
                    .is_ok();
                if !sent {
                    self.admission.queued.fetch_sub(1, Ordering::Relaxed);
                }
                sent
            }
        }
    }
}

pub enum Event {
    /// A Raft message and the address its sender listens on for this
    /// shard (empty if it did not say).
    Raft(Message, String),
    /// A client request and when its frame was read off the socket.
    Client(Request, Replier, Instant),
    /// Nothing to do but run a pass (a test failpoint changed).
    Wake,
    Shutdown,
}

/// Fault-injection state shared by the transport threads and the server.
#[derive(Default)]
pub struct Chaos {
    pub enabled: bool,
    /// Peers whose Raft messages are dropped in both directions.
    pub partition: Mutex<HashSet<NodeId>>, // rt-ok: only looked up
    pub disk_stall_ms: AtomicU64,
    /// `RequestKind::HoldReads`: admitted reads wait until this clears.
    pub hold_reads: AtomicBool,
    /// Test failpoint, in-process only (`ServerHandle::hold_apply`): while
    /// set, the replica applies no committed entry. It still appends,
    /// persists, votes, sends and can lead; its applied index stays put.
    pub hold_apply: AtomicBool,
    /// Test failpoint, in-process only (`ServerHandle::hold_raft_in`):
    /// while set, the replica buffers every Raft message it receives
    /// instead of stepping it, and steps them in arrival order once it
    /// clears. It still ticks, admits requests and sends.
    pub hold_raft_in: AtomicBool,
    /// Test failpoint, in-process only (`ServerHandle::hold_ticks`): while
    /// set, the replica's Raft node is not ticked, so it starts no election
    /// or pre-vote, sends no heartbeat and does not step down for lack of a
    /// quorum. Everything else runs: the server's own tick count (request
    /// deadlines), message stepping, proposals and replies.
    pub hold_ticks: AtomicBool,
}

impl Chaos {
    pub fn blocks(&self, peer: NodeId) -> bool {
        self.enabled && self.partition.lock().contains(&peer)
    }
}

/// Outbound side: one queue and thread per peer.
pub struct Peers {
    self_id: NodeId,
    queues: BTreeMap<NodeId, SyncSender<Vec<u8>>>,
    addrs: BTreeMap<NodeId, String>,
    chaos: Arc<Chaos>,
    shard: u64,
    cluster: u64,
    stop: Arc<AtomicBool>,
}

impl Peers {
    pub fn new(
        self_id: NodeId,
        addrs: &BTreeMap<NodeId, String>,
        stop: Arc<AtomicBool>,
        chaos: Arc<Chaos>,
        shard: u64,
        cluster: u64,
    ) -> Peers {
        let mut p = Peers {
            self_id,
            queues: BTreeMap::new(),
            addrs: BTreeMap::new(),
            chaos,
            shard,
            cluster,
            stop,
        };
        for (id, addr) in addrs {
            p.set(*id, addr);
        }
        p
    }

    /// Add `id` at `addr`, or move it there. A sender thread exits when its
    /// queue is dropped.
    pub fn set(&mut self, id: NodeId, addr: &str) {
        if self.addrs.get(&id).map(|a| a.as_str()) == Some(addr) {
            return;
        }
        self.addrs.insert(id, addr.to_string());
        if id == self.self_id || super::rt::simulated() {
            return;
        }
        let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(1024);
        let a = addr.to_string();
        let stop = self.stop.clone();
        let cluster = self.cluster;
        super::rt::spawn(format!("rkv-peer-{id}"), move || {
            sender_loop(&a, rx, stop, cluster)
        })
        .expect("spawn peer sender");
        self.queues.insert(id, tx);
    }

    pub fn remove(&mut self, id: NodeId) {
        self.addrs.remove(&id);
        self.queues.remove(&id);
    }

    pub fn send(&self, m: &Message) {
        if self.chaos.blocks(m.to) {
            return;
        }
        let q = self.queues.get(&m.to);
        // Under a simulation there are no queues: a known peer other than
        // this replica gets the same payload through the simulated network.
        let simulated = q.is_none() && m.to != self.self_id && super::rt::simulated();
        let to = if simulated {
            self.addrs.get(&m.to)
        } else {
            None
        };
        if q.is_some() || to.is_some() {
            // The frame names our address: a replica that joined knowing
            // only some members learns the others' addresses from their
            // conf-change entries, which it cannot receive before it can
            // answer whoever leads (see `Server::learn_peer`).
            let mut payload = Vec::new();
            put_varint(&mut payload, self.shard);
            let me = self.addrs.get(&self.self_id).map_or("", |a| a.as_str());
            put_bytes(&mut payload, me.as_bytes());
            payload.extend_from_slice(&encode_message(m));
            if let Some(q) = q {
                match q.try_send(payload) {
                    Ok(()) | Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {}
                }
            } else if let Some(to) = to {
                super::rt::send_raft(to, payload);
            }
        }
    }

    pub fn addr(&self, id: NodeId) -> Option<&String> {
        self.addrs.get(&id)
    }
}

fn sender_loop(addr: &str, rx: Receiver<Vec<u8>>, stop: Arc<AtomicBool>, cluster: u64) {
    let mut conn: Option<TcpStream> = None;
    while !stop.load(Ordering::Relaxed) {
        // rt-ok: TCP sender thread
        let payload = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(p) => p,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        };
        if conn.is_none() {
            conn = connect(addr, Duration::from_millis(200));
            if cluster != 0 {
                if let Some(c) = conn.as_mut() {
                    match hello(c, cluster) {
                        Ok(theirs) if theirs == cluster => {}
                        Ok(theirs) => {
                            eprintln!(
                                "rkv: peer {addr} belongs to cluster {theirs:x}, not {cluster:x}; not sending to it"
                            );
                            conn = None;
                        }
                        Err(_) => conn = None,
                    }
                }
            }
            if conn.is_none() {
                // Peer down: drop what is queued and back off, so a dead
                // peer does not burn a core on reconnects.
                while rx.try_recv().is_ok() {}
                thread::sleep(Duration::from_millis(50)); // rt-ok: TCP only
                continue;
            }
        }
        if let Some(c) = conn.as_mut() {
            if write_frame(c, TAG_RAFT, &payload).is_err() {
                conn = None;
            }
        }
    }
}

fn connect(addr: &str, timeout: Duration) -> Option<TcpStream> {
    let sa: SocketAddr = addr.to_socket_addrs().ok()?.next()?;
    let s = TcpStream::connect_timeout(&sa, timeout).ok()?;
    s.set_nodelay(true).ok()?;
    // Bounds the hello's wait only; nothing else reads this stream.
    s.set_read_timeout(Some(Duration::from_secs(1))).ok()?;
    Some(s)
}

/// Inbound side: accept loop plus one reader thread per connection.
pub fn spawn_listener(
    listener: TcpListener,
    inbox: Inbox,
    stop: Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    listener
        .set_nonblocking(true)
        .expect("listener nonblocking");
    thread::Builder::new() // rt-ok: TCP only
        .name("rkv-accept".into())
        .spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nodelay(true);
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                        let inbox = inbox.clone();
                        let stop = stop.clone();
                        thread::Builder::new() // rt-ok: TCP only
                            .name("rkv-conn".into())
                            .spawn(move || reader_loop(stream, inbox, stop))
                            .expect("spawn reader");
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5)); // rt-ok: TCP only
                    }
                    Err(_) => thread::sleep(Duration::from_millis(50)), // rt-ok: TCP only
                }
            }
        })
        .expect("spawn acceptor")
}

fn reader_loop(stream: TcpStream, inbox: Inbox, stop: Arc<AtomicBool>) {
    let cluster = inbox.cluster;
    let out = Arc::new(Mutex::new(stream.try_clone().expect("clone stream")));
    let writer = Replier {
        to: ReplyTo::Tcp(out.clone()),
    };
    let mut reader = stream;
    // A peer of a named cluster must say which cluster it is in first.
    let mut peer_ok = cluster == 0;
    while !stop.load(Ordering::Relaxed) {
        match read_frame(&mut reader) {
            Ok((TAG_HELLO, payload)) => {
                let theirs = get_varint(&payload, &mut 0);
                let mut b = Vec::new();
                put_varint(&mut b, cluster);
                let _ = write_frame(&mut *out.lock(), TAG_HELLO, &b);
                if theirs != Some(cluster) {
                    break;
                }
                peer_ok = true;
            }
            Ok((TAG_RAFT, _)) if !peer_ok => break,
            Ok((TAG_RAFT, payload)) => {
                if !inbox.raft(&payload) {
                    break;
                }
            }
            Ok((TAG_REQUEST, payload)) => match Request::decode(&payload) {
                Some(r) => {
                    if !inbox.request(r, writer.clone()) {
                        break;
                    }
                }
                None => break,
            },
            Ok(_) => break,
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(_) => break,
        }
    }
    let _ = reader.shutdown(Shutdown::Both);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::MsgType;

    /// A listener of cluster 7 and the events it delivers.
    fn listener() -> (String, Receiver<Event>, Arc<AtomicBool>) {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let (tx, rx) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        spawn_listener(
            l,
            Inbox {
                events: tx,
                chaos: Arc::new(Chaos::default()),
                shard: 0,
                cluster: 7,
                admission: Arc::default(),
            },
            stop.clone(),
        );
        (addr, rx, stop)
    }

    fn raft_frame() -> Vec<u8> {
        let mut b = Vec::new();
        put_varint(&mut b, 0);
        put_bytes(&mut b, b"127.0.0.1:1");
        b.extend_from_slice(&encode_message(&Message::new(MsgType::Heartbeat, 2, 1, 1)));
        b
    }

    fn open(addr: &str) -> TcpStream {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s
    }

    /// The connection is closed by the other side (EOF, or a reset).
    fn closed(s: &mut TcpStream) -> bool {
        let mut b = [0u8; 1];
        matches!(s.read(&mut b), Ok(0) | Err(_))
    }

    #[test]
    fn a_listener_takes_raft_frames_only_from_its_own_cluster() {
        let (addr, rx, stop) = listener();

        // Same cluster: the hello is answered and the frame delivered.
        let mut s = open(&addr);
        assert_eq!(hello(&mut s, 7).unwrap(), 7);
        write_frame(&mut s, TAG_RAFT, &raft_frame()).unwrap();
        match rx.recv_timeout(Duration::from_secs(2)) {
            Ok(Event::Raft(m, _)) => assert_eq!(m.from, 2),
            _ => panic!("the frame was not delivered"),
        }

        // Another cluster: told which cluster this is, then cut off.
        let mut s = open(&addr);
        assert_eq!(hello(&mut s, 8).unwrap(), 7);
        let _ = write_frame(&mut s, TAG_RAFT, &raft_frame());
        assert!(closed(&mut s));

        // No hello at all: cut off at the first Raft frame.
        let mut s = open(&addr);
        write_frame(&mut s, TAG_RAFT, &raft_frame()).unwrap();
        assert!(closed(&mut s));

        assert!(rx.recv_timeout(Duration::from_millis(300)).is_err());
        stop.store(true, Ordering::Relaxed);
    }

    fn inbox(chaos_on: bool) -> (Inbox, Receiver<Event>) {
        let (tx, rx) = mpsc::channel();
        let chaos = Arc::new(Chaos {
            enabled: chaos_on,
            ..Chaos::default()
        });
        (
            Inbox {
                events: tx,
                chaos,
                shard: 0,
                cluster: 7,
                admission: Arc::default(),
            },
            rx,
        )
    }

    #[test]
    fn an_inbox_drops_foreign_and_partitioned_frames_but_keeps_the_connection() {
        let (ib, rx) = inbox(true);
        // A frame for another shard: dropped, the connection stays.
        let mut other = Vec::new();
        put_varint(&mut other, 3);
        put_bytes(&mut other, b"127.0.0.1:1");
        other.extend_from_slice(&encode_message(&Message::new(MsgType::Heartbeat, 2, 1, 1)));
        assert!(ib.raft(&other));
        assert!(rx.try_recv().is_err());
        // From a partitioned peer: dropped, the connection stays.
        ib.chaos.partition.lock().insert(2);
        assert!(ib.raft(&raft_frame()));
        assert!(rx.try_recv().is_err());
        // Healed: delivered.
        ib.chaos.partition.lock().clear();
        assert!(ib.raft(&raft_frame()));
        assert!(matches!(rx.try_recv(), Ok(Event::Raft(m, _)) if m.from == 2));
        // The server is gone: the connection should close.
        drop(rx);
        assert!(!ib.raft(&raft_frame()));
    }

    #[test]
    fn a_chaos_request_is_answered_here_and_keeps_the_connection() {
        use super::super::command::{RequestKind, ResponseBody};
        for chaos_on in [true, false] {
            let (ib, rx) = inbox(chaos_on);
            let got = Arc::new(Mutex::new(Vec::new()));
            let g = got.clone();
            let replier = Replier::from_fn(move |r: &Response| g.lock().push(r.clone()));
            let req = Request {
                id: 9,
                session: None,
                kind: RequestKind::Chaos {
                    partition_from: vec![2],
                    disk_stall_ms: 5,
                },
            };
            assert!(ib.request(req, replier), "chaos_on={chaos_on}");
            let body = if chaos_on {
                ResponseBody::Ok
            } else {
                ResponseBody::Error("chaos disabled".into())
            };
            assert_eq!(*got.lock(), vec![Response { id: 9, body }]);
            assert_eq!(ib.chaos.blocks(2), chaos_on);
            assert_eq!(
                ib.chaos.disk_stall_ms.load(Ordering::Relaxed),
                if chaos_on { 5 } else { 0 }
            );
            // Answered off the server loop: nothing reaches it.
            assert!(rx.try_recv().is_err());
        }
    }

    /// Past the queue bound a request is answered `Overloaded` by the
    /// inbox and never reaches the server loop, except a status request,
    /// which is always queued. Taking a request off the queue makes room
    /// for exactly one more.
    #[test]
    fn past_the_queue_bound_a_request_is_refused_here_but_status_is_queued() {
        use super::super::command::{RequestKind, ResponseBody};
        let (ib, rx) = inbox(false);
        let got = Arc::new(Mutex::new(Vec::new()));
        let g = got.clone();
        let replier = Replier::from_fn(move |r: &Response| g.lock().push(r.clone()));
        let get = |id| Request {
            id,
            session: None,
            kind: RequestKind::Get { key: b"k".to_vec() },
        };
        let n = MAX_QUEUED_REQUESTS + 10;
        for id in 1..=n {
            assert!(ib.request(get(id), replier.clone()));
        }
        let refused: Vec<Response> = (MAX_QUEUED_REQUESTS + 1..=n)
            .map(|id| Response {
                id,
                body: ResponseBody::Overloaded,
            })
            .collect();
        assert_eq!(*got.lock(), refused);
        assert_eq!(ib.admission.refused.load(Ordering::Relaxed), 10);
        assert_eq!(
            ib.admission.queued.load(Ordering::Relaxed),
            MAX_QUEUED_REQUESTS
        );
        // Status past the bound: queued, not answered.
        let status = Request {
            id: n + 1,
            session: None,
            kind: RequestKind::Status,
        };
        assert!(ib.request(status, replier.clone()));
        assert_eq!(got.lock().len(), 10);
        assert_eq!(
            ib.admission.queued_peak.load(Ordering::Relaxed),
            MAX_QUEUED_REQUESTS + 1
        );
        let queued: Vec<u64> = rx
            .try_iter()
            .map(|ev| match ev {
                Event::Client(r, _, _) => r.id,
                _ => panic!("only client requests were sent"),
            })
            .collect();
        let mut want: Vec<u64> = (1..=MAX_QUEUED_REQUESTS).collect();
        want.push(n + 1);
        assert_eq!(queued, want);
        // The status request counts in the depth too: the server loop takes
        // two, which leaves room for one more get; the next two are refused.
        ib.admission.taken();
        ib.admission.taken();
        for id in n + 2..=n + 4 {
            assert!(ib.request(get(id), replier.clone()));
        }
        assert_eq!(rx.try_iter().map(|_| ()).count(), 1);
        let ids: Vec<u64> = got.lock()[10..].iter().map(|r| r.id).collect();
        assert_eq!(ids, vec![n + 3, n + 4]);
        assert_eq!(ib.admission.refused.load(Ordering::Relaxed), 12);
    }

    /// While the loop reports its pending writes at the leader's bound, a
    /// client write is refused here; reads and admin writes are queued.
    #[test]
    fn at_the_pending_bound_a_client_write_is_refused_here() {
        use super::super::command::{RequestKind, ResponseBody};
        use super::super::server::MAX_PENDING_WRITES;
        let (ib, rx) = inbox(false);
        let got = Arc::new(Mutex::new(Vec::new()));
        let g = got.clone();
        let replier = Replier::from_fn(move |r: &Response| g.lock().push(r.clone()));
        let req = |id, kind| Request {
            id,
            session: None,
            kind,
        };
        let put = || RequestKind::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        };
        let split = || RequestKind::Split {
            at: b"m".to_vec(),
            new_shard: 2,
        };
        let get = || RequestKind::Get { key: b"k".to_vec() };
        let pending = MAX_PENDING_WRITES as u64;
        ib.admission
            .pending_writes
            .store(pending - 1, Ordering::Relaxed);
        assert!(ib.request(req(1, put()), replier.clone()));
        ib.admission
            .pending_writes
            .store(pending, Ordering::Relaxed);
        for (id, kind) in [
            (2, put()),
            (3, get()),
            (4, split()),
            (5, RequestKind::Status),
        ] {
            assert!(ib.request(req(id, kind), replier.clone()));
        }
        assert_eq!(
            *got.lock(),
            vec![Response {
                id: 2,
                body: ResponseBody::Overloaded
            }]
        );
        let queued: Vec<u64> = rx
            .try_iter()
            .map(|ev| match ev {
                Event::Client(r, _, _) => r.id,
                _ => panic!("only client requests were sent"),
            })
            .collect();
        assert_eq!(queued, vec![1, 3, 4, 5]);
        assert_eq!(ib.admission.refused.load(Ordering::Relaxed), 1);
    }

    /// A clock step is answered by the inbox like the other faults, and
    /// refused without chaos. (Only a zero step is applied here: the
    /// offset is per process, and other tests in this binary read the
    /// wall clock; tests/clock_skew.rs moves it in a process of its own.)
    #[test]
    fn a_clock_step_is_honoured_only_with_chaos() {
        use super::super::command::{RequestKind, ResponseBody};
        for (chaos_on, ns) in [(false, 5_000_000_000), (true, 0)] {
            let (ib, rx) = inbox(chaos_on);
            let got = Arc::new(Mutex::new(Vec::new()));
            let g = got.clone();
            let replier = Replier::from_fn(move |r: &Response| g.lock().push(r.clone()));
            let req = Request {
                id: 4,
                session: None,
                kind: RequestKind::ClockSkew { ns },
            };
            assert!(ib.request(req, replier));
            let body = if chaos_on {
                ResponseBody::Ok
            } else {
                ResponseBody::Error("chaos disabled".into())
            };
            assert_eq!(*got.lock(), vec![Response { id: 4, body }]);
            assert_eq!(super::super::rt::wall_skew(), 0);
            assert!(rx.try_recv().is_err());
        }
    }
}
