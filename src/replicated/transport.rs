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
use std::collections::HashSet;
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

/// Writes responses back on the connection a request came in on.
#[derive(Clone)]
pub struct Replier {
    stream: Arc<Mutex<TcpStream>>,
}

impl Replier {
    pub fn reply(&self, resp: &Response) {
        let mut s = self.stream.lock();
        let _ = write_frame(&mut *s, TAG_RESPONSE, &resp.encode());
    }
}

pub enum Event {
    /// A Raft message and the address its sender listens on for this
    /// shard (empty if it did not say).
    Raft(Message, String),
    /// A client request and when its frame was read off the socket.
    Client(Request, Replier, Instant),
    Shutdown,
}

/// Fault-injection state shared by the transport threads and the server.
#[derive(Default)]
pub struct Chaos {
    pub enabled: bool,
    /// Peers whose Raft messages are dropped in both directions.
    pub partition: Mutex<HashSet<NodeId>>,
    pub disk_stall_ms: AtomicU64,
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
        if id == self.self_id {
            return;
        }
        let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(1024);
        let a = addr.to_string();
        let stop = self.stop.clone();
        let cluster = self.cluster;
        thread::Builder::new()
            .name(format!("rkv-peer-{id}"))
            .spawn(move || sender_loop(&a, rx, stop, cluster))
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
        if let Some(q) = self.queues.get(&m.to) {
            // The frame names our address: a replica that joined knowing
            // only some members learns the others' addresses from their
            // conf-change entries, which it cannot receive before it can
            // answer whoever leads (see `Server::learn_peer`).
            let mut payload = Vec::new();
            put_varint(&mut payload, self.shard);
            let me = self.addrs.get(&self.self_id).map_or("", |a| a.as_str());
            put_bytes(&mut payload, me.as_bytes());
            payload.extend_from_slice(&encode_message(m));
            match q.try_send(payload) {
                Ok(()) | Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {}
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
                thread::sleep(Duration::from_millis(50));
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
    events: Sender<Event>,
    stop: Arc<AtomicBool>,
    chaos: Arc<Chaos>,
    shard: u64,
    cluster: u64,
) -> thread::JoinHandle<()> {
    listener
        .set_nonblocking(true)
        .expect("listener nonblocking");
    thread::Builder::new()
        .name("rkv-accept".into())
        .spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nodelay(true);
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                        let events = events.clone();
                        let stop = stop.clone();
                        let chaos = chaos.clone();
                        thread::Builder::new()
                            .name("rkv-conn".into())
                            .spawn(move || reader_loop(stream, events, stop, chaos, shard, cluster))
                            .expect("spawn reader");
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => thread::sleep(Duration::from_millis(50)),
                }
            }
        })
        .expect("spawn acceptor")
}

fn reader_loop(
    stream: TcpStream,
    events: Sender<Event>,
    stop: Arc<AtomicBool>,
    chaos: Arc<Chaos>,
    shard: u64,
    cluster: u64,
) {
    let writer = Replier {
        stream: Arc::new(Mutex::new(stream.try_clone().expect("clone stream"))),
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
                let _ = write_frame(&mut *writer.stream.lock(), TAG_HELLO, &b);
                if theirs != Some(cluster) {
                    break;
                }
                peer_ok = true;
            }
            Ok((TAG_RAFT, _)) if !peer_ok => break,
            Ok((TAG_RAFT, payload)) => {
                let mut p = 0;
                if get_varint(&payload, &mut p) != Some(shard) {
                    continue;
                }
                let Some(from_addr) = get_bytes(&payload, &mut p) else {
                    continue;
                };
                let from_addr = String::from_utf8_lossy(from_addr).into_owned();
                if let Some(m) = decode_message(&payload[p..]) {
                    if chaos.blocks(m.from) {
                        continue;
                    }
                    if events.send(Event::Raft(m, from_addr)).is_err() {
                        break;
                    }
                }
            }
            Ok((TAG_REQUEST, payload)) => match Request::decode(&payload) {
                // Fault injection is applied here, off the server loop, so a
                // heal gets through even when that loop is buried under the
                // backlog the fault itself created (a stalled disk at 10 ms
                // heartbeats queues thousands of messages).
                Some(Request {
                    id,
                    session: _,
                    kind:
                        super::command::RequestKind::Chaos {
                            partition_from,
                            disk_stall_ms,
                        },
                }) => {
                    let body = if chaos.enabled {
                        *chaos.partition.lock() = partition_from.into_iter().collect();
                        chaos.disk_stall_ms.store(disk_stall_ms, Ordering::Relaxed);
                        super::command::ResponseBody::Ok
                    } else {
                        super::command::ResponseBody::Error("chaos disabled".into())
                    };
                    writer.reply(&Response { id, body });
                }
                Some(r) => {
                    if events
                        .send(Event::Client(r, writer.clone(), Instant::now()))
                        .is_err()
                    {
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
        spawn_listener(l, tx, stop.clone(), Arc::new(Chaos::default()), 0, 7);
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
}
