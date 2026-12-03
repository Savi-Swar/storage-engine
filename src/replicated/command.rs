//! Wire formats: replicated commands (log entry payloads), client requests
//! and responses, and the snapshot payload.

use super::KvPair;
use crate::coding::{get_varint, put_varint};
use crate::raft::codec::{get_bytes, put_bytes};
use crate::raft::NodeId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
    /// Split this shard at `at`; the upper half becomes shard `new_shard`
    /// on the same replicas. Applied identically on every replica.
    Split {
        at: Vec<u8>,
        new_shard: u64,
    },
}

/// One log entry: a batch of operations from one client request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Command {
    /// Node that proposed it; it alone has a waiter for `req_id`.
    pub proposer: NodeId,
    pub req_id: u64,
    pub ops: Vec<Op>,
}

impl Command {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        put_varint(&mut b, self.proposer);
        put_varint(&mut b, self.req_id);
        put_varint(&mut b, self.ops.len() as u64);
        for op in &self.ops {
            match op {
                Op::Put { key, value } => {
                    b.push(1);
                    put_bytes(&mut b, key);
                    put_bytes(&mut b, value);
                }
                Op::Delete { key } => {
                    b.push(0);
                    put_bytes(&mut b, key);
                }
                Op::Split { at, new_shard } => {
                    b.push(2);
                    put_bytes(&mut b, at);
                    put_varint(&mut b, *new_shard);
                }
            }
        }
        b
    }

    pub fn decode(b: &[u8]) -> Option<Command> {
        let mut p = 0;
        let proposer = get_varint(b, &mut p)?;
        let req_id = get_varint(b, &mut p)?;
        let n = get_varint(b, &mut p)?;
        let mut ops = Vec::with_capacity(n as usize);
        for _ in 0..n {
            let tag = *b.get(p)?;
            p += 1;
            match tag {
                1 => {
                    let key = get_bytes(b, &mut p)?.to_vec();
                    let value = get_bytes(b, &mut p)?.to_vec();
                    ops.push(Op::Put { key, value });
                }
                0 => {
                    let key = get_bytes(b, &mut p)?.to_vec();
                    ops.push(Op::Delete { key });
                }
                2 => {
                    let at = get_bytes(b, &mut p)?.to_vec();
                    let new_shard = get_varint(b, &mut p)?;
                    ops.push(Op::Split { at, new_shard });
                }
                _ => return None,
            }
        }
        if p != b.len() {
            return None;
        }
        Some(Command {
            proposer,
            req_id,
            ops,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestKind {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
    Get {
        key: Vec<u8>,
    },
    /// Keys in `[start, end)`; empty `end` means unbounded. At most `limit`.
    Scan {
        start: Vec<u8>,
        end: Vec<u8>,
        limit: u64,
    },
    /// Fault injection (only honoured when the server was started with
    /// chaos enabled): drop every Raft message to and from `partition_from`,
    /// and sleep `disk_stall_ms` in every log sync.
    Chaos {
        partition_from: Vec<u64>,
        disk_stall_ms: u64,
    },
    /// Admin: split the shard that owns `at` there; the upper half becomes
    /// `new_shard`. Goes through the shard's log.
    Split {
        at: Vec<u8>,
        new_shard: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub id: u64,
    pub kind: RequestKind,
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        put_varint(&mut b, self.id);
        match &self.kind {
            RequestKind::Put { key, value } => {
                b.push(1);
                put_bytes(&mut b, key);
                put_bytes(&mut b, value);
            }
            RequestKind::Delete { key } => {
                b.push(2);
                put_bytes(&mut b, key);
            }
            RequestKind::Get { key } => {
                b.push(3);
                put_bytes(&mut b, key);
            }
            RequestKind::Scan { start, end, limit } => {
                b.push(4);
                put_bytes(&mut b, start);
                put_bytes(&mut b, end);
                put_varint(&mut b, *limit);
            }
            RequestKind::Chaos {
                partition_from,
                disk_stall_ms,
            } => {
                b.push(5);
                put_varint(&mut b, partition_from.len() as u64);
                for p in partition_from {
                    put_varint(&mut b, *p);
                }
                put_varint(&mut b, *disk_stall_ms);
            }
            RequestKind::Split { at, new_shard } => {
                b.push(6);
                put_bytes(&mut b, at);
                put_varint(&mut b, *new_shard);
            }
        }
        b
    }

    pub fn decode(b: &[u8]) -> Option<Request> {
        let mut p = 0;
        let id = get_varint(b, &mut p)?;
        let tag = *b.get(p)?;
        p += 1;
        let kind = match tag {
            1 => RequestKind::Put {
                key: get_bytes(b, &mut p)?.to_vec(),
                value: get_bytes(b, &mut p)?.to_vec(),
            },
            2 => RequestKind::Delete {
                key: get_bytes(b, &mut p)?.to_vec(),
            },
            3 => RequestKind::Get {
                key: get_bytes(b, &mut p)?.to_vec(),
            },
            4 => RequestKind::Scan {
                start: get_bytes(b, &mut p)?.to_vec(),
                end: get_bytes(b, &mut p)?.to_vec(),
                limit: get_varint(b, &mut p)?,
            },
            5 => {
                let n = get_varint(b, &mut p)?;
                let mut partition_from = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    partition_from.push(get_varint(b, &mut p)?);
                }
                RequestKind::Chaos {
                    partition_from,
                    disk_stall_ms: get_varint(b, &mut p)?,
                }
            }
            6 => RequestKind::Split {
                at: get_bytes(b, &mut p)?.to_vec(),
                new_shard: get_varint(b, &mut p)?,
            },
            _ => return None,
        };
        if p != b.len() {
            return None;
        }
        Some(Request { id, kind })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResponseBody {
    Ok,
    Value(Option<Vec<u8>>),
    Kvs(Vec<KvPair>),
    /// Not the leader; the hint is the leader's client address if known.
    NotLeader(Option<String>),
    /// The request was accepted but did not commit or become readable in
    /// time (leadership changed or the group lost quorum). Safe to retry
    /// because every operation is idempotent.
    Timeout,
    Error(String),
    /// The key is outside this shard. The descriptor says which shard
    /// `[start, end)` now owns it and where its replicas listen.
    WrongShard {
        shard: u64,
        start: Vec<u8>,
        end: Vec<u8>,
        addrs: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Response {
    pub id: u64,
    pub body: ResponseBody,
}

impl Response {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        put_varint(&mut b, self.id);
        match &self.body {
            ResponseBody::Ok => b.push(0),
            ResponseBody::Value(None) => b.push(1),
            ResponseBody::Value(Some(v)) => {
                b.push(2);
                put_bytes(&mut b, v);
            }
            ResponseBody::Kvs(kvs) => {
                b.push(3);
                put_varint(&mut b, kvs.len() as u64);
                for (k, v) in kvs {
                    put_bytes(&mut b, k);
                    put_bytes(&mut b, v);
                }
            }
            ResponseBody::NotLeader(hint) => {
                b.push(4);
                put_bytes(&mut b, hint.as_deref().unwrap_or("").as_bytes());
            }
            ResponseBody::Timeout => b.push(5),
            ResponseBody::Error(s) => {
                b.push(6);
                put_bytes(&mut b, s.as_bytes());
            }
            ResponseBody::WrongShard {
                shard,
                start,
                end,
                addrs,
            } => {
                b.push(7);
                put_varint(&mut b, *shard);
                put_bytes(&mut b, start);
                put_bytes(&mut b, end);
                put_varint(&mut b, addrs.len() as u64);
                for a in addrs {
                    put_bytes(&mut b, a.as_bytes());
                }
            }
        }
        b
    }

    pub fn decode(b: &[u8]) -> Option<Response> {
        let mut p = 0;
        let id = get_varint(b, &mut p)?;
        let tag = *b.get(p)?;
        p += 1;
        let body = match tag {
            0 => ResponseBody::Ok,
            1 => ResponseBody::Value(None),
            2 => ResponseBody::Value(Some(get_bytes(b, &mut p)?.to_vec())),
            3 => {
                let n = get_varint(b, &mut p)?;
                let mut kvs = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    let k = get_bytes(b, &mut p)?.to_vec();
                    let v = get_bytes(b, &mut p)?.to_vec();
                    kvs.push((k, v));
                }
                ResponseBody::Kvs(kvs)
            }
            4 => {
                let s = String::from_utf8(get_bytes(b, &mut p)?.to_vec()).ok()?;
                ResponseBody::NotLeader(if s.is_empty() { None } else { Some(s) })
            }
            5 => ResponseBody::Timeout,
            6 => ResponseBody::Error(String::from_utf8(get_bytes(b, &mut p)?.to_vec()).ok()?),
            7 => {
                let shard = get_varint(b, &mut p)?;
                let start = get_bytes(b, &mut p)?.to_vec();
                let end = get_bytes(b, &mut p)?.to_vec();
                let n = get_varint(b, &mut p)?;
                let mut addrs = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    addrs.push(String::from_utf8(get_bytes(b, &mut p)?.to_vec()).ok()?);
                }
                ResponseBody::WrongShard {
                    shard,
                    start,
                    end,
                    addrs,
                }
            }
            _ => return None,
        };
        if p != b.len() {
            return None;
        }
        Some(Response { id, body })
    }
}

/// Snapshot payload: `count | (key, value)*`.
pub fn encode_kvs(kvs: &[KvPair]) -> Vec<u8> {
    let mut b = Vec::new();
    put_varint(&mut b, kvs.len() as u64);
    for (k, v) in kvs {
        put_bytes(&mut b, k);
        put_bytes(&mut b, v);
    }
    b
}

pub fn decode_kvs(b: &[u8]) -> Option<Vec<KvPair>> {
    let mut p = 0;
    let n = get_varint(b, &mut p)?;
    let mut out = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let k = get_bytes(b, &mut p)?.to_vec();
        let v = get_bytes(b, &mut p)?.to_vec();
        out.push((k, v));
    }
    if p != b.len() {
        return None;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_round_trip() {
        let c = Command {
            proposer: 3,
            req_id: 77,
            ops: vec![
                Op::Put {
                    key: b"a".to_vec(),
                    value: b"1".to_vec(),
                },
                Op::Delete { key: b"b".to_vec() },
                Op::Split {
                    at: b"m".to_vec(),
                    new_shard: 9,
                },
            ],
        };
        assert_eq!(Command::decode(&c.encode()), Some(c));
    }

    #[test]
    fn request_response_round_trip() {
        let reqs = [
            RequestKind::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
            RequestKind::Delete { key: b"k".to_vec() },
            RequestKind::Get { key: b"k".to_vec() },
            RequestKind::Scan {
                start: b"a".to_vec(),
                end: vec![],
                limit: 10,
            },
        ];
        for (i, kind) in reqs.into_iter().enumerate() {
            let r = Request { id: i as u64, kind };
            assert_eq!(Request::decode(&r.encode()), Some(r));
        }
        let bodies = [
            ResponseBody::Ok,
            ResponseBody::Value(None),
            ResponseBody::Value(Some(b"v".to_vec())),
            ResponseBody::Kvs(vec![(b"a".to_vec(), b"1".to_vec())]),
            ResponseBody::NotLeader(None),
            ResponseBody::NotLeader(Some("127.0.0.1:1".into())),
            ResponseBody::Timeout,
            ResponseBody::Error("boom".into()),
            ResponseBody::WrongShard {
                shard: 3,
                start: b"m".to_vec(),
                end: vec![],
                addrs: vec!["127.0.0.1:7003".into()],
            },
        ];
        for (i, body) in bodies.into_iter().enumerate() {
            let r = Response { id: i as u64, body };
            assert_eq!(Response::decode(&r.encode()), Some(r));
        }
    }
}
