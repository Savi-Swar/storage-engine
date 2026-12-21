//! Wire formats: replicated commands (log entry payloads), client requests
//! and responses, and the snapshot payload.

use super::txn::{TxnOp, TxnReply};
use super::KvPair;
use crate::coding::{claimed, get_varint, put_varint};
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
    /// Merge step 1, on the right shard: stop accepting writes; the shard
    /// is being merged into `into`.
    Freeze {
        into: u64,
    },
    /// Merge step 2, on the left shard: extend bounds to `end`; requests for
    /// the new range are redirected to `right` until `MergeEnd`.
    MergeBegin {
        right: u64,
        end: Vec<u8>,
    },
    /// Merge step 4, on the left shard: the right shard's data is in.
    MergeEnd {
        right: u64,
    },
    /// Merge: raise client session `id`'s last applied sequence number to
    /// at least `seq` (the right shard's session table, copied left so a
    /// retry of a write the right shard applied is still recognised).
    SessionMax {
        id: u64,
        seq: u64,
    },
    /// A cross-shard transaction step (prewrite, commit, rollback, TSO).
    Txn(TxnOp),
    /// Meta group: replace the stored shard map with `map` (its encoding,
    /// whose epoch is `epoch`) if the stored map's epoch is `expect_epoch`
    /// (no stored map counts as epoch 0) and `epoch` is above it. Otherwise
    /// nothing is applied and the proposer is told the stored epoch. The
    /// epoch travels beside the map so the decision reads two integers and
    /// never parses the map.
    MapCas {
        expect_epoch: u64,
        epoch: u64,
        map: Vec<u8>,
    },
}

/// A client session for exactly-once writes (Raft dissertation, 6.3). The
/// client picks a random `id` and numbers its writes; a retry reuses the
/// number, and replicas skip a write whose `seq` is not above the last one
/// they applied for `id`. A client has at most one write in flight.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Session {
    pub id: u64,
    pub seq: u64,
}

fn put_session(b: &mut Vec<u8>, s: &Option<Session>) {
    if let Some(s) = s {
        put_varint(b, s.id);
        put_varint(b, s.seq);
    }
}

/// An optional trailer: entries and requests written before sessions
/// existed simply end here.
fn get_session(b: &[u8], p: &mut usize) -> Option<Option<Session>> {
    if *p == b.len() {
        return Some(None);
    }
    let id = get_varint(b, p)?;
    let seq = get_varint(b, p)?;
    Some(Some(Session { id, seq }))
}

/// One log entry: a batch of operations from one client request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Command {
    /// Node that proposed it; it alone has a waiter for `req_id`.
    pub proposer: NodeId,
    pub req_id: u64,
    pub ops: Vec<Op>,
    /// Set for client writes; see [`Session`].
    pub session: Option<Session>,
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
                Op::Freeze { into } => {
                    b.push(3);
                    put_varint(&mut b, *into);
                }
                Op::MergeBegin { right, end } => {
                    b.push(4);
                    put_varint(&mut b, *right);
                    put_bytes(&mut b, end);
                }
                Op::MergeEnd { right } => {
                    b.push(5);
                    put_varint(&mut b, *right);
                }
                Op::SessionMax { id, seq } => {
                    b.push(6);
                    put_varint(&mut b, *id);
                    put_varint(&mut b, *seq);
                }
                Op::Txn(op) => {
                    b.push(7);
                    put_bytes(&mut b, &op.encode());
                }
                Op::MapCas {
                    expect_epoch,
                    epoch,
                    map,
                } => {
                    b.push(8);
                    put_varint(&mut b, *expect_epoch);
                    put_varint(&mut b, *epoch);
                    put_bytes(&mut b, map);
                }
            }
        }
        put_session(&mut b, &self.session);
        b
    }

    pub fn decode(b: &[u8]) -> Option<Command> {
        let mut p = 0;
        let proposer = get_varint(b, &mut p)?;
        let req_id = get_varint(b, &mut p)?;
        let n = get_varint(b, &mut p)?;
        let mut ops = Vec::with_capacity(claimed(n, b.len() - p));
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
                3 => ops.push(Op::Freeze {
                    into: get_varint(b, &mut p)?,
                }),
                4 => {
                    let right = get_varint(b, &mut p)?;
                    let end = get_bytes(b, &mut p)?.to_vec();
                    ops.push(Op::MergeBegin { right, end });
                }
                5 => ops.push(Op::MergeEnd {
                    right: get_varint(b, &mut p)?,
                }),
                6 => {
                    let id = get_varint(b, &mut p)?;
                    let seq = get_varint(b, &mut p)?;
                    ops.push(Op::SessionMax { id, seq });
                }
                7 => ops.push(Op::Txn(TxnOp::decode(get_bytes(b, &mut p)?)?)),
                8 => {
                    let expect_epoch = get_varint(b, &mut p)?;
                    let epoch = get_varint(b, &mut p)?;
                    let map = get_bytes(b, &mut p)?.to_vec();
                    ops.push(Op::MapCas {
                        expect_epoch,
                        epoch,
                        map,
                    });
                }
                _ => return None,
            }
        }
        let session = get_session(b, &mut p)?;
        if p != b.len() {
            return None;
        }
        Some(Command {
            proposer,
            req_id,
            ops,
            session,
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
    /// Fault injection (only honoured with chaos enabled): this node's
    /// wall clock reads `ns` nanoseconds from the host's, replacing any
    /// earlier offset; `rt::set_wall_skew`. Separate from `Chaos` so a
    /// skew outlives the partitions and stalls set and healed around it.
    ClockSkew {
        ns: i64,
    },
    /// Test failpoint (only honoured with chaos enabled): while `on`, the
    /// server admits reads but does not serve them, so a test can apply a
    /// log entry (a split, say) between a read's admission and its serving.
    /// Held reads do not time out; turning it off serves them.
    HoldReads {
        on: bool,
    },
    /// Admin: split the shard that owns `at` there; the upper half becomes
    /// `new_shard`. Goes through the shard's log.
    Split {
        at: Vec<u8>,
        new_shard: u64,
    },
    /// Admin: membership change through the log. `kind` is 0 add voter,
    /// 1 add learner, 2 remove; `addr` is the node's base address.
    ConfChange {
        kind: u8,
        node: u64,
        addr: String,
    },
    /// Admin: this replica's view (answered locally, never redirected).
    Status,
    /// Admin: hand leadership to `to` (leader only).
    TransferLeader {
        to: u64,
    },
    /// Admin: ask this replica's node to start an empty, non-member server
    /// for `shard` so it can be added as a learner.
    HostShard {
        shard: u64,
    },
    /// Admin: this replica was removed from its group; stop and delete it.
    Retire,
    /// Admin, merge step 1, to the right shard.
    Freeze {
        into: u64,
    },
    /// Admin, merge step 2, to the left shard.
    MergeBegin {
        right: u64,
        end: Vec<u8>,
    },
    /// Admin, merge step 3, to the left shard: copy of the frozen right
    /// shard's rows (keys inside the range being merged).
    Ingest {
        kvs: Vec<KvPair>,
    },
    /// Admin, merge step 4, to the left shard.
    MergeEnd {
        right: u64,
    },
    /// This shard's own descriptor, as a `WrongShard` body.
    Describe,
    /// Admin, merge step 3, to the frozen right shard: a linearizable scan
    /// that only a frozen shard answers (ordinary reads get `Frozen`).
    Export {
        start: Vec<u8>,
        end: Vec<u8>,
        limit: u64,
    },
    /// A cross-shard transaction step or transactional read.
    Txn(TxnOp),
    /// Meta group: compare-and-set the shard map (see [`Op::MapCas`]).
    /// `map` is the `ShardMap` as JSON and `epoch` its epoch. Answered
    /// `Ok` or `MapConflict`. Carries the client's session, like a put.
    MapCas {
        expect_epoch: u64,
        epoch: u64,
        map: Vec<u8>,
    },
    /// Meta group: the stored shard map, read linearizably. Answered
    /// `Value` with the map's JSON, or `Value(None)` before the first CAS.
    MapGet,
    /// To a node's admin port (its shard-0 address), from the leader of
    /// `shard` at `term`: this node is a voter of `shard` and has
    /// acknowledged nothing. The node founds an empty replica only if a
    /// current leader confirms it (`docs/sharding.md`, "A replica that
    /// missed a split is founded on request"). Answered `Ok` once the
    /// node hosts one, or `Error` with the reason it will not.
    FoundReplica {
        shard: u64,
        term: u64,
    },
}

impl RequestKind {
    /// A write a client makes: a put, a delete or a transactional write.
    /// These are what a leader's pending-write bound counts and refuses
    /// (`server::MAX_PENDING_WRITES`); admin writes are not.
    pub fn is_client_write(&self) -> bool {
        matches!(self, RequestKind::Put { .. } | RequestKind::Delete { .. })
            || matches!(self, RequestKind::Txn(op) if op.is_write())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub id: u64,
    pub kind: RequestKind,
    /// Set on writes by clients that want exactly-once semantics.
    pub session: Option<Session>,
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
            RequestKind::ConfChange { kind, node, addr } => {
                b.push(7);
                b.push(*kind);
                put_varint(&mut b, *node);
                put_bytes(&mut b, addr.as_bytes());
            }
            RequestKind::ClockSkew { ns } => {
                b.push(19);
                // Zigzag, so a step back is as short as a step forward.
                put_varint(&mut b, ((ns << 1) ^ (ns >> 63)) as u64);
            }
            RequestKind::HoldReads { on } => {
                b.push(20);
                b.push(u8::from(*on));
            }
            RequestKind::Status => b.push(8),
            RequestKind::TransferLeader { to } => {
                b.push(9);
                put_varint(&mut b, *to);
            }
            RequestKind::HostShard { shard } => {
                b.push(10);
                put_varint(&mut b, *shard);
            }
            RequestKind::Retire => b.push(11),
            RequestKind::Freeze { into } => {
                b.push(12);
                put_varint(&mut b, *into);
            }
            RequestKind::MergeBegin { right, end } => {
                b.push(13);
                put_varint(&mut b, *right);
                put_bytes(&mut b, end);
            }
            RequestKind::Ingest { kvs } => {
                b.push(14);
                // Length-prefixed so the session trailer stays readable.
                put_bytes(&mut b, &encode_kvs(kvs));
            }
            RequestKind::MergeEnd { right } => {
                b.push(15);
                put_varint(&mut b, *right);
            }
            RequestKind::Describe => b.push(16),
            RequestKind::Export { start, end, limit } => {
                b.push(17);
                put_bytes(&mut b, start);
                put_bytes(&mut b, end);
                put_varint(&mut b, *limit);
            }
            RequestKind::Txn(op) => {
                b.push(18);
                put_bytes(&mut b, &op.encode());
            }
            RequestKind::MapCas {
                expect_epoch,
                epoch,
                map,
            } => {
                b.push(21);
                put_varint(&mut b, *expect_epoch);
                put_varint(&mut b, *epoch);
                put_bytes(&mut b, map);
            }
            RequestKind::MapGet => b.push(22),
            RequestKind::FoundReplica { shard, term } => {
                b.push(23);
                put_varint(&mut b, *shard);
                put_varint(&mut b, *term);
            }
        }
        put_session(&mut b, &self.session);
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
                let mut partition_from = Vec::with_capacity(claimed(n, b.len() - p));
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
            7 => {
                let kind = *b.get(p)?;
                p += 1;
                RequestKind::ConfChange {
                    kind,
                    node: get_varint(b, &mut p)?,
                    addr: String::from_utf8(get_bytes(b, &mut p)?.to_vec()).ok()?,
                }
            }
            8 => RequestKind::Status,
            9 => RequestKind::TransferLeader {
                to: get_varint(b, &mut p)?,
            },
            10 => RequestKind::HostShard {
                shard: get_varint(b, &mut p)?,
            },
            11 => RequestKind::Retire,
            12 => RequestKind::Freeze {
                into: get_varint(b, &mut p)?,
            },
            13 => RequestKind::MergeBegin {
                right: get_varint(b, &mut p)?,
                end: get_bytes(b, &mut p)?.to_vec(),
            },
            14 => {
                let kvs = decode_kvs(get_bytes(b, &mut p)?)?;
                RequestKind::Ingest { kvs }
            }
            15 => RequestKind::MergeEnd {
                right: get_varint(b, &mut p)?,
            },
            16 => RequestKind::Describe,
            17 => RequestKind::Export {
                start: get_bytes(b, &mut p)?.to_vec(),
                end: get_bytes(b, &mut p)?.to_vec(),
                limit: get_varint(b, &mut p)?,
            },
            18 => RequestKind::Txn(TxnOp::decode(get_bytes(b, &mut p)?)?),
            19 => {
                let z = get_varint(b, &mut p)?;
                RequestKind::ClockSkew {
                    ns: ((z >> 1) as i64) ^ -((z & 1) as i64),
                }
            }
            20 => {
                let on = *b.get(p)?;
                p += 1;
                RequestKind::HoldReads { on: on != 0 }
            }
            21 => RequestKind::MapCas {
                expect_epoch: get_varint(b, &mut p)?,
                epoch: get_varint(b, &mut p)?,
                map: get_bytes(b, &mut p)?.to_vec(),
            },
            22 => RequestKind::MapGet,
            23 => RequestKind::FoundReplica {
                shard: get_varint(b, &mut p)?,
                term: get_varint(b, &mut p)?,
            },
            _ => return None,
        };
        let session = get_session(b, &mut p)?;
        if p != b.len() {
            return None;
        }
        Some(Request { id, kind, session })
    }
}

/// Where this replica's served reads spent their time, cumulative since it
/// started (sums in microseconds; divide by `reads`). A read is timed from
/// when its frame was read off the socket: `queue` until the server loop
/// took it up and asked Raft for a read index, `index` until Raft confirmed
/// the index (a leader's quorum round, or a follower's round trip to the
/// leader), `apply` until the replica had applied through it, `serve` to
/// execute it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadStats {
    pub reads: u64,
    pub queue_us: u64,
    pub index_us: u64,
    pub apply_us: u64,
    pub serve_us: u64,
    /// Raft messages this replica received and sent.
    pub msgs_in: u64,
    pub msgs_out: u64,
}

impl ReadStats {
    /// Field-wise sum.
    pub fn add(&mut self, o: &ReadStats) {
        let (a, b) = (self.fields(), o.fields());
        *self = ReadStats::from_fields(std::array::from_fn(|i| a[i] + b[i]));
    }

    /// What accrued between `earlier` and `self` (counters only grow
    /// within one incarnation; a restart in between reads as zero).
    pub fn since(&self, earlier: &ReadStats) -> ReadStats {
        let (a, b) = (self.fields(), earlier.fields());
        ReadStats::from_fields(std::array::from_fn(|i| a[i].saturating_sub(b[i])))
    }

    fn from_fields(r: [u64; 7]) -> ReadStats {
        ReadStats {
            reads: r[0],
            queue_us: r[1],
            index_us: r[2],
            apply_us: r[3],
            serve_us: r[4],
            msgs_in: r[5],
            msgs_out: r[6],
        }
    }

    fn fields(&self) -> [u64; 7] {
        [
            self.reads,
            self.queue_us,
            self.index_us,
            self.apply_us,
            self.serve_us,
            self.msgs_in,
            self.msgs_out,
        ]
    }
}

/// One replica's view of its group, for admin tools.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatusInfo {
    pub shard: u64,
    pub id: u64,
    pub term: u64,
    /// 0 when unknown.
    pub leader: u64,
    /// The leader, and caught up: it has applied the first entry of its
    /// term, so everything earlier leaders committed is in its applied
    /// state. A leader elected a moment ago reports `false` until then.
    pub is_leader: bool,
    pub applied: u64,
    pub commit: u64,
    pub voters: Vec<u64>,
    pub learners: Vec<u64>,
    /// `(node, matched index)`, filled on the leader only.
    pub progress: Vec<(u64, u64)>,
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    /// Live SSTable bytes in this replica's engine.
    pub approx_bytes: u64,
    /// A key near the middle of the data, empty if the shard is too small.
    pub split_key: Vec<u8>,
    pub frozen: bool,
    pub merging: bool,
    pub reads: ReadStats,
    /// The replica's cluster id (0: none); see [`super::transport`].
    pub cluster: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResponseBody {
    Ok,
    Value(Option<Vec<u8>>),
    Kvs(Vec<KvPair>),
    /// Not the leader; the hint is the leader's client address if known.
    NotLeader(Option<String>),
    /// The request was accepted but did not commit or become readable in
    /// time (leadership changed or the group lost quorum); it may still
    /// commit. Retrying is safe: reads are side-effect free, and a write
    /// retried with the same [`Session`] number is applied at most once.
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
    Status(Box<StatusInfo>),
    /// This shard is being (or has been) merged into shard `into`; ask
    /// that shard's replicas (via the left neighbour) instead.
    Frozen {
        into: u64,
    },
    /// Result of a `RequestKind::Txn`.
    Txn(TxnReply),
    /// A `MapCas` that did not apply: the stored map's epoch is `current`
    /// (0: no map stored).
    MapConflict {
        current: u64,
    },
    /// Refused before any work, because the replica is past one of its
    /// admission bounds (`transport::MAX_QUEUED_REQUESTS`,
    /// `server::MAX_PENDING_WRITES`). Nothing was logged: retry after a
    /// backoff, with the same session number for a write.
    Overloaded,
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
            ResponseBody::Overloaded => b.push(12),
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
            ResponseBody::Status(s) => {
                b.push(8);
                for v in [
                    s.shard,
                    s.id,
                    s.term,
                    s.leader,
                    s.is_leader as u64,
                    s.applied,
                    s.commit,
                ] {
                    put_varint(&mut b, v);
                }
                for list in [&s.voters, &s.learners] {
                    put_varint(&mut b, list.len() as u64);
                    for v in list {
                        put_varint(&mut b, *v);
                    }
                }
                put_varint(&mut b, s.progress.len() as u64);
                for (n, m) in &s.progress {
                    put_varint(&mut b, *n);
                    put_varint(&mut b, *m);
                }
                put_bytes(&mut b, &s.start);
                put_bytes(&mut b, &s.end);
                put_varint(&mut b, s.approx_bytes);
                put_bytes(&mut b, &s.split_key);
                b.push(s.frozen as u8 | (s.merging as u8) << 1);
                for v in s.reads.fields() {
                    put_varint(&mut b, v);
                }
                put_varint(&mut b, s.cluster);
            }
            ResponseBody::Txn(r) => {
                b.push(10);
                put_bytes(&mut b, &r.encode());
            }
            ResponseBody::Frozen { into } => {
                b.push(9);
                put_varint(&mut b, *into);
            }
            ResponseBody::MapConflict { current } => {
                b.push(11);
                put_varint(&mut b, *current);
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
                let mut kvs = Vec::with_capacity(claimed(n, b.len() - p));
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
            12 => ResponseBody::Overloaded,
            6 => ResponseBody::Error(String::from_utf8(get_bytes(b, &mut p)?.to_vec()).ok()?),
            7 => {
                let shard = get_varint(b, &mut p)?;
                let start = get_bytes(b, &mut p)?.to_vec();
                let end = get_bytes(b, &mut p)?.to_vec();
                let n = get_varint(b, &mut p)?;
                let mut addrs = Vec::with_capacity(claimed(n, b.len() - p));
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
            8 => {
                let mut v = [0u64; 7];
                for x in &mut v {
                    *x = get_varint(b, &mut p)?;
                }
                let mut lists = [Vec::new(), Vec::new()];
                for l in &mut lists {
                    let n = get_varint(b, &mut p)?;
                    for _ in 0..n {
                        l.push(get_varint(b, &mut p)?);
                    }
                }
                let n = get_varint(b, &mut p)?;
                let mut progress = Vec::with_capacity(claimed(n, b.len() - p));
                for _ in 0..n {
                    progress.push((get_varint(b, &mut p)?, get_varint(b, &mut p)?));
                }
                let start = get_bytes(b, &mut p)?.to_vec();
                let end = get_bytes(b, &mut p)?.to_vec();
                let approx_bytes = get_varint(b, &mut p)?;
                let split_key = get_bytes(b, &mut p)?.to_vec();
                let flags = *b.get(p)?;
                p += 1;
                // The read split came later: an older server's Status ends
                // after the flags, and reads as all zeros.
                let reads = if p == b.len() {
                    ReadStats::default()
                } else {
                    let mut r = [0u64; 7];
                    for x in &mut r {
                        *x = get_varint(b, &mut p)?;
                    }
                    ReadStats::from_fields(r)
                };
                // So did the cluster id.
                let cluster = if p == b.len() {
                    0
                } else {
                    get_varint(b, &mut p)?
                };
                let [voters, learners] = lists;
                ResponseBody::Status(Box::new(StatusInfo {
                    shard: v[0],
                    id: v[1],
                    term: v[2],
                    leader: v[3],
                    is_leader: v[4] != 0,
                    applied: v[5],
                    commit: v[6],
                    voters,
                    learners,
                    progress,
                    start,
                    end,
                    approx_bytes,
                    split_key,
                    frozen: flags & 1 != 0,
                    merging: flags & 2 != 0,
                    reads,
                    cluster,
                }))
            }
            10 => ResponseBody::Txn(TxnReply::decode(get_bytes(b, &mut p)?)?),
            9 => ResponseBody::Frozen {
                into: get_varint(b, &mut p)?,
            },
            11 => ResponseBody::MapConflict {
                current: get_varint(b, &mut p)?,
            },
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
    let mut out = Vec::with_capacity(claimed(n, b.len() - p));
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

    /// A count in a frame is a claim, not a size. A few bytes that announce
    /// 2^40 or 2^64 - 1 items are refused when the items are not there,
    /// and the decoder must not ask the allocator for them first: that
    /// aborted the process (2^40) or panicked on overflow (2^64 - 1), so
    /// any client that could connect could take a node down.
    #[test]
    fn a_count_far_past_the_end_of_the_frame_is_refused_not_allocated() {
        for count in [1u64 << 40, u64::MAX] {
            // Request kind 5 (chaos): `count` node ids, none present. The
            // server decodes this before it looks at whether chaos is on.
            let mut b = Vec::new();
            put_varint(&mut b, 7);
            b.push(5);
            put_varint(&mut b, count);
            assert!(Request::decode(&b).is_none());

            // Response body 3 (rows).
            let mut b = Vec::new();
            put_varint(&mut b, 7);
            b.push(3);
            put_varint(&mut b, count);
            assert!(Response::decode(&b).is_none());

            // Response body 7 (wrong shard): shard, start, end, addresses.
            let mut b = Vec::new();
            put_varint(&mut b, 7);
            b.push(7);
            put_varint(&mut b, 2);
            put_bytes(&mut b, b"a");
            put_bytes(&mut b, b"m");
            put_varint(&mut b, count);
            assert!(Response::decode(&b).is_none());

            // Response body 8 (status): seven numbers, two empty lists,
            // then the progress pairs.
            let mut b = Vec::new();
            put_varint(&mut b, 7);
            b.push(8);
            for _ in 0..9 {
                put_varint(&mut b, 0);
            }
            put_varint(&mut b, count);
            assert!(Response::decode(&b).is_none());

            // A scan's rows on their own, and a log entry's operations.
            let mut b = Vec::new();
            put_varint(&mut b, count);
            assert!(decode_kvs(&b).is_none());
            let mut b = Vec::new();
            put_varint(&mut b, 1);
            put_varint(&mut b, 2);
            put_varint(&mut b, count);
            assert!(Command::decode(&b).is_none());
        }
    }

    /// The client frames in docs/protocol-vectors.json, written by an
    /// independent encoder (scripts/protocol_vectors.py), are exactly what
    /// this code encodes, and decode back to the same values. A client in
    /// another language that matches the vectors speaks the protocol.
    #[test]
    fn golden_protocol_vectors() {
        use super::super::transport::{write_frame, TAG_HELLO, TAG_REQUEST, TAG_RESPONSE};
        let doc: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/docs/protocol-vectors.json"
        )))
        .unwrap();
        let big: Vec<u8> = (0..512).map(|i| i as u8).collect();
        let s = |id, seq| Some(Session { id, seq });
        let req = |id, kind, session| Request { id, kind, session };
        let resp = |id, body| Response { id, body };
        let k = |b: &[u8]| b.to_vec();
        enum F {
            Hello(u64),
            Req(Request),
            Resp(Response),
        }
        let case = |name: &str| -> F {
            match name {
                "hello, no cluster id" => F::Hello(0),
                "hello, cluster id" => F::Hello(0xFEED_F00D_DEAD_BEEF),
                "get" => F::Req(req(1, RequestKind::Get { key: k(b"k") }, None)),
                "get, id needing two varint bytes" => {
                    F::Req(req(300, RequestKind::Get { key: k(b"user/7") }, None))
                }
                "put, no session" => F::Req(req(
                    2,
                    RequestKind::Put {
                        key: k(b"a"),
                        value: k(b"1"),
                    },
                    None,
                )),
                "put with a session" => F::Req(req(
                    3,
                    RequestKind::Put {
                        key: k(b"a"),
                        value: k(b"2"),
                    },
                    s(0xABCDEF, 7),
                )),
                "put, 512-byte value" => F::Req(req(
                    4,
                    RequestKind::Put {
                        key: k(b"big"),
                        value: big.clone(),
                    },
                    s(1, 1),
                )),
                "delete with a session" => {
                    F::Req(req(5, RequestKind::Delete { key: k(b"a") }, s(0xABCDEF, 8)))
                }
                "scan, bounded" => F::Req(req(
                    6,
                    RequestKind::Scan {
                        start: k(b"a"),
                        end: k(b"m"),
                        limit: 100,
                    },
                    None,
                )),
                "scan, unbounded end" => F::Req(req(
                    7,
                    RequestKind::Scan {
                        start: vec![],
                        end: vec![],
                        limit: 1000,
                    },
                    None,
                )),
                "ok" => F::Resp(resp(3, ResponseBody::Ok)),
                "value, missing" => F::Resp(resp(1, ResponseBody::Value(None))),
                "value, present" => F::Resp(resp(1, ResponseBody::Value(Some(k(b"v1"))))),
                "value, empty" => F::Resp(resp(1, ResponseBody::Value(Some(vec![])))),
                "kvs" => F::Resp(resp(
                    6,
                    ResponseBody::Kvs(vec![(k(b"a"), k(b"1")), (k(b"b"), vec![])]),
                )),
                "not leader, with hint" => F::Resp(resp(
                    2,
                    ResponseBody::NotLeader(Some("127.0.0.1:7200".into())),
                )),
                // An empty hint decodes as "no hint".
                "not leader, no hint" => F::Resp(resp(2, ResponseBody::NotLeader(None))),
                "timeout" => F::Resp(resp(2, ResponseBody::Timeout)),
                "overloaded" => F::Resp(resp(2, ResponseBody::Overloaded)),
                "error" => F::Resp(resp(2, ResponseBody::Error("an example error".into()))),
                "wrong shard" => F::Resp(resp(
                    1,
                    ResponseBody::WrongShard {
                        shard: 1,
                        start: k(b"m"),
                        end: vec![],
                        addrs: vec!["127.0.0.1:7101".into(), "127.0.0.1:7201".into()],
                    },
                )),
                "frozen" => F::Resp(resp(1, ResponseBody::Frozen { into: 0 })),
                other => panic!("vector {other:?} has no Rust case: add one"),
            }
        };
        let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        let frames = doc["frames"].as_array().unwrap();
        assert_eq!(frames.len(), 22);
        for f in frames {
            let name = f["name"].as_str().unwrap();
            let want = f["frame_hex"].as_str().unwrap();
            let mut got = Vec::new();
            match case(name) {
                F::Hello(c) => {
                    let mut p = Vec::new();
                    put_varint(&mut p, c);
                    write_frame(&mut got, TAG_HELLO, &p).unwrap();
                }
                F::Req(r) => {
                    write_frame(&mut got, TAG_REQUEST, &r.encode()).unwrap();
                    assert_eq!(Request::decode(&got[5..]), Some(r), "{name}: decode");
                }
                F::Resp(r) => {
                    write_frame(&mut got, TAG_RESPONSE, &r.encode()).unwrap();
                    assert_eq!(Response::decode(&got[5..]), Some(r), "{name}: decode");
                }
            }
            assert_eq!(hex(&got), want, "{name}: encode");
        }
    }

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
                Op::Freeze { into: 1 },
                Op::MergeBegin {
                    right: 2,
                    end: b"z".to_vec(),
                },
                Op::MergeEnd { right: 2 },
                Op::SessionMax { id: 5, seq: 9 },
                Op::MapCas {
                    expect_epoch: 0,
                    epoch: 1,
                    map: b"{\"epoch\":1}".to_vec(),
                },
                Op::MapCas {
                    expect_epoch: u64::MAX - 1,
                    epoch: u64::MAX,
                    map: vec![],
                },
            ],
            session: None,
        };
        let old = c.encode();
        assert_eq!(Command::decode(&old), Some(c.clone()));
        let c = Command {
            session: Some(Session { id: 42, seq: 3 }),
            ..c
        };
        let new = c.encode();
        assert_eq!(Command::decode(&new), Some(c));
        // An entry written before sessions existed has no trailer.
        assert!(new.starts_with(&old) && new.len() > old.len());
        // A truncated trailer is rejected, not read as "no session".
        assert_eq!(Command::decode(&new[..old.len() + 1]), None);
    }

    /// A log entry written before `MapCas` existed (tags 0 to 7 only)
    /// decodes exactly as before; a `MapCas` cut short anywhere is refused
    /// rather than read as something else.
    #[test]
    fn map_cas_entries_decode_beside_older_ones() {
        let older = Command {
            proposer: 1,
            req_id: 2,
            ops: vec![Op::Put {
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            }],
            session: Some(Session { id: 9, seq: 1 }),
        };
        // The bytes such an entry had before this change, written by hand.
        let mut want = Vec::new();
        put_varint(&mut want, 1);
        put_varint(&mut want, 2);
        put_varint(&mut want, 1);
        want.push(1);
        put_bytes(&mut want, b"a");
        put_bytes(&mut want, b"1");
        put_varint(&mut want, 9);
        put_varint(&mut want, 1);
        assert_eq!(older.encode(), want);
        assert_eq!(Command::decode(&want), Some(older));

        let cas = Command {
            proposer: 3,
            req_id: 4,
            ops: vec![Op::MapCas {
                expect_epoch: 7,
                epoch: 8,
                map: b"{}".to_vec(),
            }],
            session: None,
        };
        let full = cas.encode();
        assert_eq!(Command::decode(&full), Some(cas));
        for cut in 4..full.len() {
            assert_eq!(Command::decode(&full[..cut]), None, "cut at {cut}");
        }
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
            RequestKind::Split {
                at: b"m".to_vec(),
                new_shard: 4,
            },
            RequestKind::ConfChange {
                kind: 1,
                node: 4,
                addr: "127.0.0.1:20400".into(),
            },
            RequestKind::Status,
            RequestKind::TransferLeader { to: 2 },
            RequestKind::HostShard { shard: 3 },
            RequestKind::Retire,
            RequestKind::Freeze { into: 0 },
            RequestKind::MergeBegin {
                right: 1,
                end: vec![],
            },
            RequestKind::Ingest {
                kvs: vec![(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), vec![])],
            },
            RequestKind::MergeEnd { right: 1 },
            RequestKind::Describe,
            RequestKind::Export {
                start: b"m".to_vec(),
                end: vec![],
                limit: 500,
            },
            RequestKind::ClockSkew { ns: 0 },
            RequestKind::ClockSkew {
                ns: -600_000_000_000,
            },
            RequestKind::ClockSkew { ns: i64::MAX },
            RequestKind::ClockSkew { ns: i64::MIN },
            RequestKind::HoldReads { on: true },
            RequestKind::HoldReads { on: false },
            RequestKind::MapCas {
                expect_epoch: 3,
                epoch: 4,
                map: b"{\"epoch\":4}".to_vec(),
            },
            RequestKind::MapCas {
                expect_epoch: 0,
                epoch: 1,
                map: vec![],
            },
            RequestKind::MapGet,
            RequestKind::FoundReplica { shard: 7, term: 3 },
            RequestKind::FoundReplica {
                shard: u64::MAX - 1,
                term: u64::MAX,
            },
        ];
        for (i, kind) in reqs.into_iter().enumerate() {
            let r = Request {
                id: i as u64,
                kind,
                session: None,
            };
            assert_eq!(Request::decode(&r.encode()), Some(r.clone()));
            let r = Request {
                session: Some(Session {
                    id: u64::MAX,
                    seq: 7,
                }),
                ..r
            };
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
            ResponseBody::Overloaded,
            ResponseBody::Frozen { into: 2 },
            ResponseBody::MapConflict { current: 0 },
            ResponseBody::MapConflict { current: u64::MAX },
            ResponseBody::Error("boom".into()),
            ResponseBody::WrongShard {
                shard: 3,
                start: b"m".to_vec(),
                end: vec![],
                addrs: vec!["127.0.0.1:7003".into()],
            },
            ResponseBody::Status(Box::new(StatusInfo {
                shard: 2,
                id: 3,
                term: 9,
                leader: 1,
                is_leader: false,
                applied: 77,
                commit: 78,
                voters: vec![1, 2, 3],
                learners: vec![4],
                progress: vec![(1, 78), (4, 60)],
                start: b"a".to_vec(),
                end: vec![],
                approx_bytes: 1 << 20,
                split_key: b"m".to_vec(),
                frozen: true,
                merging: false,
                reads: ReadStats {
                    reads: 5,
                    queue_us: 1,
                    index_us: 300,
                    apply_us: 70_000,
                    serve_us: 2,
                    msgs_in: 1 << 40,
                    msgs_out: 9,
                },
                cluster: 0xfeed_f00d_dead_beef,
            })),
        ];
        for (i, body) in bodies.into_iter().enumerate() {
            let r = Response { id: i as u64, body };
            assert_eq!(Response::decode(&r.encode()), Some(r));
        }
    }

    #[test]
    fn a_status_without_the_read_split_decodes_with_zero_reads() {
        // What a server from before the read split sends: the same frame
        // up to the flags byte, nothing after.
        let info = StatusInfo {
            shard: 0,
            id: 1,
            term: 2,
            leader: 1,
            is_leader: true,
            applied: 5,
            commit: 5,
            voters: vec![1, 2, 3],
            learners: vec![],
            progress: vec![],
            start: vec![],
            end: vec![],
            approx_bytes: 0,
            split_key: vec![],
            frozen: false,
            merging: false,
            reads: ReadStats::default(),
            cluster: 0,
        };
        let mut frame = Response {
            id: 7,
            body: ResponseBody::Status(Box::new(info.clone())),
        }
        .encode();
        // Seven zero read varints and the zero cluster id, a byte each.
        frame.truncate(frame.len() - 8);
        let got = Response::decode(&frame).expect("decodes");
        assert_eq!(got.body, ResponseBody::Status(Box::new(info)));
    }

    #[test]
    fn a_status_without_a_cluster_id_decodes_as_unnamed() {
        let mut info = StatusInfo {
            applied: 5,
            ..Default::default()
        };
        info.reads.reads = 3;
        let mut frame = Response {
            id: 7,
            body: ResponseBody::Status(Box::new(info.clone())),
        }
        .encode();
        frame.truncate(frame.len() - 1); // the zero cluster id
        let got = Response::decode(&frame).expect("decodes");
        assert_eq!(got.body, ResponseBody::Status(Box::new(info)));
    }
}
