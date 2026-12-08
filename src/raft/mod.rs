//! Raft consensus as a pure state machine (no I/O), modelled on etcd's
//! `raft` package. See `docs/raft.md`.
//!
//! The owner feeds [`RawNode`] messages and ticks, drains a [`Ready`],
//! persists what it says to persist, sends what it says to send, applies
//! what it says to apply, then calls [`RawNode::advance`].

pub mod codec;
pub mod file_storage;
pub mod log;
pub mod node;
pub mod storage;

pub use file_storage::FileStorage;
pub use node::{Config, RawNode, Ready, Role, SoftState};
pub use storage::{MemStorage, Storage, StorageError};

pub type NodeId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum EntryKind {
    /// Client data for the state machine.
    #[default]
    Normal = 0,
    /// Appended by a new leader so earlier terms become committable.
    Noop = 1,
    /// Membership change; `data` is an encoded [`ConfChange`].
    ConfChange = 2,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Entry {
    pub term: u64,
    pub index: u64,
    pub kind: EntryKind,
    pub data: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct HardState {
    pub term: u64,
    pub vote: Option<NodeId>,
    pub commit: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct ConfState {
    pub voters: Vec<NodeId>,
    pub learners: Vec<NodeId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfChangeKind {
    AddVoter,
    AddLearner,
    RemoveNode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfChange {
    pub kind: ConfChangeKind,
    pub node: NodeId,
}

impl ConfChange {
    pub fn encode(&self) -> Vec<u8> {
        let mut v = vec![match self.kind {
            ConfChangeKind::AddVoter => 0,
            ConfChangeKind::AddLearner => 1,
            ConfChangeKind::RemoveNode => 2,
        }];
        v.extend_from_slice(&self.node.to_le_bytes());
        v
    }
    /// Decode the 9-byte change; any trailing bytes are the owner's
    /// context (see [`ConfChange::decode_with_context`]).
    pub fn decode(b: &[u8]) -> Option<ConfChange> {
        Self::decode_with_context(b).map(|(cc, _)| cc)
    }

    /// The change plus whatever the owner appended after it (the core
    /// ignores it; the replicated server stores the node's address there).
    pub fn decode_with_context(b: &[u8]) -> Option<(ConfChange, &[u8])> {
        if b.len() < 9 {
            return None;
        }
        let kind = match b[0] {
            0 => ConfChangeKind::AddVoter,
            1 => ConfChangeKind::AddLearner,
            2 => ConfChangeKind::RemoveNode,
            _ => return None,
        };
        Some((
            ConfChange {
                kind,
                node: u64::from_le_bytes(b[1..9].try_into().unwrap()),
            },
            &b[9..],
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct SnapshotMeta {
    pub index: u64,
    pub term: u64,
    pub conf: ConfState,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Snapshot {
    pub meta: SnapshotMeta,
    pub data: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MsgType {
    // Local (term 0), never sent over the wire.
    Hup,
    Beat,
    Propose,
    TransferLeader,
    // Wire.
    AppendEntries,
    AppendResponse,
    RequestVote,
    RequestVoteResponse,
    RequestPreVote,
    RequestPreVoteResponse,
    Heartbeat,
    HeartbeatResponse,
    InstallSnapshot,
    ReadIndex,
    ReadIndexResponse,
    TimeoutNow,
    /// "That message was for an earlier incarnation of me": the reply to a
    /// message whose `to_inc` is not the receiver's. It only carries the
    /// sender's current `from_inc`.
    WrongIncarnation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub typ: MsgType,
    pub from: NodeId,
    pub to: NodeId,
    pub term: u64,
    /// Append: term of the entry at `index` (prev_log_term). Vote: last log term.
    pub log_term: u64,
    /// Append: prev_log_index. Vote: last log index. Response: match index.
    /// Heartbeat: the leader's heartbeat count, which the response carries
    /// back (0 from a peer that does not).
    pub index: u64,
    pub entries: Vec<Entry>,
    pub commit: u64,
    pub reject: bool,
    /// On a rejected append: the follower's hint (last index, and `log_term`
    /// carries the term at that hint) so the leader can skip a whole term.
    pub reject_hint: u64,
    pub context: Vec<u8>,
    pub snapshot: Option<Snapshot>,
    /// The sender's incarnation (see [`Config::incarnation`]); 0: untracked.
    pub from_inc: u64,
    /// The incarnation of the receiver this was meant for, as far as the
    /// sender knows; 0: not known yet.
    pub to_inc: u64,
}

impl Message {
    pub fn new(typ: MsgType, from: NodeId, to: NodeId, term: u64) -> Message {
        Message {
            typ,
            from,
            to,
            term,
            log_term: 0,
            index: 0,
            entries: Vec::new(),
            commit: 0,
            reject: false,
            reject_hint: 0,
            context: Vec::new(),
            snapshot: None,
            from_inc: 0,
            to_inc: 0,
        }
    }
    pub fn is_local(&self) -> bool {
        matches!(
            self.typ,
            MsgType::Hup | MsgType::Beat | MsgType::Propose | MsgType::TransferLeader
        )
    }
}

/// A linearizable read that is now safe to serve once `applied >= index`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadState {
    pub index: u64,
    pub context: Vec<u8>,
}
