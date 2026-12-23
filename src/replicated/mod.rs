//! A replicated key-value store: the LSM engine as the state machine behind
//! a Raft group, with a durable log (`raft::FileStorage`), a TCP transport
//! between peers, and a small binary client protocol. See `docs/raft.md`.

pub mod admin;
pub mod client;
pub mod command;
pub mod index;
pub mod meta;
pub mod meta_admin;
pub mod node;
pub mod rowhold;
pub use crate::rt;
pub mod server;
pub mod shard;
pub mod trace;
pub mod transport;
pub mod txn;

pub use admin::{Admin, Move, TickReport};
pub use client::{
    Client, ClientError, MapStats, RowHold, ShardedClient, Transaction, TxnError, TxnStats,
};
pub use index::{IndexDef, IndexError, IndexedTable};
pub use meta::{CasError, MetaClient};
pub use meta_admin::{MetaAdmin, Resumed, StepEvent};
pub use node::{Node, NodeConfig};
pub use shard::{MapOp, ShardDesc, ShardMap, META_SHARD};

/// A key and its value, as returned by scans and snapshots.
pub type KvPair = (Vec<u8>, Vec<u8>);
pub use command::{
    Command, Op, ReadStats, Request, RequestKind, Response, ResponseBody, Session, StatusInfo,
};
pub use server::{
    apply_errors, ChildShard, Listener, NodeEvent, Server, ServerConfig, ServerHandle, Status,
    APPLY_ERROR_MARK,
};
