//! A replicated key-value store: the LSM engine as the state machine behind
//! a Raft group, with a durable log (`raft::FileStorage`), a TCP transport
//! between peers, and a small binary client protocol. See `docs/raft.md`.

pub mod client;
pub mod command;
pub mod server;
pub mod transport;

pub use client::{Client, ClientError};

/// A key and its value, as returned by scans and snapshots.
pub type KvPair = (Vec<u8>, Vec<u8>);
pub use command::{Command, Op, Request, RequestKind, Response, ResponseBody};
pub use server::{Server, ServerConfig, ServerHandle, Status};
