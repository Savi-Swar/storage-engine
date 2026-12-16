//! The meta group's client: the shard map stored in a Raft group of its
//! own (`docs/sharding.md`, "Meta group").
//!
//! The meta group is an ordinary [`super::Server`] started with shard id
//! [`super::META_SHARD`] and explicit peer addresses (not the
//! `base_port + shard` convention). Its state machine holds one row, the
//! shard map, changed only by a compare-and-set on the map's epoch and read
//! through a read index like any linearizable `Get`.

use super::client::{Client, ClientError};
use super::command::{RequestKind, ResponseBody};
use super::shard::ShardMap;

/// Why a [`MetaClient::cas`] did not install its map.
#[derive(Debug)]
pub enum CasError {
    /// The stored map's epoch is `current` (0: none stored), not the one
    /// the CAS expected. Nothing was applied.
    Conflict { current: u64 },
    /// No answer in time, or the request was refused (for example a new
    /// epoch that is not above the expected one).
    Client(ClientError),
}

impl std::fmt::Display for CasError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CasError::Conflict { current } => write!(f, "conflict: stored epoch is {current}"),
            CasError::Client(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for CasError {}

/// Reads and compare-and-sets the shard map in the meta group. Follows
/// leader redirects and retries timeouts like [`Client`] (it is one). Each
/// CAS carries the client's session, so a CAS retried after its answer was
/// lost is acknowledged rather than judged again (which would report a
/// conflict with its own write).
pub struct MetaClient {
    /// The connection and retry settings (`timeout`, `cluster`, ...).
    pub client: Client,
}

impl MetaClient {
    /// A client for the meta group whose replicas listen at `addrs`.
    pub fn new(addrs: Vec<String>) -> MetaClient {
        MetaClient {
            client: Client::new(addrs),
        }
    }

    /// The stored shard map, or `None` before the first CAS. Linearizable:
    /// it reflects every CAS acknowledged before the call.
    pub fn get(&mut self) -> Result<Option<ShardMap>, ClientError> {
        match self.client.call(RequestKind::MapGet)? {
            ResponseBody::Value(None) => Ok(None),
            ResponseBody::Value(Some(b)) => serde_json::from_slice(&b)
                .map(Some)
                .map_err(|e| ClientError::Rejected(format!("stored shard map undecodable: {e}"))),
            other => Err(ClientError::Rejected(format!("{other:?}"))),
        }
    }

    /// Install `map` if the stored map's epoch is `expect_epoch` (0 when
    /// none is stored). `map.epoch` must be above `expect_epoch`.
    pub fn cas(&mut self, expect_epoch: u64, map: &ShardMap) -> Result<(), CasError> {
        let bytes = serde_json::to_vec(map)
            .map_err(|e| CasError::Client(ClientError::Rejected(format!("encode map: {e}"))))?;
        let kind = RequestKind::MapCas {
            expect_epoch,
            epoch: map.epoch,
            map: bytes,
        };
        match self.client.call(kind) {
            Ok(ResponseBody::Ok) => Ok(()),
            Ok(ResponseBody::MapConflict { current }) => Err(CasError::Conflict { current }),
            Ok(other) => Err(CasError::Client(ClientError::Rejected(format!(
                "{other:?}"
            )))),
            Err(e) => Err(CasError::Client(e)),
        }
    }
}
