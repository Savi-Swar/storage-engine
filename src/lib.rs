//! A time-series and key-value storage engine built on a log-structured
//! merge tree. See `DESIGN.md` at the repository root for the design.
//!
//! ```no_run
//! use lsm::{Db, Options};
//! let db = Db::open("/tmp/example-db", Options::default()).unwrap();
//! db.put(b"k", b"v").unwrap();
//! assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));
//! for kv in db.scan(Some(b"a"), Some(b"z")).unwrap() {
//!     let (k, v) = kv.unwrap();
//!     println!("{:?} = {:?}", k, v);
//! }
//! ```

pub mod backup;
pub mod bloom;
pub mod cache;
pub mod coding;
pub mod compaction;
pub mod db;
pub mod error;
pub mod iterator;
pub mod key;
pub mod linearizability;
pub mod memtable;
pub mod raft;
pub mod replicated;
pub mod rt;
pub mod si_check;
pub mod sim;
pub mod sql;
pub mod sstable;
pub mod ts;
pub mod txn;
pub mod version;
pub mod wal;

pub use db::{Db, DbIterator, Options, Snapshot, StatsSnapshot, WriteOp};

/// Deliberately broken behaviour for negative-control runs of the
/// simulation (`docs/simulation.md`): only with the `negative-controls`
/// feature and `RKV_BREAK=<what>`.
#[cfg(feature = "negative-controls")]
pub(crate) fn broken(what: &str) -> bool {
    std::env::var("RKV_BREAK").is_ok_and(|v| v == what)
}

#[cfg(not(feature = "negative-controls"))]
#[inline(always)]
pub(crate) fn broken(_: &str) -> bool {
    false
}
pub use error::{Error, Result};
pub use sstable::Compression;
pub use txn::{Txn, TxnOptions};
pub use version::Bounds;
pub use wal::SyncPolicy;
