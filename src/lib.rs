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
pub mod map_check;
pub mod memtable;
pub mod raft;
pub mod replicated;
pub mod rt;
pub mod shared_flush;
pub mod si_check;
pub mod sim;
pub mod sql;
pub mod sstable;
pub mod ts;
pub mod txn;
pub mod version;
pub mod wal;
pub mod zone_check;

pub use db::{
    Db, DbIterator, DbKeyIterator, LevelCompactionStats, Options, PickRecord, Snapshot,
    StatsSnapshot, WriteOp,
};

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

/// A deliberately broken path just changed what the server did (a
/// negative control's bug fired, not merely its check). Logged to stderr,
/// the node's log, at 1, 2, 4, 8, ... firings per kind, as
/// `RKV_BREAK <what> fired <n> times`; `jepsen` adds the counts up, so a
/// control that was not caught shows whether its bug ever fired.
#[cfg(feature = "negative-controls")]
static FIRED: std::sync::Mutex<std::collections::BTreeMap<&'static str, u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(feature = "negative-controls")]
pub(crate) fn broken_fired(what: &'static str) {
    let n = {
        let mut m = FIRED.lock().unwrap_or_else(|e| e.into_inner());
        let n = m.entry(what).or_insert(0);
        *n += 1;
        *n
    };
    if n.is_power_of_two() {
        eprintln!("RKV_BREAK {what} fired {n} times");
    }
}

/// How many times [`broken_fired`] counted `what` in this process.
#[cfg(all(test, feature = "negative-controls"))]
pub(crate) fn fired_count(what: &str) -> u64 {
    let m = FIRED.lock().unwrap_or_else(|e| e.into_inner());
    m.get(what).copied().unwrap_or(0)
}

#[cfg(not(feature = "negative-controls"))]
#[inline(always)]
pub(crate) fn broken_fired(_: &'static str) {}
pub use error::{Error, Result};
pub use sstable::Compression;
pub use txn::{Txn, TxnOptions};
pub use version::Bounds;
pub use wal::SyncPolicy;
