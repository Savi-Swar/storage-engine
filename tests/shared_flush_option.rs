//! The shared-flush option, switched on.
//!
//! `src/shared_flush.rs` tests the protocol. These tests check that the
//! option reaches the places that sync: a Raft log given a shared flush
//! goes through it on every sync, and a node started with
//! `NodeConfig::shared_flush` opens the file and uses it for its shards'
//! logs. The flush file's first 8 bytes count the flushes started.
//!
//! The shared flush exists only on Apple targets (elsewhere the option is
//! accepted and a log's sync is its own `fsync`), so there the count rises
//! and elsewhere it stays at 0.

mod common;

use common::{free_bases, test_dir};
use lsm::raft::{ConfState, Entry, EntryKind, FileStorage};
use lsm::replicated::{Node, NodeConfig, ShardMap, ShardedClient};
use lsm::shared_flush::SharedFlush;
use lsm::Options;
use std::path::Path;
use std::time::Duration;

const APPLE: bool = cfg!(target_vendor = "apple");

fn flushes_started(path: &Path) -> u64 {
    let b = std::fs::read(path).unwrap();
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

fn ent(index: u64) -> Entry {
    Entry {
        term: 1,
        index,
        kind: EntryKind::Normal,
        data: vec![index as u8; 3],
    }
}

fn conf() -> ConfState {
    ConfState {
        voters: vec![1, 2, 3],
        learners: vec![],
    }
}

/// Every sync of a log with a shared flush is one flush through the
/// shared file when nothing else is syncing, and a sync that is not owed
/// runs none. A log without the option never touches the file.
#[test]
fn a_log_given_a_shared_flush_syncs_through_it() {
    let dir = test_dir();
    let flush = dir.path().join("flush");
    let s = FileStorage::open(&dir.path().join("with"), conf(), true).unwrap();
    s.set_shared_flush(SharedFlush::open(&flush).unwrap());
    assert_eq!(flushes_started(&flush), 0);
    const K: u64 = 7;
    for i in 1..=K {
        s.append(&[ent(i)]).unwrap();
        s.sync().unwrap();
        assert_eq!(
            flushes_started(&flush),
            if APPLE { i } else { 0 },
            "sync {i}"
        );
    }
    // Nothing new was written: no sync is owed, and none runs.
    s.sync().unwrap();
    assert_eq!(flushes_started(&flush), if APPLE { K } else { 0 });

    // A second log on the same file adds its own flushes to the count.
    let t = FileStorage::open(&dir.path().join("second"), conf(), true).unwrap();
    t.set_shared_flush(SharedFlush::open(&flush).unwrap());
    t.append(&[ent(1)]).unwrap();
    t.sync().unwrap();
    assert_eq!(flushes_started(&flush), if APPLE { K + 1 } else { 0 });

    // A log without the option syncs for itself.
    let plain = FileStorage::open(&dir.path().join("without"), conf(), true).unwrap();
    plain.append(&[ent(1)]).unwrap();
    plain.sync().unwrap();
    assert_eq!(flushes_started(&flush), if APPLE { K + 1 } else { 0 });
}

fn one_node(dir: &Path, shared_flush: Option<&Path>, sync: bool) -> (Node, ShardedClient) {
    let nodes = free_bases(1, 4);
    let mut cfg = NodeConfig::new(1, dir.to_path_buf(), nodes.clone());
    cfg.tick = Duration::from_millis(5);
    cfg.election_tick = 10;
    cfg.sync = sync;
    cfg.shared_flush = shared_flush.map(Path::to_path_buf);
    cfg.db_options = Options::small_for_tests();
    let node = Node::start(cfg).unwrap();
    let mut c = ShardedClient::new(ShardMap::single(nodes));
    c.timeout = Duration::from_secs(60);
    (node, c)
}

/// A node started with the option opens the flush file and its shard's
/// log syncs through it: after acknowledged writes the count is above 0
/// on Apple targets. The data is there, and it is still there after a
/// restart with the option.
#[test]
fn a_node_started_with_the_option_flushes_through_the_shared_file() {
    let dir = test_dir();
    let flush = dir.path().join("flush");
    let data = dir.path().join("n1");
    {
        let (_node, mut c) = one_node(&data, Some(&flush), true);
        for i in 0..5u8 {
            c.put(&[b'k', i], &[i]).unwrap();
        }
        assert_eq!(c.get(b"k\x03").unwrap(), Some(vec![3]));
        assert!(flush.exists(), "the node never opened the flush file");
        let n = flushes_started(&flush);
        if APPLE {
            assert!(n >= 5, "5 acknowledged writes and {n} flushes started");
        } else {
            assert_eq!(n, 0);
        }
    }
    let before = flushes_started(&flush);
    let (_node, mut c) = one_node(&data, Some(&flush), true);
    assert_eq!(c.get(b"k\x04").unwrap(), Some(vec![4]));
    c.put(b"again", b"1").unwrap();
    if APPLE {
        assert!(flushes_started(&flush) > before);
    }
}

/// The option does nothing for a node that does not sync its log
/// (`--no-sync`): the file is not even opened.
#[test]
fn a_node_that_does_not_sync_leaves_the_flush_file_alone() {
    let dir = test_dir();
    let flush = dir.path().join("flush");
    let (_node, mut c) = one_node(&dir.path().join("n1"), Some(&flush), false);
    c.put(b"k", b"v").unwrap();
    assert_eq!(c.get(b"k").unwrap(), Some(b"v".to_vec()));
    assert!(!flush.exists());
}
