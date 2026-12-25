//! A restart after a power loss that took back the commit index.
//!
//! `FileStorage` writes a hard state that moves only the commit index
//! without a sync of its own, so a power loss can leave the stored commit
//! index behind what the state machine already applied. The entries
//! themselves were synced before anyone acknowledged them. At the restart
//! the server tells the node what the state machine holds
//! (`RawNode::set_applied`), which must raise the commit index and deliver
//! none of those entries a second time.
//!
//! The power loss is modelled as the server's disk would show it: the log
//! file cut back to its length at the last sync.

use lsm::raft::file_storage::LOG_NAME;
use lsm::raft::{ConfState, Config, Entry, EntryKind, FileStorage, HardState, RawNode};

fn ent(term: u64, index: u64) -> Entry {
    Entry {
        term,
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

#[test]
fn a_restart_with_the_commit_index_taken_back_delivers_nothing_twice() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join(LOG_NAME);
    let synced_len;
    {
        let s = FileStorage::open(dir.path(), conf(), true).unwrap();
        s.set_hard_state(HardState {
            term: 1,
            vote: Some(2),
            commit: 0,
        })
        .unwrap();
        s.append(&(1..=5).map(|i| ent(1, i)).collect::<Vec<_>>())
            .unwrap();
        s.set_hard_state(HardState {
            term: 1,
            vote: Some(2),
            commit: 2,
        })
        .unwrap();
        s.sync().unwrap();
        synced_len = std::fs::metadata(&log).unwrap().len();
        // The commit index moves on to 5 and the state machine applies up
        // to it. Nothing asks for a sync.
        s.set_hard_state(HardState {
            term: 1,
            vote: Some(2),
            commit: 5,
        })
        .unwrap();
        assert!(
            std::fs::metadata(&log).unwrap().len() > synced_len,
            "the commit index was not written at all"
        );
    }
    // Power loss: what was written after the last sync is gone.
    let f = std::fs::OpenOptions::new().write(true).open(&log).unwrap();
    f.set_len(synced_len).unwrap();
    drop(f);

    let s = FileStorage::open(dir.path(), ConfState::default(), true).unwrap();
    assert_eq!(
        s.hard_state(),
        HardState {
            term: 1,
            vote: Some(2),
            commit: 2
        },
        "the term and the vote were synced; the commit index went back"
    );
    let mut cfg = Config::new(1);
    cfg.seed = 7;
    let mut n = RawNode::new(cfg, s);
    assert_eq!((n.committed_index(), n.applied_index()), (2, 0));
    // The state machine holds entries 1 to 5.
    n.set_applied(5);
    assert_eq!((n.committed_index(), n.applied_index()), (5, 5));
    assert!(
        n.ready().committed_entries.is_empty(),
        "entries the state machine already holds were delivered again"
    );
}

/// The same restart when the commit index did reach the disk: nothing to
/// raise, nothing delivered twice.
#[test]
fn a_restart_with_the_commit_index_on_disk_is_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    {
        let s = FileStorage::open(dir.path(), conf(), true).unwrap();
        s.append(&(1..=5).map(|i| ent(1, i)).collect::<Vec<_>>())
            .unwrap();
        s.set_hard_state(HardState {
            term: 1,
            vote: None,
            commit: 5,
        })
        .unwrap();
        s.sync().unwrap();
    }
    let s = FileStorage::open(dir.path(), ConfState::default(), true).unwrap();
    assert_eq!(s.hard_state().commit, 5);
    let mut cfg = Config::new(1);
    cfg.seed = 7;
    let mut n = RawNode::new(cfg, s);
    n.set_applied(3);
    assert_eq!((n.committed_index(), n.applied_index()), (5, 3));
    let delivered: Vec<u64> = n
        .ready()
        .committed_entries
        .iter()
        .map(|e| e.index)
        .collect();
    assert_eq!(delivered, vec![4, 5]);
}
