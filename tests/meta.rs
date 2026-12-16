//! The meta group: a three-replica Raft group (shard id `META_SHARD`, its
//! own explicit addresses) whose state machine holds the shard map. A
//! compare-and-set on the map's epoch, linearizable reads, failover,
//! restart and snapshot install.

mod common;

use lsm::replicated::{
    CasError, Client, ClientError, MetaClient, RequestKind, ResponseBody, Server, ServerConfig,
    ServerHandle, ShardMap, META_SHARD,
};
use lsm::Options;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

struct Meta {
    dir: tempfile::TempDir,
    addrs: BTreeMap<u64, String>,
    handles: BTreeMap<u64, ServerHandle>,
    snapshot_threshold: u64,
    cluster: u64,
}

impl Meta {
    fn start(snapshot_threshold: u64) -> Meta {
        let mut m = Meta {
            dir: common::test_dir(),
            // One port per replica: the meta group uses no ports above it.
            addrs: common::free_bases(3, 1),
            handles: BTreeMap::new(),
            snapshot_threshold,
            cluster: rand::random::<u64>() | 1,
        };
        for id in 1..=3 {
            m.start_node(id);
        }
        m
    }

    fn start_node(&mut self, id: u64) {
        let addr = self.addrs[&id].clone();
        // The port may still be in TIME_WAIT right after a stop.
        let deadline = Instant::now() + Duration::from_secs(5);
        let listener = loop {
            match TcpListener::bind(&addr) {
                Ok(l) => break l,
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                Err(e) => panic!("bind {addr}: {e}"),
            }
        };
        let mut cfg = ServerConfig::new(
            id,
            self.dir.path().join(format!("meta{id}")),
            listener,
            self.addrs.clone(),
        );
        cfg.shard = META_SHARD;
        // `bases` defaults to `peers`, and `shard_root` to `None`: no
        // splitting, no node hosting, no `port + shard` anywhere.
        assert!(cfg.shard_root.is_none());
        cfg.tick = Duration::from_millis(5);
        cfg.election_tick = 10;
        cfg.snapshot_threshold = self.snapshot_threshold;
        cfg.sync = false;
        cfg.db_options = Options::small_for_tests();
        cfg.request_timeout_ticks = 400;
        cfg.trace_mb = 1;
        cfg.cluster_id = self.cluster;
        self.handles.insert(id, Server::start(cfg).unwrap());
    }

    fn stop(&mut self, id: u64) {
        self.handles.remove(&id).unwrap().stop();
    }

    fn client_of(&self, addrs: Vec<String>) -> MetaClient {
        let mut c = MetaClient::new(addrs);
        c.client.timeout = Duration::from_secs(15);
        c.client.cluster = self.cluster;
        c
    }

    fn client(&self) -> MetaClient {
        self.client_of(self.addrs.values().cloned().collect())
    }

    /// A client that only ever asks replica `id` (a follower serves reads
    /// through its read index).
    fn client_for(&self, id: u64) -> MetaClient {
        self.client_of(vec![self.addrs[&id].clone()])
    }

    fn wait_leader(&self, not: Option<u64>) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some((id, _)) = self
                .handles
                .iter()
                .find(|(id, h)| h.status.is_leader() && Some(**id) != not)
            {
                return *id;
            }
            assert!(Instant::now() < deadline, "no leader elected");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Meta {
    fn drop(&mut self) {
        self.handles.clear();
        common::no_apply_errors();
        if std::thread::panicking() && common::keep_root().is_some() {
            self.dir.disable_cleanup(true);
            eprintln!(
                "kept the meta group's directory: {}",
                self.dir.path().display()
            );
        }
    }
}

/// A map at `epoch` that differs from any other test map by `tag`.
fn map(epoch: u64, tag: u64) -> ShardMap {
    let nodes: BTreeMap<u64, String> = (1..=3)
        .map(|i| (i, format!("127.0.0.1:{}", 7000 + i * 100)))
        .collect();
    let mut m = ShardMap::single(nodes);
    m.epoch = epoch;
    m.next_id = tag;
    m
}

fn conflict(r: Result<(), CasError>) -> u64 {
    match r {
        Err(CasError::Conflict { current }) => current,
        other => panic!("want a conflict, got {other:?}"),
    }
}

#[test]
fn cas_from_empty_then_stale_and_non_increasing_epochs_are_refused() {
    let m = Meta::start(10_000);
    let mut c = m.client();
    assert_eq!(c.get().unwrap(), None, "a fresh meta group stores no map");

    // From empty: no stored map counts as epoch 0.
    assert_eq!(conflict(c.cas(3, &map(4, 0))), 0);
    c.cas(0, &map(1, 1)).unwrap();
    assert_eq!(c.get().unwrap(), Some(map(1, 1)));

    // A stale expectation, and one from the future, both conflict and
    // report the stored epoch; neither changes the map.
    assert_eq!(conflict(c.cas(0, &map(2, 2))), 1);
    assert_eq!(conflict(c.cas(7, &map(8, 2))), 1);
    assert_eq!(c.get().unwrap(), Some(map(1, 1)));

    // An epoch that does not rise is refused outright: it could never apply.
    for e in [1, 0] {
        match c.cas(1, &map(e, 3)) {
            Err(CasError::Client(ClientError::Rejected(why))) => {
                assert!(why.contains("must be above"), "{why}")
            }
            other => panic!("epoch {e} over 1: {other:?}"),
        }
    }
    assert_eq!(c.get().unwrap(), Some(map(1, 1)));

    // Epochs may skip; the CAS is on equality with the stored one.
    c.cas(1, &map(5, 4)).unwrap();
    assert_eq!(c.get().unwrap(), Some(map(5, 4)));
    assert_eq!(conflict(c.cas(1, &map(6, 5))), 5);

    // A request whose epoch is not its map's own never reaches the log.
    let mut raw = Client::new(m.addrs.values().cloned().collect());
    raw.cluster = m.cluster;
    let body = serde_json::to_vec(&map(9, 6)).unwrap();
    let r = raw.call(RequestKind::MapCas {
        expect_epoch: 5,
        epoch: 6,
        map: body,
    });
    assert!(
        matches!(&r, Err(ClientError::Rejected(w)) if w.contains("differs")),
        "{r:?}"
    );
    // The meta group serves nothing but the map.
    let r = raw.put(b"k", b"v");
    assert!(
        matches!(&r, Err(ClientError::Rejected(w)) if w.contains("only the shard map")),
        "{r:?}"
    );
    assert_eq!(c.get().unwrap(), Some(map(5, 4)));

    // Every replica applied the same thing: each one, read alone, agrees.
    for id in 1..=3 {
        assert_eq!(
            m.client_for(id).get().unwrap(),
            Some(map(5, 4)),
            "replica {id}"
        );
    }
}

#[test]
fn concurrent_cas_from_the_same_epoch_has_exactly_one_winner() {
    let m = Meta::start(10_000);
    m.client().cas(0, &map(1, 0)).unwrap();
    let addrs: Vec<String> = m.addrs.values().cloned().collect();
    for round in 0..20u64 {
        let epoch = round + 1;
        let barrier = Arc::new(Barrier::new(2));
        let threads: Vec<_> = (0..2u64)
            .map(|t| {
                let barrier = barrier.clone();
                // Each thread starts on a different replica.
                let mut addrs = addrs.clone();
                addrs.rotate_left(t as usize);
                let mut c = m.client_of(addrs);
                std::thread::spawn(move || {
                    let mine = map(epoch + 1, 1000 * round + t);
                    barrier.wait();
                    (mine.clone(), c.cas(epoch, &mine))
                })
            })
            .collect();
        let results: Vec<(ShardMap, Result<(), CasError>)> =
            threads.into_iter().map(|t| t.join().unwrap()).collect();
        let winners: Vec<&ShardMap> = results
            .iter()
            .filter(|(_, r)| r.is_ok())
            .map(|(m, _)| m)
            .collect();
        assert_eq!(winners.len(), 1, "round {round}: {results:?}");
        for (_, r) in &results {
            if let Err(e) = r {
                assert!(
                    matches!(e, CasError::Conflict { current } if *current == epoch + 1),
                    "round {round}: the loser saw {e:?}"
                );
            }
        }
        assert_eq!(
            m.client().get().unwrap().as_ref(),
            Some(winners[0]),
            "round {round}: the stored map is the winner's"
        );
    }
}

#[test]
fn a_new_leader_serves_the_last_acknowledged_map_and_takes_further_cas() {
    let mut m = Meta::start(10_000);
    let mut c = m.client();
    for e in 1..=3 {
        c.cas(e - 1, &map(e, e)).unwrap();
    }
    let old = m.wait_leader(None);
    m.stop(old);
    let new = m.wait_leader(Some(old));
    assert_ne!(new, old);
    // The client still lists the stopped replica; it moves past it.
    assert_eq!(c.get().unwrap(), Some(map(3, 3)));
    assert_eq!(conflict(c.cas(2, &map(4, 9))), 3);
    c.cas(3, &map(4, 4)).unwrap();
    assert_eq!(c.get().unwrap(), Some(map(4, 4)));
    // The old leader comes back as a follower and catches up.
    m.start_node(old);
    assert_eq!(m.client_for(old).get().unwrap(), Some(map(4, 4)));
}

#[test]
fn the_map_survives_restarts_and_reaches_a_lagging_replica_by_snapshot() {
    // A low threshold, so the log is compacted while one replica is down
    // and it must catch up from a snapshot (which must carry the map).
    let mut m = Meta::start(10);
    let mut c = m.client();
    c.cas(0, &map(1, 1)).unwrap();
    let leader = m.wait_leader(None);
    let lagger = (1..=3).find(|id| *id != leader).unwrap();
    m.stop(lagger);
    for e in 2..=40 {
        c.cas(e - 1, &map(e, e)).unwrap();
    }
    m.start_node(lagger);
    assert_eq!(m.client_for(lagger).get().unwrap(), Some(map(40, 40)));
    assert!(
        m.handles[&lagger]
            .status
            .snapshots_installed
            .load(Ordering::Relaxed)
            >= 1,
        "replica {lagger} caught up without a snapshot: the test did not test it"
    );

    // Stop and start every replica on its directory: the map is kept, and
    // the peers find each other at their own addresses again (persisted
    // membership, not `port + shard`).
    for id in 1..=3 {
        m.stop(id);
    }
    for id in 1..=3 {
        m.start_node(id);
    }
    let mut c = m.client();
    assert_eq!(c.get().unwrap(), Some(map(40, 40)));
    assert_eq!(conflict(c.cas(39, &map(41, 0))), 40);
    c.cas(40, &map(41, 41)).unwrap();
    for id in 1..=3 {
        assert_eq!(
            m.client_for(id).get().unwrap(),
            Some(map(41, 41)),
            "replica {id}"
        );
    }
}

/// A data shard refuses the meta group's requests, so a map can only ever
/// live in the meta group.
#[test]
fn a_data_shard_refuses_map_requests() {
    let dir = common::test_dir();
    let addrs = common::free_bases(1, 1);
    let mut cfg = ServerConfig::new(
        1,
        dir.path().join("n1"),
        TcpListener::bind(&addrs[&1]).unwrap(),
        addrs.clone(),
    );
    cfg.tick = Duration::from_millis(5);
    cfg.election_tick = 10;
    cfg.sync = false;
    cfg.db_options = Options::small_for_tests();
    // Splitting on, so a split is judged on its shard id.
    cfg.shard_root = Some(dir.path().to_path_buf());
    let h = Server::start(cfg).unwrap();
    let mut c = Client::new(vec![addrs[&1].clone()]);
    c.timeout = Duration::from_secs(15);
    c.put(b"k", b"v").unwrap();
    for kind in [
        RequestKind::MapGet,
        RequestKind::MapCas {
            expect_epoch: 0,
            epoch: 1,
            map: serde_json::to_vec(&map(1, 0)).unwrap(),
        },
    ] {
        let r = c.call(kind);
        assert!(
            matches!(&r, Err(ClientError::Rejected(w)) if w.contains("not the meta group")),
            "{r:?}"
        );
    }
    // Nor can a split or a hosting request claim the meta group's id.
    let r = c.call(RequestKind::Split {
        at: b"m".to_vec(),
        new_shard: META_SHARD,
    });
    assert!(
        matches!(&r, Err(ClientError::Rejected(w)) if w.contains("reserved")),
        "{r:?}"
    );
    assert!(matches!(
        c.call(RequestKind::Status),
        Ok(ResponseBody::Status(_))
    ));
    h.stop();
}

/// A CAS carries its client's session. A resend of one that applied (its
/// answer lost) is acknowledged, not judged again: judged again it would
/// conflict with its own write. A resend of one that conflicted is judged
/// again: had the conflict recorded the session, the resend would be
/// answered `Ok` with nothing applied.
#[test]
fn a_resent_cas_is_acknowledged_if_it_applied_and_decided_again_if_it_conflicted() {
    let m = Meta::start(10_000);
    let mut raw = Client::new(m.addrs.values().cloned().collect());
    raw.timeout = Duration::from_secs(15);
    raw.cluster = m.cluster;
    let session = lsm::replicated::Session {
        id: rand::random::<u64>() | 1,
        seq: 1,
    };
    let cas = |expect_epoch: u64, mp: &ShardMap| RequestKind::MapCas {
        expect_epoch,
        epoch: mp.epoch,
        map: serde_json::to_vec(mp).unwrap(),
    };

    // Applied, then resent with the same number: `Ok`, map unchanged.
    let first = cas(0, &map(1, 1));
    assert_eq!(
        raw.call_session(first.clone(), Some(session)).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(
        raw.call_session(first, Some(session)).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(m.client().get().unwrap(), Some(map(1, 1)));

    // Number 2 expects epoch 2 while 1 is stored: a conflict.
    let session = lsm::replicated::Session { seq: 2, ..session };
    let early = cas(2, &map(3, 3));
    assert_eq!(
        raw.call_session(early.clone(), Some(session)).unwrap(),
        ResponseBody::MapConflict { current: 1 }
    );
    // Someone else moves the map to epoch 2; the resend now applies.
    m.client().cas(1, &map(2, 2)).unwrap();
    assert_eq!(
        raw.call_session(early, Some(session)).unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(m.client().get().unwrap(), Some(map(3, 3)));
}
